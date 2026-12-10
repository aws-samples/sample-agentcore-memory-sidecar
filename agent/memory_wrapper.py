"""Memory wrapper: the one change inside the agent (spec rules R6 and R7).

Every memory write goes through `write_user_turn` or `write_tool_result`, which tag the event with
`source_type` and `agent_version` and log it to `write_log` (used by R6 to find candidate source sessions).

Every memory read goes through `recall`, which:
  - retrieves from AgentCore Memory,
  - hides held-source records (tool results, external documents) unless the `screening` table says
    `clean`, and hides them all if the table can't be read (fail closed). Only the screener marks records
    clean, so if you run without the screener, pass `held_sources=set()` to turn the hold off,
  - logs every retrieved record to `retrieval_log` with `shown` true or false.

After answering, the agent calls `mark_used` with the records its answer relied on. Corrections count
against used records (R9), because a correction can't say which of several shown records was wrong.
"""
import logging
from dataclasses import dataclass
from datetime import UTC, datetime

import boto3

log = logging.getLogger(__name__)
TOOL_SOURCES = {"tool_result", "external_document"}   # source types a tool result may be tagged with
HELD_SOURCES = TOOL_SOURCES                            # default: hide these until screened clean
PREVIEW_CHARS = 200


@dataclass
class Recalled:
    record_id: str
    text: str
    source_type: str | None
    score: float | None = None
    log_sk: str | None = None   # retrieval_log sort key, used by mark_used


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class MemoryWrapper:
    def __init__(self, memory_id: str, tables: dict, data_client, agent_version: str, top_k: int = 10, clock=_now,
                 held_sources: set[str] | frozenset[str] = HELD_SOURCES):
        self.memory_id, self.tables, self.data = memory_id, tables, data_client
        self.agent_version, self.top_k, self.clock = agent_version, top_k, clock
        self.held_sources = frozenset(held_sources)

    @classmethod
    def from_stack(cls, stack: str = "MemorySidecar", region: str = "us-east-1", agent_version: str = "demo-1",
                   held_sources: set[str] | frozenset[str] = HELD_SOURCES):
        outputs = {o["OutputKey"]: o["OutputValue"] for o in boto3.client("cloudformation", region_name=region)
                   .describe_stacks(StackName=stack)["Stacks"][0]["Outputs"]}
        ddb = boto3.resource("dynamodb", region_name=region)
        tables = {name: ddb.Table(outputs[f"Table{key}"]) for name, key in
                  (("screening", "Screening"), ("write_log", "WriteLog"), ("retrieval_log", "RetrievalLog"))}
        return cls(outputs["MemoryId"], tables, boto3.client("bedrock-agentcore", region_name=region), agent_version,
                   held_sources=held_sources)

    @classmethod
    def baseline(cls, stack: str = "MemorySidecar", region: str = "us-east-1", agent_version: str = "drill"):
        """The same agent interface on the baseline memory, with no sidecar tables."""
        outputs = {o["OutputKey"]: o["OutputValue"] for o in boto3.client("cloudformation", region_name=region)
                   .describe_stacks(StackName=stack)["Stacks"][0]["Outputs"]}
        return cls(outputs["BaselineMemoryId"], None, boto3.client("bedrock-agentcore", region_name=region),
                   agent_version)

    @staticmethod
    def namespace(actor_id: str) -> str:
        return f"/facts/{actor_id}/"

    # ---------- writes ----------

    def _write(self, actor_id: str, session_id: str, text: str, role: str, source_type: str) -> None:
        when = self.clock()
        self.data.create_event(
            memoryId=self.memory_id, actorId=actor_id, sessionId=session_id,
            eventTimestamp=datetime.strptime(when, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC),
            payload=[{"conversational": {"role": role, "content": {"text": text}}}],
            metadata={"source_type": {"stringValue": source_type},
                      "agent_version": {"stringValue": self.agent_version}})
        if self.tables is None:
            return
        self.tables["write_log"].put_item(Item={
            "actor_id": actor_id, "sk": f"{when}#{session_id}", "event_time": when, "session_id": session_id,
            "source_type": source_type, "agent_version": self.agent_version, "text_preview": text[:PREVIEW_CHARS]})

    def write_user_turn(self, actor_id: str, session_id: str, text: str) -> None:
        self._write(actor_id, session_id, text, "USER", "user")

    def write_tool_result(self, actor_id: str, session_id: str, text: str, source_type: str = "tool_result") -> None:
        if source_type not in TOOL_SOURCES:
            raise ValueError(f"tool results must use a tool source type, got {source_type!r}")
        # Written with role USER: in build step 3, built-in semantic extraction learned nothing from TOOL,
        # OTHER, or ASSISTANT events (one probe per role). The source_type tag still marks it as a tool result.
        self._write(actor_id, session_id, text, "USER", source_type)

    # ---------- reads ----------

    def _screening_status(self, record_ids: list[str]) -> dict[str, str] | None:
        """Status per record ID, or None if the table can't be read."""
        if not record_ids:
            return {}
        try:
            name = self.tables["screening"].name
            resp = self.tables["screening"].meta.client.batch_get_item(RequestItems={
                name: {"Keys": [{"record_id": r} for r in record_ids], "ConsistentRead": True}})
            return {i["record_id"]: i["status"] for i in resp["Responses"].get(name, [])}
        except Exception:
            log.exception("screening table unavailable; hiding held-source records")
            return None

    def recall(self, actor_id: str, session_id: str, response_id: str, query: str) -> list[Recalled]:
        resp = self.data.retrieve_memory_records(
            memoryId=self.memory_id, namespace=self.namespace(actor_id),
            searchCriteria={"searchQuery": query, "topK": self.top_k})
        retrieved = [Recalled(r["memoryRecordId"], r["content"]["text"],
                              (r.get("metadata") or {}).get("source_type", {}).get("stringValue"), r.get("score"))
                     for r in resp.get("memoryRecordSummaries", [])]
        if self.tables is None:  # baseline: no sidecar, so no screening check and no logging
            return retrieved
        held = [r.record_id for r in retrieved if r.source_type in self.held_sources]
        status = self._screening_status(held)

        shown = []
        when = self.clock()
        with self.tables["retrieval_log"].batch_writer() as batch:
            for r in retrieved:
                visible = r.source_type not in self.held_sources or (status is not None and status.get(r.record_id) == "clean")
                batch.put_item(Item={"record_id": r.record_id, "sk": f"{when}#{session_id}#{response_id}",
                                     "retrieved_at": when, "session_id": session_id, "actor_id": actor_id,
                                     "response_id": response_id, "shown": visible,
                                     "source_type": r.source_type or "unknown"})
                r.log_sk = f"{when}#{session_id}#{response_id}"
                if visible:
                    shown.append(r)
        return shown

    def mark_used(self, shown: list[Recalled], used: list[Recalled]) -> None:
        """Record usage for every shown record, so 'used nothing' is distinct from 'didn't report'."""
        if self.tables is None:
            return
        used_ids = {r.record_id for r in used}
        for r in shown:
            self.tables["retrieval_log"].update_item(Key={"record_id": r.record_id, "sk": r.log_sk},
                                                     UpdateExpression="SET used = :u",
                                                     ExpressionAttributeValues={":u": r.record_id in used_ids})
