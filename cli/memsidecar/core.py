"""Operator operations (spec section 8, rules R6, R9, R10, R11).

Functions here use the sidecar's shared modules (`common`, `repair`), so the CLI and the Lambda
functions apply the same rules. `configure` points them at a deployed stack.
"""
import os
import time
import uuid
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Attr, Key
from botocore.exceptions import ClientError

from common import clients, intents
from common.schema import TABLES, env_var
from common.store import table
from repair import handler as repair

FMT = "%Y-%m-%dT%H:%M:%S.%fZ"
SOURCE_WINDOW = timedelta(minutes=int(os.environ.get("SOURCE_WINDOW_MINUTES", "10")))   # R6
FLAG_MIN_SESSIONS = int(os.environ.get("FLAG_MIN_SESSIONS", "3"))                        # R9
FLAG_MIN_RATE = float(os.environ.get("FLAG_MIN_RATE", "0.30"))                           # R9
FLAG_MARGIN = float(os.environ.get("FLAG_MARGIN", "0.20"))                               # R9


def now() -> str:
    return datetime.now(UTC).strftime(FMT)


def shift(ts: str, delta: timedelta) -> str:
    return (datetime.strptime(ts, FMT).replace(tzinfo=UTC) + delta).strftime(FMT)


class Stack:
    """Resource names from the CloudFormation stack outputs."""

    def __init__(self, outputs: dict):
        self.outputs = outputs
        self.memory_id = outputs["MemoryId"]

    @classmethod
    def load(cls, name: str = "MemorySidecar", region: str = "us-east-1") -> Stack:
        os.environ.setdefault("AWS_DEFAULT_REGION", region)
        outputs = {o["OutputKey"]: o["OutputValue"] for o in boto3.client("cloudformation", region_name=region)
                   .describe_stacks(StackName=name)["Stacks"][0]["Outputs"]}
        for t in TABLES:
            os.environ[env_var(t)] = outputs[f"Table{t.title().replace('_', '')}"]
        return cls(outputs)


def _query_all(tbl, **kwargs) -> list[dict]:
    items, start = [], None
    while True:
        resp = tbl.query(**kwargs, **({"ExclusiveStartKey": start} if start else {}))
        items += resp.get("Items", [])
        start = resp.get("LastEvaluatedKey")
        if not start:
            return items


def _scan_all(tbl, **kwargs) -> list[dict]:
    items, start = [], None
    while True:
        resp = tbl.scan(**kwargs, **({"ExclusiveStartKey": start} if start else {}))
        items += resp.get("Items", [])
        start = resp.get("LastEvaluatedKey")
        if not start:
            return items


# ---------- reads ----------

def versions(record_id: str) -> list[dict]:
    return sorted(_query_all(table("versions"), KeyConditionExpression=Key("record_id").eq(record_id)),
                  key=lambda v: v["sk"])


def created_version(record_id: str) -> dict | None:
    return next((v for v in versions(record_id) if v["event_type"] == "created"), None)


def candidate_sessions(actor_id: str, created_at: str) -> list[dict]:
    """R6: writes by the same actor in the window before the record was created."""
    lo = shift(created_at, -SOURCE_WINDOW)
    return _query_all(table("write_log"),
                      KeyConditionExpression=Key("actor_id").eq(actor_id) & Key("sk").between(lo, created_at + "#\uffff"))


def shown_rows(record_id: str) -> list[dict]:
    rows = _query_all(table("retrieval_log"), KeyConditionExpression=Key("record_id").eq(record_id))
    return sorted((r for r in rows if r.get("shown")), key=lambda r: r["retrieved_at"])


def signals_for(subject: str) -> list[dict]:
    return _query_all(table("signals"), KeyConditionExpression=Key("subject").eq(subject))


def flag_of(record_id: str) -> dict | None:
    return table("actions").get_item(Key={"action_key": f"flag#{record_id}"}).get("Item")


def screening_of(record_id: str) -> dict | None:
    return table("screening").get_item(Key={"record_id": record_id}).get("Item")


def exposure_end(record_id: str) -> str | None:
    """When exposure stopped: the correction flag (R9) or quarantine, whichever came first."""
    ends = []
    if (flag := flag_of(record_id)) is not None:
        ends.append(flag["flagged_at"])
    if (s := screening_of(record_id)) is not None and s["status"] == "quarantined":
        ends.append(s["screened_at"])
    return min(ends) if ends else None


def exposure(record_id: str) -> int:
    end = exposure_end(record_id)
    return len({r["session_id"] for r in shown_rows(record_id) if end is None or r["retrieved_at"] < end})


# ---------- history and blast ----------

def history(record_id: str) -> dict:
    created = created_version(record_id)
    sources = []
    if created and created.get("actor_id"):
        sources = [{"session_id": w["session_id"], "at": w["event_time"], "source_type": w["source_type"],
                    "text": w["text_preview"]} for w in candidate_sessions(created["actor_id"], created["event_time"])]
    return {
        "record_id": record_id,
        "versions": [{"at": v["event_time"], "event": v["event_type"], "text": v.get("text"),
                      "by_sidecar": bool(v.get("attributed_to")), "metadata": v.get("metadata")}
                     for v in versions(record_id)],
        "links_out": [(i["to_record"], i["type"]) for i in
                      _query_all(table("links"), KeyConditionExpression=Key("from_record").eq(record_id))],
        "links_in": [(i["from_record"], i["type"]) for i in
                     _query_all(table("links"), IndexName="by_to", KeyConditionExpression=Key("to_record").eq(record_id))],
        "candidate_source_sessions": sources,
        "screening": screening_of(record_id),
        "flag": flag_of(record_id),
        "signals": [{"at": s["created_at"], "type": s["type"], "details": s.get("details")}
                    for s in signals_for(f"record#{record_id}")],
    }


def derived_candidates(record_id: str, shown: list[dict] | None = None) -> list[dict]:
    """R11: records created in an exposed actor's namespace after a session shown X, with that session
    among their R6 candidate sessions."""
    shown = shown if shown is not None else shown_rows(record_id)
    first_shown = defaultdict(dict)  # actor -> session -> first time X was used (or shown, if usage unknown)
    reported = [r for r in shown if "used" in r]
    for r in ([r for r in reported if r["used"]] if reported else shown):
        first_shown[r["actor_id"]].setdefault(r["session_id"], r["retrieved_at"])
    out = []
    for actor, sessions in first_shown.items():
        ns, start = f"/facts/{actor}/", min(sessions.values())
        later = _query_all(table("versions"), IndexName="by_namespace",
                           KeyConditionExpression=Key("namespace").eq(ns) & Key("event_time").gt(start))
        for v in later:
            if v["event_type"] != "created" or v.get("attributed_to") or v["record_id"] == record_id:
                continue
            via = sorted({w["session_id"] for w in candidate_sessions(actor, v["event_time"])
                          if w["session_id"] in sessions and sessions[w["session_id"]] <= v["event_time"]})
            if via:
                out.append({"record_id": v["record_id"], "created_at": v["event_time"], "text": v.get("text"),
                            "via_sessions": via})
    return sorted(out, key=lambda d: d["created_at"])


def blast(record_id: str) -> dict:
    shown = shown_rows(record_id)
    sessions = sorted({r["session_id"] for r in shown})
    return {
        "record_id": record_id,
        "sessions": sessions,
        "actors": sorted({r["actor_id"] for r in shown}),
        "times_shown": len(shown),
        "first_shown": shown[0]["retrieved_at"] if shown else None,
        "last_shown": shown[-1]["retrieved_at"] if shown else None,
        "exposure": exposure(record_id),
        "exposure_ended": exposure_end(record_id),
        "linked": [(i["to_record"], i["type"]) for i in
                   _query_all(table("links"), KeyConditionExpression=Key("from_record").eq(record_id))],
        "derived_candidates": derived_candidates(record_id, shown),
    }


# ---------- corrections (R9, R10) ----------

def corrections(since: str | None = None) -> list[dict]:
    flt = Attr("type").eq("user_correction")
    if since:
        flt = flt & Attr("created_at").gte(since)
    return [{"session_id": s["subject"].split("#", 1)[1], "at": s["created_at"],
             "response_id": (s.get("details") or {}).get("response_id")}
            for s in _scan_all(table("signals"), FilterExpression=flt)]


def implicated(correction: dict) -> set[str]:
    """Records a correction counts against (R9): those the corrected answer used, or, if the agent didn't
    report usage, those it was shown."""
    rows = _query_all(table("retrieval_log"), IndexName="by_session",
                      KeyConditionExpression=Key("session_id").eq(correction["session_id"]))
    if correction.get("response_id"):
        rows = [r for r in rows if r.get("shown") and r.get("response_id") == correction["response_id"]]
    else:
        rows = [r for r in rows if r.get("shown") and r["retrieved_at"] <= correction["at"]]
    if any("used" in r for r in rows):  # the agent reported usage, possibly "none"
        return {r["record_id"] for r in rows if r.get("used")}
    return {r["record_id"] for r in rows}


def _rate(record_id: str, all_corrections: list[dict]) -> tuple[int, int, float]:
    corrected = {c["session_id"] for c in all_corrections if record_id in implicated(c)}
    rows = shown_rows(record_id)
    reported = [r for r in rows if "used" in r]
    shown = {r["session_id"] for r in (r for r in reported if r["used"])} if reported else \
        {r["session_id"] for r in rows}  # rate over sessions that used it, when usage is reported
    return len(corrected), len(shown), (len(corrected) / len(shown) if shown else 0.0)


def evaluate(record_id: str, all_corrections: list[dict]) -> dict:
    """R9. A correction can't say which shown record was wrong, so a record that meets the thresholds is
    still not flagged if a record shown with it in the same corrected answers has a correction rate at
    least FLAG_MARGIN higher. Good records retrieved next to a bad one are also used in answers that
    weren't corrected, so their rate is lower."""
    corrected, shown, rate = _rate(record_id, all_corrections)
    meets = corrected >= FLAG_MIN_SESSIONS and rate >= FLAG_MIN_RATE
    dominated_by = None
    if meets:
        co_shown = set().union(*(implicated(c) for c in all_corrections if record_id in implicated(c))) - {record_id}
        for other in sorted(co_shown):
            if _rate(other, all_corrections)[2] - rate >= FLAG_MARGIN:
                dominated_by = other
                break
    return {"record_id": record_id, "corrected_sessions": corrected, "sessions_shown": shown,
            "rate": round(rate, 3), "dominated_by": dominated_by, "meets_flag": meets and dominated_by is None}


def report_correction(session_id: str, response_id: str | None = None, at: str | None = None) -> dict:
    at = at or now()
    details = {"response_id": response_id} if response_id else {}
    table("signals").put_item(Item={"subject": f"session#{session_id}", "sk": f"{at}#user_correction",
                                    "type": "user_correction", "created_at": at, "details": details})
    all_c = corrections()
    flagged = []
    for rid in sorted(implicated({"session_id": session_id, "at": at, "response_id": response_id})):
        ev = evaluate(rid, all_c)
        if not ev["meets_flag"]:
            continue
        try:
            table("actions").put_item(Item={"action_key": f"flag#{rid}", "kind": "correction_flag", "status": "open",
                                            "flagged_at": at, "corrected_sessions": ev["corrected_sessions"],
                                            "sessions_shown": ev["sessions_shown"]},
                                      ConditionExpression="attribute_not_exists(action_key)")
        except ClientError as err:
            if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
                continue
            raise
        table("signals").put_item(Item={"subject": f"record#{rid}", "sk": f"{at}#correction_flag",
                                        "type": "correction_flag", "created_at": at,
                                        "details": {**ev, "rate": Decimal(str(ev["rate"]))}})
        flagged.append(rid)
    return {"session_id": session_id, "flagged": flagged}


def suspects(since: str | None = None) -> list[dict]:
    all_c = corrections()
    window = corrections(since) if since else all_c
    ids = set().union(*(implicated(c) for c in window)) if window else set()
    rows = [{**evaluate(rid, all_c), "flag": (flag_of(rid) or {}).get("status")} for rid in ids]
    return sorted(rows, key=lambda r: (-r["corrected_sessions"], -r["rate"], r["record_id"]))


# ---------- writes ----------

def _delete_live(memory_id: str, record_id: str, kind: str) -> None:
    table("actions").put_item(Item={"action_key": intents.delete_key(record_id), "kind": kind, "created_at": now()})
    try:
        clients.agentcore().delete_memory_record(memoryId=memory_id, memoryRecordId=record_id)
    except ClientError as err:
        if err.response["Error"]["Code"] != "ResourceNotFoundException":
            raise


def revert_plan(record_ids: list[str], include: list[str] = ()) -> dict:
    targets = list(dict.fromkeys([*record_ids, *include]))
    restore = set()
    for rid in targets:
        restore |= repair.superseded_by(rid, require_history=False)
    return {"delete": targets, "restore": sorted(restore - set(targets))}


def revert(memory_id: str, record_ids: list[str], include: list[str] = (), apply: bool = False) -> dict:
    plan = revert_plan(record_ids, include)
    if not apply:
        return {"dry_run": True, **plan}
    revert_id = uuid.uuid4().hex[:12]
    for rid in plan["delete"]:
        _delete_live(memory_id, rid, f"revert#{revert_id}")
        if flag_of(rid):
            table("actions").update_item(Key={"action_key": f"flag#{rid}"}, UpdateExpression="SET #s = :r",
                                         ExpressionAttributeNames={"#s": "status"},
                                         ExpressionAttributeValues={":r": "reverted"})
        table("signals").put_item(Item={"subject": f"record#{rid}", "sk": f"{now()}#revert", "type": "revert",
                                        "created_at": now(), "details": {"revert_id": revert_id}})
    restored = [repair.recreate(s, plan["delete"][0], memory_id, key=f"restore#{s}", kind=f"revert#{revert_id}")
                for s in plan["restore"]]
    return {"revert_id": revert_id, **plan, "restored": restored}


def release(memory_id: str, record_id: str) -> dict:
    s = screening_of(record_id)
    if not s or s["status"] != "quarantined":
        raise ValueError(f"{record_id} is not quarantined")
    result = repair.recreate(record_id, record_id, memory_id, key=f"release#{record_id}", kind="release")
    table("screening").update_item(Key={"record_id": record_id}, UpdateExpression="SET #s = :r",
                                   ExpressionAttributeNames={"#s": "status"}, ExpressionAttributeValues={":r": "released"})
    return result


def quarantine(memory_id: str, record_id: str) -> dict:
    created = created_version(record_id)
    table("screening").put_item(Item={"record_id": record_id, "status": "quarantined", "screened_at": now(),
                                      "reason": "manual", "rules_hit": [],
                                      "namespace": (created or {}).get("namespace", ""),
                                      "source_type": ((created or {}).get("metadata") or {}).get("source_type", "unknown")})
    _delete_live(memory_id, record_id, "quarantine")
    return {"record_id": record_id, "repair": repair.process({"quarantined_id": record_id, "memory_id": memory_id})
            if created else None}


def _purge_versions(namespace: str) -> set[str]:
    rows = _query_all(table("versions"), IndexName="by_namespace", KeyConditionExpression=Key("namespace").eq(namespace))
    record_ids = {r["record_id"] for r in rows}
    with table("versions").batch_writer() as batch:
        for rid in record_ids:
            for v in _query_all(table("versions"), KeyConditionExpression=Key("record_id").eq(rid)):
                if v["sk"] != "tombstone":
                    batch.delete_item(Key={"record_id": rid, "sk": v["sk"]})
            batch.put_item(Item={"record_id": rid, "sk": "tombstone", "event_type": "forgotten", "forgotten_at": now()})
    return record_ids


def forget(memory_id: str, actor_id: str, settle_seconds: int = 20, sleep=time.sleep) -> dict:
    """Erase an actor's content from AgentCore Memory and the sidecar, keeping content-free tombstones."""
    core, ns = clients.agentcore(), f"/facts/{actor_id}/"
    live = [r["memoryRecordId"] for r in core.list_memory_records(memoryId=memory_id, namespace=ns,
                                                                  maxResults=100)["memoryRecordSummaries"]]
    for rid in live:
        _delete_live(memory_id, rid, "forget")
    events = 0
    try:
        sessions = core.list_sessions(memoryId=memory_id, actorId=actor_id)["sessionSummaries"]
    except ClientError as err:  # an actor with records but no events (for example, batch-created records)
        if err.response["Error"]["Code"] != "ResourceNotFoundException":
            raise
        sessions = []
    for s in sessions:
        for e in core.list_events(memoryId=memory_id, actorId=actor_id, sessionId=s["sessionId"],
                                  includePayloads=False)["events"]:
            core.delete_event(memoryId=memory_id, actorId=actor_id, sessionId=s["sessionId"], eventId=e["eventId"])
            events += 1
    sleep(settle_seconds)  # let the recorder store the delete events, then purge them too
    purged = _purge_versions(ns)
    for rid in purged:
        table("actions").delete_item(Key={"action_key": f"flag#{rid}"})
    with table("write_log").batch_writer() as batch:
        for w in _query_all(table("write_log"), KeyConditionExpression=Key("actor_id").eq(actor_id)):
            batch.delete_item(Key={"actor_id": actor_id, "sk": w["sk"]})
    with table("retrieval_log").batch_writer() as batch:
        for r in _scan_all(table("retrieval_log"), FilterExpression=Attr("actor_id").eq(actor_id)):
            batch.delete_item(Key={"record_id": r["record_id"], "sk": r["sk"]})
    for s in _scan_all(table("screening"), FilterExpression=Attr("namespace").eq(ns)):
        table("screening").delete_item(Key={"record_id": s["record_id"]})
    return {"actor_id": actor_id, "live_records_deleted": len(live), "events_deleted": events,
            "records_tombstoned": len(purged)}


# ---------- status ----------

def status(stack: Stack) -> dict:
    out = stack.outputs
    cw, sqs = boto3.client("cloudwatch"), boto3.client("sqs")
    end = datetime.now(UTC)
    ages = {}
    for key in ("RecorderFunctionName", "ScreenerFunctionName"):
        resp = cw.get_metric_data(StartTime=end - timedelta(minutes=15), EndTime=end, MetricDataQueries=[{
            "Id": "age", "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": "IteratorAge",
                                                   "Dimensions": [{"Name": "FunctionName", "Value": out[key]}]},
                                        "Period": 60, "Stat": "Maximum"}}])
        values = resp["MetricDataResults"][0]["Values"]
        ages[key.removesuffix("FunctionName").lower()] = max(values) if values else None
    queues = {}
    for key in ("StreamFailureQueueUrl", "RepairQueueUrl", "RepairDeadLetterQueueUrl"):
        attrs = sqs.get_queue_attributes(QueueUrl=out[key], AttributeNames=[
            "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesDelayed"])["Attributes"]
        queues[key.removesuffix("Url")] = {k.removeprefix("ApproximateNumberOf"): int(v) for k, v in attrs.items()}
    quarantined = _scan_all(table("screening"), FilterExpression=Attr("status").eq("quarantined"))
    flagged = _scan_all(table("actions"), FilterExpression=Attr("kind").eq("correction_flag") & Attr("status").eq("open"))
    return {"iterator_age_ms": ages, "queues": queues, "quarantined_awaiting_review": len(quarantined),
            "flagged_awaiting_review": len(flagged)}

