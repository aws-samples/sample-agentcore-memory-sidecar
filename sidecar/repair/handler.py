"""Repair worker: re-creates good records that a quarantined record replaced through consolidation (R8).

The screener sends a task when it quarantines a record; the queue delays it 60 seconds so the version
history is complete. The worker finds the records the quarantined one superseded in two ways and takes
the union:
  1. stored `inferred_supersede` links into the quarantined record, and
  2. a re-check of R3 against the version history, which catches links the recorder missed when the
     delete and create were processed on different shards at the same moment.
Each superseded record is re-created once (conditional write on `repair#<superseded_id>`).
"""
import json
import logging
import uuid
from datetime import UTC, datetime

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from common import clients, intents, links
from common.store import table

log = logging.getLogger()
log.setLevel(logging.INFO)


class NotReady(Exception):
    """The version history doesn't have the quarantined record yet; SQS will redeliver the task."""


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def versions_of(record_id: str) -> list[dict]:
    return table("versions").query(KeyConditionExpression=Key("record_id").eq(record_id),
                                   ConsistentRead=True)["Items"]


def superseded_by(quarantined_id: str, require_history: bool = True) -> set[str]:
    stored = {i["from_record"] for i in table("links").query(
        IndexName="by_to", KeyConditionExpression=Key("to_record").eq(quarantined_id))["Items"]
        if i.get("type") == links.INFERRED_SUPERSEDE}
    created = [v for v in versions_of(quarantined_id) if v["event_type"] == "created"]
    if not created:
        if require_history:
            raise NotReady(quarantined_id)
        return stored
    version = created[0]
    neighbors = links.neighbors_from_table(table("versions"), version["namespace"], version["event_time"])
    rechecked = {p["record_id"] for p in links.find_partners(version, neighbors)}
    return stored | rechecked


def recreate(superseded_id: str, quarantined_id: str, memory_id: str, key: str | None = None,
             kind: str = "repair") -> dict:
    """Re-create a deleted record from its history, once per marker key. The CLI passes its own keys."""
    key = key or intents.repair_key(superseded_id)
    try:
        # A retry may continue a repair that failed after the marker was written.
        table("actions").put_item(Item={"action_key": key, "kind": kind, "quarantined_id": quarantined_id,
                                        "status": "started", "created_at": _now()},
                                  ConditionExpression="attribute_not_exists(action_key) OR #s = :started",
                                  ExpressionAttributeNames={"#s": "status"},
                                  ExpressionAttributeValues={":started": "started"})
    except ClientError as err:
        if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return {"superseded_id": superseded_id, "status": "already_done"}
        raise

    history = sorted(versions_of(superseded_id), key=lambda v: v["sk"])
    source = next((v for v in reversed(history) if v.get("text") and v.get("namespace")), None)
    if source is None:
        table("actions").update_item(Key={"action_key": key}, UpdateExpression="SET #s = :s",
                                     ExpressionAttributeNames={"#s": "status"},
                                     ExpressionAttributeValues={":s": "no_history"})
        return {"superseded_id": superseded_id, "status": "no_history"}

    table("actions").put_item(Item={"action_key": intents.create_key(source["namespace"], source["text"]),
                                    "kind": kind, "superseded_id": superseded_id, "created_at": _now()})
    metadata = {k: {"stringValue": v} for k, v in (source.get("metadata") or {}).items()
                if k in ("source_type", "agent_version")}
    resp = clients.agentcore().batch_create_memory_records(
        memoryId=memory_id,
        clientToken=uuid.uuid5(uuid.NAMESPACE_URL, key).hex,
        records=[{"requestIdentifier": "repair", "namespaces": [source["namespace"]],
                  "memoryStrategyId": source["strategy_id"], "content": {"text": source["text"]},
                  "timestamp": datetime.now(UTC), "metadata": metadata}])
    if resp.get("failedRecords"):
        raise RuntimeError(f"re-create failed: {resp['failedRecords']}")
    new_id = resp["successfulRecords"][0]["memoryRecordId"]
    when = _now()
    table("screening").put_item(Item={"record_id": new_id, "status": "clean", "rules_hit": [], "screened_at": when,
                                      "reason": kind, "namespace": source["namespace"],
                                      "source_type": (source.get("metadata") or {}).get("source_type", "unknown")})
    links.write_link(table("links"), superseded_id, new_id, links.RESTORED_AS, when)
    table("actions").update_item(Key={"action_key": key}, UpdateExpression="SET #s = :s, new_record_id = :n",
                                 ExpressionAttributeNames={"#s": "status"},
                                 ExpressionAttributeValues={":s": "done", ":n": new_id})
    return {"superseded_id": superseded_id, "status": "recreated", "new_record_id": new_id}


def process(task: dict) -> dict:
    results = [recreate(s, task["quarantined_id"], task["memory_id"]) for s in sorted(superseded_by(task["quarantined_id"]))]
    return {"quarantined_id": task["quarantined_id"], "repairs": results}


def main(event, context):
    failures = []
    for message in event.get("Records", []):
        try:
            log.info(json.dumps(process(json.loads(message["body"]))))
        except Exception:
            log.exception("repair task failed")
            failures.append({"itemIdentifier": message["messageId"]})
    return {"batchItemFailures": failures}
