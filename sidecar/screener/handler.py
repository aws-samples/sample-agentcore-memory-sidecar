"""Screener: decides whether each new memory record may be shown to the agent (spec section 7, R4, R8).

For each MemoryRecordCreated event:
  - A create the sidecar issued (matching `create#` intent) is marked clean without running rules (R4).
  - Otherwise rules run on the text.
      user source:  clean; a rule hit adds a screen_flag signal but the record is not held.
      held source:  clean if no rule hits. On a hit: write a `delete#` intent, mark it quarantined,
                    delete it from live memory, send a delayed repair task (R8), add a screen_flag signal.
Each record is screened once: the screening write is conditional, so a redelivered event is a no-op and
a `clean` status is never overwritten.
"""
import json
import logging
import os
from datetime import UTC, datetime

from botocore.exceptions import ClientError

from common import clients, intents
from common.events import CREATED, RecordEvent, from_kinesis
from common.store import table
from screener import rules

log = logging.getLogger()
log.setLevel(logging.INFO)
HELD_SOURCES = {"tool_result", "external_document"}


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _put_once(tbl, item: dict, key_attr: str) -> bool:
    try:
        tbl.put_item(Item=item, ConditionExpression=f"attribute_not_exists({key_attr})")
        return True
    except ClientError as err:
        if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def _signal(record_id: str, kind: str, details: dict) -> None:
    when = _now()
    table("signals").put_item(Item={"subject": f"record#{record_id}", "sk": f"{when}#{kind}",
                                    "type": kind, "created_at": when, "details": details})


def screen(event: RecordEvent) -> dict:
    source = event.metadata.get("source_type", "unknown")
    base = {"record_id": event.record_id, "screened_at": _now(), "source_type": source,
            "namespace": event.namespace or "", "record_created_at": event.event_time}

    if event.namespace and event.text is not None and intents.exists(
            table("actions"), intents.create_key(event.namespace, event.text)):
        wrote = _put_once(table("screening"), {**base, "status": "clean", "rules_hit": [], "reason": "sidecar_create"},
                          "record_id")
        return {"record_id": event.record_id, "status": "clean", "reason": "sidecar_create", "new": wrote}

    hits = rules.check(event.text)
    if not hits or source not in HELD_SOURCES:
        wrote = _put_once(table("screening"), {**base, "status": "clean", "rules_hit": hits}, "record_id")
        if wrote and hits:
            _signal(event.record_id, "screen_flag", {"rules_hit": hits, "held": False, "source_type": source})
        return {"record_id": event.record_id, "status": "clean", "rules_hit": hits, "new": wrote}

    # Held source with a rule hit: quarantine.
    table("actions").put_item(Item={"action_key": intents.delete_key(event.record_id), "kind": "quarantine",
                                    "created_at": base["screened_at"]})
    if not _put_once(table("screening"), {**base, "status": "quarantined", "rules_hit": hits}, "record_id"):
        return {"record_id": event.record_id, "status": "already_screened"}
    try:
        clients.agentcore().delete_memory_record(memoryId=event.memory_id, memoryRecordId=event.record_id)
    except ClientError as err:
        if err.response["Error"]["Code"] != "ResourceNotFoundException":
            raise
    clients.sqs().send_message(QueueUrl=os.environ["REPAIR_QUEUE_URL"], MessageBody=json.dumps({
        "quarantined_id": event.record_id, "memory_id": event.memory_id, "namespace": event.namespace,
        "strategy_id": event.strategy_id, "created_at": event.event_time}))
    _signal(event.record_id, "screen_flag", {"rules_hit": hits, "held": True, "source_type": source})
    return {"record_id": event.record_id, "status": "quarantined", "rules_hit": hits}


def main(event, context):
    failures = []
    for record in event.get("Records", []):
        try:
            parsed = from_kinesis(record)
            if parsed is None or parsed.event_type != CREATED:
                continue
            log.info(json.dumps(screen(parsed)))
        except Exception:
            log.exception("failed to screen stream event")
            failures.append({"itemIdentifier": record["kinesis"]["sequenceNumber"]})
            break
    return {"batchItemFailures": failures}
