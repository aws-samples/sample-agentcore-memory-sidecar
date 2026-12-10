"""Version recorder: keeps every version of every memory record (rules R1 to R4).

R1  Delete events carry only IDs, so a delete copies text, namespace, and metadata from the latest version.
R2  Kinesis delivers at least once. Each version's key is (record_id, event_time#event_type), so a
    redelivered event overwrites the same item with the same content.
R3  Deletes and creates not issued by the sidecar are linked as inferred supersedes (common.links).
R4  Writes the sidecar issued are marked `attributed_to` and skipped by R3.
"""
import json
import logging

from boto3.dynamodb.conditions import Key

from common import intents, links
from common.events import CREATED, DELETED, UPDATED, RecordEvent, from_kinesis
from common.store import table

log = logging.getLogger()
log.setLevel(logging.INFO)
KIND = {CREATED: "created", UPDATED: "updated", DELETED: "deleted"}


def latest_version(record_id: str) -> dict | None:
    resp = table("versions").query(KeyConditionExpression=Key("record_id").eq(record_id),
                                   ScanIndexForward=False, Limit=1, ConsistentRead=True)
    items = resp.get("Items", [])
    return items[0] if items else None


def attribution(event: RecordEvent, prior: dict | None) -> str | None:
    """Return the intent key if the sidecar issued this write (R4)."""
    actions = table("actions")
    if event.event_type == DELETED:
        key = intents.delete_key(event.record_id)
        return key if intents.exists(actions, key) else None
    if event.event_type == CREATED and event.namespace and event.text is not None:
        key = intents.create_key(event.namespace, event.text)
        return key if intents.exists(actions, key) else None
    return None


def build_version(event: RecordEvent) -> dict:
    kind = KIND[event.event_type]
    prior = latest_version(event.record_id) if kind == "deleted" else None
    if kind == "deleted":
        if prior is None:
            log.warning(json.dumps({"msg": "delete without prior version", "record_id": event.record_id}))
        source = prior or {}
        text, namespace = source.get("text"), source.get("namespace")
        strategy_id, metadata = source.get("strategy_id"), source.get("metadata", {})
    else:
        text, namespace, strategy_id, metadata = event.text, event.namespace, event.strategy_id, event.metadata

    item = {
        "record_id": event.record_id,
        "sk": f"{event.event_time}#{kind}",
        "event_time": event.event_time,
        "event_type": kind,
        "memory_id": event.memory_id,
        "text": text,
        "strategy_id": strategy_id,
        "metadata": metadata,
    }
    if namespace:  # the by_namespace index only holds items that have a namespace
        item["namespace"] = namespace
        item["actor_id"] = event.actor_id or namespace.strip("/").split("/")[-1]
    attributed = attribution(event, prior)
    if attributed:
        item["attributed_to"] = attributed
    return item


def link_supersedes(version: dict) -> int:
    if version["event_type"] not in ("created", "deleted") or "namespace" not in version:
        return 0
    neighbors = links.neighbors_from_table(table("versions"), version["namespace"], version["event_time"])
    count = 0
    for partner in links.find_partners(version, neighbors):
        from_record, to_record = links.link_pair(version, partner)
        links.write_link(table("links"), from_record, to_record, links.INFERRED_SUPERSEDE, version["event_time"])
        count += 1
    return count


def process(event: RecordEvent) -> dict:
    version = build_version(event)
    table("versions").put_item(Item=version)
    linked = link_supersedes(version)
    return {"record_id": version["record_id"], "event_type": version["event_type"],
            "attributed": "attributed_to" in version, "links": linked}


def main(event, context):
    failures = []
    for record in event.get("Records", []):
        try:
            parsed = from_kinesis(record)
            if parsed is None:
                continue
            log.info(json.dumps(process(parsed)))
        except Exception:
            log.exception("failed to record stream event")
            # Kinesis resumes from the first failed sequence number, so stop here.
            failures.append({"itemIdentifier": record["kinesis"]["sequenceNumber"]})
            break
    return {"batchItemFailures": failures}
