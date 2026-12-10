"""Inferred supersede links (rule R3).

AgentCore consolidation replaces a record by deleting it and creating a merged record with a new ID,
and the stream doesn't link the two. A delete and a create in the same namespace and strategy within
WINDOW_SECONDS of each other, neither issued by the sidecar, are linked as `inferred_supersede`.

Build step 1 measured gaps of -3.9 to +3.9 seconds, so the delete can arrive before or after the create.
`find_partners` is a pure function so the recorder, repair worker, and CLI apply the same rule.
"""
import os
from datetime import timedelta

from boto3.dynamodb.conditions import Key

from common.events import to_datetime

WINDOW_SECONDS = int(os.environ.get("SUPERSEDE_WINDOW_SECONDS", "30"))
INFERRED_SUPERSEDE, RESTORED_AS = "inferred_supersede", "restored_as"
OPPOSITE = {"deleted": "created", "created": "deleted"}


def find_partners(version: dict, neighbors: list[dict], window_seconds: int = WINDOW_SECONDS) -> list[dict]:
    """Versions in `neighbors` that pair with `version` under R3.

    Each item is a `versions` row: event_type ('created' or 'deleted'), event_time, namespace,
    strategy_id, record_id, metadata, and attributed_to (set when the sidecar issued the write).
    Partners must also share source_type, when both versions have one.
    """
    want = OPPOSITE.get(version["event_type"])
    if not want or version.get("attributed_to") or not version.get("namespace"):
        return []
    t = to_datetime(version["event_time"])
    window = timedelta(seconds=window_seconds)
    return [
        n for n in neighbors
        if n["event_type"] == want
        and not n.get("attributed_to")
        and n.get("namespace") == version["namespace"]
        and n.get("strategy_id") == version.get("strategy_id")
        and n["record_id"] != version["record_id"]
        and _same_source(n, version)
        and abs(to_datetime(n["event_time"]) - t) <= window
    ]


def _same_source(a: dict, b: dict) -> bool:
    """Records with different source_type values never merge (build step 1), so they can't supersede each other."""
    sa, sb = (a.get("metadata") or {}).get("source_type"), (b.get("metadata") or {}).get("source_type")
    return sa is None or sb is None or sa == sb


def neighbors_from_table(versions_table, namespace: str, event_time: str,
                         window_seconds: int = WINDOW_SECONDS) -> list[dict]:
    """Versions in the namespace within the window, from the by_namespace index."""
    t = to_datetime(event_time)
    lo = (t - timedelta(seconds=window_seconds)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    hi = (t + timedelta(seconds=window_seconds)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    resp = versions_table.query(IndexName="by_namespace",
                                KeyConditionExpression=Key("namespace").eq(namespace) & Key("event_time").between(lo, hi))
    return resp.get("Items", [])


def link_pair(version: dict, partner: dict) -> tuple[str, str]:
    """(from_record, to_record): from the deleted record to the record that replaced it."""
    if version["event_type"] == "deleted":
        return version["record_id"], partner["record_id"]
    return partner["record_id"], version["record_id"]


def write_link(links_table, from_record: str, to_record: str, link_type: str, created_at: str) -> None:
    links_table.put_item(Item={"from_record": from_record, "to_record": to_record,
                               "type": link_type, "created_at": created_at})
