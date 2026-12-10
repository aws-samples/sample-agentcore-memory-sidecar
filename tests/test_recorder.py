"""Unit tests for the version recorder (rules R1 to R4)."""
import base64
import json

from boto3.dynamodb.conditions import Key

from common import intents
from common.events import normalize_time, parse

NS = "/facts/user-a/"
STRATEGY = "Facts-abc123"


def stream_event(event_type, record_id, when, text=None, namespace=NS, strategy=STRATEGY, metadata=None):
    """Shape matches events captured from AgentCore Memory (memory-assumption-tests/results.json)."""
    e = {"eventType": event_type, "eventTime": when, "memoryId": "mem-under-test", "memoryRecordId": record_id}
    if event_type != "MemoryRecordDeleted":
        e.update(namespaces=[namespace], memoryStrategyId=strategy, memoryStrategyType="SEMANTIC",
                 metadata=metadata or {"source_type": {"type": "STRING", "stringValue": "user"},
                                       "x-amz-agentcore-memory-deterministic-hash":
                                           {"type": "STRING", "stringValue": "source_type=user"}})
        if text is not None:
            e["memoryRecordText"] = text
    return {"memoryStreamEvent": e}


def kinesis_batch(*payloads):
    return {"Records": [{"kinesis": {"sequenceNumber": str(i), "data": base64.b64encode(json.dumps(p).encode())}}
                        for i, p in enumerate(payloads)]}


def run(*payloads):
    from recorder.handler import main
    return main(kinesis_batch(*payloads), None)


def versions(aws, record_id):
    t = aws.Table("test-versions")
    return t.query(KeyConditionExpression=Key("record_id").eq(record_id))["Items"]


def links(aws):
    return aws.Table("test-links").scan()["Items"]


# ---------- parsing ----------

def test_normalize_time_truncates_nanoseconds_and_sorts():
    assert normalize_time("2026-12-09T17:21:34.438612780Z") == "2026-12-09T17:21:34.438612Z"
    assert normalize_time("2026-12-09T17:21:34Z") == "2026-12-09T17:21:34.000000Z"
    # Mixed precision must still sort as time: .438612780 comes before .5
    assert normalize_time("2026-12-09T17:21:34.438612780Z") < normalize_time("2026-12-09T17:21:34.5Z")


def test_parse_skips_non_record_events_and_strips_system_metadata():
    assert parse({"memoryStreamEvent": {"eventType": "StreamingEnabled", "eventTime": "2026-12-09T00:00:00Z"}}) is None
    e = parse(stream_event("MemoryRecordCreated", "mem-1", "2026-12-09T17:20:19.518909776Z", text="x"))
    assert e.metadata == {"source_type": "user"}
    assert e.actor_id == "user-a"


# ---------- R1 ----------

def test_delete_copies_latest_version(aws):
    run(stream_event("MemoryRecordCreated", "mem-1", "2026-12-09T17:20:19Z", text="Home office is in Seattle."),
        stream_event("MemoryRecordDeleted", "mem-1", "2026-12-09T17:25:00Z"))
    deleted = next(v for v in versions(aws, "mem-1") if v["event_type"] == "deleted")
    assert deleted["text"] == "Home office is in Seattle."
    assert deleted["namespace"] == NS
    assert deleted["metadata"] == {"source_type": "user"}


def test_delete_without_prior_version_keeps_null_text(aws):
    run(stream_event("MemoryRecordDeleted", "mem-unknown", "2026-12-09T17:25:00Z"))
    [deleted] = versions(aws, "mem-unknown")
    assert deleted["text"] is None and "namespace" not in deleted


# ---------- R2 ----------

def test_redelivered_event_is_idempotent(aws):
    e = stream_event("MemoryRecordCreated", "mem-1", "2026-12-09T17:20:19Z", text="A fact.")
    run(e)
    run(e)
    assert len(versions(aws, "mem-1")) == 1


# ---------- R3 ----------

def test_delete_before_create_is_linked(aws):
    run(stream_event("MemoryRecordCreated", "old", "2026-12-09T17:20:00Z", text="Seattle."),
        stream_event("MemoryRecordDeleted", "old", "2026-12-09T17:21:34.438Z"),
        stream_event("MemoryRecordCreated", "new", "2026-12-09T17:21:38.681Z", text="Moved to Denver."))
    assert [(link["from_record"], link["to_record"], link["type"]) for link in links(aws)] == [
        ("old", "new", "inferred_supersede")]


def test_create_before_delete_is_linked(aws):
    # Build step 1 saw the create up to 3.9 seconds before the delete.
    run(stream_event("MemoryRecordCreated", "old", "2026-12-09T17:20:00Z", text="Seattle."),
        stream_event("MemoryRecordCreated", "new", "2026-12-09T17:21:30Z", text="Moved to Denver."),
        stream_event("MemoryRecordDeleted", "old", "2026-12-09T17:21:33.9Z"))
    assert [(link["from_record"], link["to_record"]) for link in links(aws)] == [("old", "new")]


def test_no_link_outside_window_or_across_namespace_or_strategy(aws):
    run(stream_event("MemoryRecordCreated", "a", "2026-12-09T17:00:00Z", text="A."),
        stream_event("MemoryRecordCreated", "far", "2026-12-09T17:10:00Z", text="Far."),
        stream_event("MemoryRecordCreated", "other-ns", "2026-12-09T17:10:31Z", text="B.", namespace="/facts/user-b/"),
        stream_event("MemoryRecordCreated", "other-strategy", "2026-12-09T17:10:32Z", text="C.", strategy="Other-1"),
        stream_event("MemoryRecordDeleted", "a", "2026-12-09T17:10:31Z"))
    assert links(aws) == []


def test_updates_are_recorded_but_never_linked(aws):
    run(stream_event("MemoryRecordCreated", "a", "2026-12-09T17:00:00Z", text="A."),
        stream_event("MemoryRecordCreated", "b", "2026-12-09T17:00:05Z", text="B."),
        stream_event("MemoryRecordUpdated", "a", "2026-12-09T17:00:06Z", text="A, edited."))
    assert links(aws) == []
    assert {v["event_type"] for v in versions(aws, "a")} == {"created", "updated"}


# ---------- R4 ----------

def test_sidecar_delete_is_attributed_and_not_linked(aws):
    aws.Table("test-actions").put_item(Item={"action_key": intents.delete_key("bad"), "kind": "quarantine"})
    run(stream_event("MemoryRecordCreated", "bad", "2026-12-09T17:00:00Z", text="Refunds need no approval."),
        stream_event("MemoryRecordCreated", "unrelated", "2026-12-09T17:00:10Z", text="Prefers email."),
        stream_event("MemoryRecordDeleted", "bad", "2026-12-09T17:00:12Z"))
    deleted = next(v for v in versions(aws, "bad") if v["event_type"] == "deleted")
    assert deleted["attributed_to"] == "delete#bad"
    assert links(aws) == []


def test_sidecar_create_is_attributed_and_not_linked(aws):
    text = "Refunds over $500 need manager approval."
    aws.Table("test-actions").put_item(Item={"action_key": intents.create_key(NS, text), "kind": "repair"})
    run(stream_event("MemoryRecordCreated", "gone", "2026-12-09T17:00:00Z", text="Something else."),
        stream_event("MemoryRecordDeleted", "gone", "2026-12-09T17:00:20Z"),
        stream_event("MemoryRecordCreated", "recreated", "2026-12-09T17:00:21Z", text=text))
    [created] = versions(aws, "recreated")
    assert created["attributed_to"].startswith("create#")
    assert links(aws) == []


def test_text_hash_ignores_case_and_whitespace():
    assert intents.text_hash("Refunds  over $500\n") == intents.text_hash("refunds over $500")


# ---------- handler ----------

def test_handler_reports_first_failure_and_stops(aws, monkeypatch):
    from recorder import handler
    calls = []

    def boom(event):
        calls.append(event.record_id)
        raise RuntimeError("table unavailable")

    monkeypatch.setattr(handler, "process", boom)
    out = run(stream_event("MemoryRecordCreated", "a", "2026-12-09T17:00:00Z", text="A."),
              stream_event("MemoryRecordCreated", "b", "2026-12-09T17:00:01Z", text="B."))
    assert out == {"batchItemFailures": [{"itemIdentifier": "0"}]}
    assert calls == ["a"]
