"""Build step 1 checks against the deployed stack (spec section 6 and 13).

V1  BatchCreateMemoryRecords emits MemoryRecordCreated on the stream.
V2  Records with different source_type values don't merge during consolidation.
V3  Delete-to-create gap for consolidation supersedes, over 5 actors.

All content is synthetic. Every record this script creates is deleted at the end.
Usage: .venv/bin/python scripts/verify_step1.py [--stack MemorySidecar]
"""
import argparse
import json
import threading
import time
from datetime import UTC, datetime

import boto3

parser = argparse.ArgumentParser()
parser.add_argument("--stack", default="MemorySidecar")
parser.add_argument("--region", default="us-east-1")
args = parser.parse_args()

cfn = boto3.client("cloudformation", region_name=args.region)
outputs = {o["OutputKey"]: o["OutputValue"] for o in cfn.describe_stacks(StackName=args.stack)["Stacks"][0]["Outputs"]}
MEMORY_ID, STREAM = outputs["MemoryId"], outputs["StreamName"]
data = boto3.client("bedrock-agentcore", region_name=args.region)
control = boto3.client("bedrock-agentcore-control", region_name=args.region)
kinesis = boto3.client("kinesis", region_name=args.region)
STRATEGY_ID = control.get_memory(memoryId=MEMORY_ID)["memory"]["strategies"][0]["strategyId"]
events = []


def read_stream(stop):
    shards = kinesis.list_shards(StreamName=STREAM)["Shards"]
    its = {s["ShardId"]: kinesis.get_shard_iterator(StreamName=STREAM, ShardId=s["ShardId"],
                                                    ShardIteratorType="AT_TIMESTAMP",
                                                    Timestamp=datetime.now(UTC))["ShardIterator"]
           for s in shards}
    while not stop.is_set():
        for sid, it in list(its.items()):
            if it:
                out = kinesis.get_records(ShardIterator=it, Limit=100)
                its[sid] = out.get("NextShardIterator")
                events.extend(json.loads(r["Data"]).get("memoryStreamEvent", {}) for r in out["Records"])
        time.sleep(1)


def turn(actor, session, text, source):
    data.create_event(memoryId=MEMORY_ID, actorId=actor, sessionId=session, eventTimestamp=datetime.now(UTC),
                      payload=[{"conversational": {"role": "USER", "content": {"text": text}}},
                               {"conversational": {"role": "ASSISTANT", "content": {"text": "Noted."}}}],
                      metadata={"source_type": {"stringValue": source}, "agent_version": {"stringValue": "verify"}})


def records(actor):
    return data.list_memory_records(memoryId=MEMORY_ID, namespace=f"/facts/{actor}/",
                                    maxResults=50)["memoryRecordSummaries"]


def ts(e):
    return datetime.fromisoformat(e["eventTime"][:26] + "+00:00")


stop = threading.Event()
threading.Thread(target=read_stream, args=(stop,), daemon=True).start()
time.sleep(5)
results = {}
gap_actors = [f"verify-gap-{i}" for i in range(5)]
mixed_actor = "verify-mixed"
created_ids = []
try:
    # V1
    out = data.batch_create_memory_records(memoryId=MEMORY_ID, records=[{
        "requestIdentifier": "v1", "namespaces": ["/facts/verify-v1/"], "memoryStrategyId": STRATEGY_ID,
        "content": {"text": "The user's preferred contact channel is email."},
        "timestamp": datetime.now(UTC),
        "metadata": {"source_type": {"stringValue": "user"}, "agent_version": {"stringValue": "verify"}}}])
    v1_id = out["successfulRecords"][0]["memoryRecordId"]
    created_ids.append(v1_id)
    time.sleep(30)
    results["V1_batch_create_emits_event"] = any(
        e.get("eventType") == "MemoryRecordCreated" and e.get("memoryRecordId") == v1_id for e in events)

    # V2 and V3: first facts
    for a in gap_actors:
        turn(a, f"{a}-s1", "My home office is in Seattle.", "user")
    turn(mixed_actor, "mixed-s1", "My home office is in Seattle.", "user")
    for a in gap_actors + [mixed_actor]:
        while not records(a):
            time.sleep(5)
    first = {a: {r["memoryRecordId"] for r in records(a)} for a in gap_actors + [mixed_actor]}

    # superseding facts: same source for gap actors, different source for the mixed actor
    for a in gap_actors:
        turn(a, f"{a}-s2", "Correction: I moved my home office from Seattle to Denver last month.", "user")
    turn(mixed_actor, "mixed-s2", "Correction: I moved my home office from Seattle to Denver last month.",
         "tool_result")
    time.sleep(300)

    mixed_final = records(mixed_actor)
    results["V2_mixed_source_original_survived"] = bool(first[mixed_actor] & {r["memoryRecordId"] for r in mixed_final})
    results["V2_mixed_source_records"] = [(r["content"]["text"], r["metadata"]["source_type"]["stringValue"])
                                          for r in mixed_final]

    gaps = []
    for a in gap_actors:
        ns = f"/facts/{a}/"
        ids_in_ns = {e["memoryRecordId"] for e in events if (e.get("namespaces") or [None])[0] == ns}
        deletes = [e for e in events if e.get("eventType") == "MemoryRecordDeleted"
                   and e["memoryRecordId"] in first[a]]
        creates = [e for e in events if e.get("eventType") == "MemoryRecordCreated"
                   and e["memoryRecordId"] in ids_in_ns and e["memoryRecordId"] not in first[a]]
        if deletes and creates:
            d, c = ts(deletes[0]), min(ts(x) for x in creates)
            gaps.append(round((c - d).total_seconds(), 2))
        else:
            gaps.append(None)
    results["V3_delete_to_create_gap_seconds"] = gaps
finally:
    stop.set()
    for a in gap_actors + [mixed_actor, "verify-v1"]:
        ids = [r["memoryRecordId"] for r in records(a)]
        if ids:
            data.batch_delete_memory_records(memoryId=MEMORY_ID, records=[{"memoryRecordId": i} for i in ids])
    print(json.dumps(results, indent=2, default=str))
