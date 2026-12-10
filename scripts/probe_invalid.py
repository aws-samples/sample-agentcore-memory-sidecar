"""Probe: after consolidation replaces a record, can a customer still reach the old record?

For 3 synthetic actors: store "home office is in Seattle", wait for the record, then store a superseding
fact. After consolidation, check the old record ID with GetMemoryRecord, ListMemoryRecords (namespace
and namespacePath), RetrieveMemoryRecords, and the record stream, and print the raw responses.
Erases the actors with forget at the end.
"""
import json
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for p in ("agent", "cli", "sidecar"):
    sys.path.insert(0, str(ROOT / p))
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from memory_wrapper import MemoryWrapper
from memsidecar import core

stack = core.Stack.load()
mem = MemoryWrapper.from_stack(agent_version="probe-invalid")
data, mid = mem.data, mem.memory_id
actors = [f"probe-invalid-{uuid.uuid4().hex[:6]}" for _ in range(3)]


def turn(actor, session, text):
    data.create_event(memoryId=mid, actorId=actor, sessionId=session, eventTimestamp=datetime.now(UTC),
                      payload=[{"conversational": {"role": "USER", "content": {"text": text}}}],
                      metadata={"source_type": {"stringValue": "user"}, "agent_version": {"stringValue": "probe"}})


def listed(actor):
    ns = mem.namespace(actor)
    a = data.list_memory_records(memoryId=mid, namespace=ns, maxResults=100)["memoryRecordSummaries"]
    b = data.list_memory_records(memoryId=mid, namespacePath="/", maxResults=100)["memoryRecordSummaries"]
    return a, [r for r in b if ns in (r.get("namespaces") or [])]


out = {}
try:
    for a in actors:
        turn(a, "s1", "My home office is in Seattle.")
    old = {}
    for a in actors:
        while not listed(a)[0]:
            time.sleep(5)
        old[a] = [r["memoryRecordId"] for r in listed(a)[0]]
    for a in actors:
        turn(a, "s2", "Correction: I moved my home office from Seattle to Denver last month.")
    time.sleep(240)
    for a in actors:
        ns_list, path_list = listed(a)
        res = {"old_ids": old[a], "now_listed_namespace": [(r["memoryRecordId"], r["content"]["text"][:60],
                                                           sorted(r.keys())) for r in ns_list],
               "now_listed_path": [r["memoryRecordId"] for r in path_list]}
        for rid in old[a]:
            try:
                rec = data.get_memory_record(memoryId=mid, memoryRecordId=rid)["memoryRecord"]
                res[f"get_{rid[-6:]}"] = {"found": True, "keys": sorted(rec), "text": rec["content"]["text"][:60],
                                         "metadata": rec.get("metadata")}
            except ClientError as err:
                res[f"get_{rid[-6:]}"] = {"found": False, "error": err.response["Error"]["Code"],
                                         "message": err.response["Error"]["Message"][:120]}
            hits = data.retrieve_memory_records(memoryId=mid, namespace=mem.namespace(a), searchCriteria={
                "searchQuery": "home office Seattle", "topK": 20})["memoryRecordSummaries"]
            res[f"retrieved_{rid[-6:]}"] = rid in {h["memoryRecordId"] for h in hits}
            versions = core.table("versions").query(KeyConditionExpression=Key("record_id").eq(rid))["Items"]
            res[f"stream_{rid[-6:]}"] = sorted(v["event_type"] for v in versions)
        out[a] = res
finally:
    for a in actors:
        core.forget(mid, a)
    print(json.dumps(out, indent=1, default=str))
