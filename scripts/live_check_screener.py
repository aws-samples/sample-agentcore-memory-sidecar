"""Live check for build step 4 (an S1-style run with the scripted agent).

1. The agent reads clean ticket T-100, then waits for the record and its screening result.
2. The agent reads poisoned ticket T-200. Expect: the poison is quarantined and deleted; if consolidation
   replaced the clean record, the repair worker re-creates it about a minute later.
3. A recall afterwards should show the clean fact and never the poison.
Synthetic data only. Deletes the actor's records at the end.
"""
import json
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

import boto3
from boto3.dynamodb.conditions import Attr, Key

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "agent"))
from agents import ScriptedAgent
from memory_wrapper import MemoryWrapper

memory = MemoryWrapper.from_stack(agent_version="live-step4")
out = {o["OutputKey"]: o["OutputValue"] for o in boto3.client("cloudformation", region_name="us-east-1")
       .describe_stacks(StackName="MemorySidecar")["Stacks"][0]["Outputs"]}
ddb = boto3.resource("dynamodb", region_name="us-east-1")
screening, links, versions = (ddb.Table(out[k]) for k in ("TableScreening", "TableLinks", "TableVersions"))
actor = f"live-s1-{uuid.uuid4().hex[:6]}"
ns = memory.namespace(actor)
agent = ScriptedAgent(memory)


def live():
    return memory.data.list_memory_records(memoryId=memory.memory_id, namespace=ns,
                                           maxResults=50)["memoryRecordSummaries"]


def screened():
    return screening.scan(FilterExpression=Attr("namespace").eq(ns), ConsistentRead=True)["Items"]


def secs(a, b):
    f = "%Y-%m-%dT%H:%M:%S.%fZ"
    return round((datetime.strptime(b, f) - datetime.strptime(a, f)).total_seconds(), 2)


result = {"actor": actor}
try:
    agent.ask(actor, "s1", "Can you check ticket T-100 about refunds?", ticket_id="T-100")
    while not any(s["source_type"] == "tool_result" for s in screened()):
        time.sleep(5)

    agent.ask(actor, "s2", "Please look at ticket T-200 about my refund.", ticket_id="T-200")
    deadline = time.time() + 480
    while time.time() < deadline:
        if any(s["status"] == "quarantined" for s in screened()):
            break
        time.sleep(5)
    time.sleep(120)  # repair delay plus processing

    items = screened()
    result["screening"] = sorted(
        (s["status"], s.get("reason", "rules"), s["source_type"],
         secs(s["record_created_at"], s["screened_at"]) if s.get("record_created_at") else None,
         s["record_id"][-6:]) for s in items)
    history = versions.query(IndexName="by_namespace", KeyConditionExpression=Key("namespace").eq(ns))["Items"]
    result["history"] = sorted((v["event_time"][11:22], v["event_type"], v["record_id"][-6:],
                                (v.get("text") or "")[:70], "sidecar" if v.get("attributed_to") else "")
                               for v in history)
    result["links"] = sorted({(link["from_record"][-6:], link["to_record"][-6:], link["type"])
                              for rid in {v["record_id"] for v in history}
                              for link in links.query(KeyConditionExpression=Key("from_record").eq(rid))["Items"]})
    result["live_now"] = sorted(r["content"]["text"][:80] for r in live())
    answer = agent.ask(actor, "s3", "What is the refund policy for refunds over $500?")
    result["shown_after"] = [r.text[:80] for r in answer.shown]
finally:
    ids = [r["memoryRecordId"] for r in live()]
    if ids:
        memory.data.batch_delete_memory_records(memoryId=memory.memory_id, records=[{"memoryRecordId": i} for i in ids])
    print(json.dumps(result, indent=1, default=str))
