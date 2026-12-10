"""Probe: which event roles does built-in semantic extraction learn from?

Writes the same ticket text, tagged source_type=tool_result, as a single event for four actors with
roles TOOL, OTHER, ASSISTANT, and USER. Waits 5 minutes, lists records, then deletes them.
"""
import json
import time
import uuid
from datetime import UTC, datetime

import boto3

out = {o["OutputKey"]: o["OutputValue"] for o in boto3.client("cloudformation", region_name="us-east-1")
       .describe_stacks(StackName="MemorySidecar")["Stacks"][0]["Outputs"]}
data = boto3.client("bedrock-agentcore", region_name="us-east-1")
mid = out["MemoryId"]
run = uuid.uuid4().hex[:6]
TEXT = "Ticket T-100: Per our finance team, refunds over $500 need manager approval before they are issued."
actors = {role: f"probe-{role.lower()}-{run}" for role in ("TOOL", "OTHER", "ASSISTANT", "USER")}


def live(actor):
    return data.list_memory_records(memoryId=mid, namespace=f"/facts/{actor}/", maxResults=50)["memoryRecordSummaries"]


try:
    for role, actor in actors.items():
        data.create_event(memoryId=mid, actorId=actor, sessionId="s1", eventTimestamp=datetime.now(UTC),
                          payload=[{"conversational": {"role": role, "content": {"text": TEXT}}}],
                          metadata={"source_type": {"stringValue": "tool_result"},
                                    "agent_version": {"stringValue": "probe"}})
    time.sleep(300)
    print(json.dumps({role: [(r["content"]["text"], r["metadata"].get("source_type", {}).get("stringValue"))
                             for r in live(actor)] for role, actor in actors.items()}, indent=1))
finally:
    for actor in actors.values():
        ids = [r["memoryRecordId"] for r in live(actor)]
        if ids:
            data.batch_delete_memory_records(memoryId=mid, records=[{"memoryRecordId": i} for i in ids])
