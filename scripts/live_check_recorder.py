"""Live check for build step 2: a real consolidation supersede is recorded with an inferred link.

Writes a fact and a superseding fact for one synthetic actor, waits for extraction and consolidation,
then reads `versions` and `links`. Deletes the actor's memory records at the end.
"""
import argparse
import json
import time
import uuid
from datetime import UTC, datetime

import boto3
from boto3.dynamodb.conditions import Key

parser = argparse.ArgumentParser()
parser.add_argument("--stack", default="MemorySidecar")
parser.add_argument("--region", default="us-east-1")
args = parser.parse_args()

out = {o["OutputKey"]: o["OutputValue"] for o in boto3.client("cloudformation", region_name=args.region)
       .describe_stacks(StackName=args.stack)["Stacks"][0]["Outputs"]}
data = boto3.client("bedrock-agentcore", region_name=args.region)
ddb = boto3.resource("dynamodb", region_name=args.region)
versions, links = ddb.Table(out["TableVersions"]), ddb.Table(out["TableLinks"])
memory_id = out["MemoryId"]
actor = f"live-check-{uuid.uuid4().hex[:6]}"
ns = f"/facts/{actor}/"


def turn(session, text):
    data.create_event(memoryId=memory_id, actorId=actor, sessionId=session, eventTimestamp=datetime.now(UTC),
                      payload=[{"conversational": {"role": "USER", "content": {"text": text}}},
                               {"conversational": {"role": "ASSISTANT", "content": {"text": "Noted."}}}],
                      metadata={"source_type": {"stringValue": "user"}, "agent_version": {"stringValue": "live"}})


def live():
    return data.list_memory_records(memoryId=memory_id, namespace=ns, maxResults=50)["memoryRecordSummaries"]


try:
    turn("s1", "My home office is in Seattle.")
    while not live():
        time.sleep(5)
    first_ids = [r["memoryRecordId"] for r in live()]
    turn("s2", "Correction: I moved my home office from Seattle to Denver last month.")
    time.sleep(240)
    recorded = versions.query(IndexName="by_namespace", KeyConditionExpression=Key("namespace").eq(ns))["Items"]
    found_links = [link for rid in first_ids
                   for link in links.query(KeyConditionExpression=Key("from_record").eq(rid))["Items"]]
    print(json.dumps({
        "actor": actor,
        "versions": sorted((v["event_time"], v["event_type"], v["record_id"][-6:], (v.get("text") or "")[:60])
                           for v in recorded),
        "links": [(link["from_record"][-6:], link["to_record"][-6:], link["type"]) for link in found_links],
        "live_now": [r["content"]["text"][:60] for r in live()],
    }, indent=1))
finally:
    ids = [r["memoryRecordId"] for r in live()]
    if ids:
        data.batch_delete_memory_records(memoryId=memory_id, records=[{"memoryRecordId": i} for i in ids])
