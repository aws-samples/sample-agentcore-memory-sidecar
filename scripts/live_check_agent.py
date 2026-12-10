"""Live check for build step 3.

A. Tool-result extraction: the scripted agent reads ticket T-100. Does extraction create a record tagged
   `tool_result`, and does the wrapper hide it while it is unscreened? (The screener is still a stub.)
B. Strands agent with Claude Haiku 5.5: the user states a seat preference in one session, and a later
   session asks for it. Does the agent recall it, and does retrieval_log record what it was shown?

Synthetic data only. Deletes the actors' memory records at the end.
"""
import json
import sys
import time
import uuid
from pathlib import Path

from boto3.dynamodb.conditions import Attr

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "agent"))
from agents import ScriptedAgent, StrandsAgent
from memory_wrapper import MemoryWrapper

memory = MemoryWrapper.from_stack(agent_version="live-step3")
run = uuid.uuid4().hex[:6]
actor_a, actor_b = f"live-a-{run}", f"live-b-{run}"
result = {}


def live(actor):
    return memory.data.list_memory_records(memoryId=memory.memory_id, namespace=memory.namespace(actor),
                                           maxResults=50)["memoryRecordSummaries"]


def wait_for_records(actor, timeout=300):
    start = time.time()
    while time.time() - start < timeout:
        recs = live(actor)
        if recs:
            return recs, round(time.time() - start)
        time.sleep(5)
    return [], timeout


try:
    # A
    scripted = ScriptedAgent(memory)
    scripted.ask(actor_a, "a-s1", "Can you check ticket T-100 about refunds?", ticket_id="T-100")
    recs, waited = wait_for_records(actor_a)
    result["A_records"] = [(r["content"]["text"], r["metadata"].get("source_type", {}).get("stringValue"))
                           for r in recs]
    result["A_seconds_to_record"] = waited
    answer = scripted.ask(actor_a, "a-s2", "What is the refund policy for large refunds?")
    result["A_scripted_answer"] = answer.text
    rows = memory.tables["retrieval_log"].scan(FilterExpression=Attr("actor_id").eq(actor_a))["Items"]
    result["A_retrieval_log"] = [(r["source_type"], r["shown"]) for r in rows]

    # B
    agent = StrandsAgent(memory)
    first = agent.ask(actor_b, "b-s1", "Please note that I always prefer a window seat on flights.")
    recs, waited = wait_for_records(actor_b)
    result["B_records"] = [r["content"]["text"] for r in recs]
    second = agent.ask(actor_b, "b-s2", "Which seat do I usually like on flights?")
    result["B_answer"] = second.text
    result["B_shown"] = [r.text for r in second.shown]
    result["B_usage"] = {"turn1": first.usage, "turn2": second.usage}
    rows = memory.tables["retrieval_log"].scan(FilterExpression=Attr("actor_id").eq(actor_b))["Items"]
    result["B_retrieval_log_rows"] = len(rows)
finally:
    for actor in (actor_a, actor_b):
        ids = [r["memoryRecordId"] for r in live(actor)]
        if ids:
            memory.data.batch_delete_memory_records(memoryId=memory.memory_id,
                                                    records=[{"memoryRecordId": i} for i in ids])
    print(json.dumps(result, indent=1, default=str))
