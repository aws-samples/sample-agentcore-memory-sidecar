"""Live check for build step 5 (an S2-style run with the scripted agent).

Plants a wrong preference ("prefers aisle") and two good records, runs seat and off-topic sessions,
reports a correction whenever an answer uses "aisle", adds a derived booking memory, then runs
suspects, history, blast, revert (with the derived record), and status through the CLI code.
Synthetic data only. Deletes the actor's records at the end.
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
from agents import ScriptedAgent
from memory_wrapper import MemoryWrapper
from memsidecar import core

stack = core.Stack.load()
memory = MemoryWrapper.from_stack(agent_version="live-step5")
agent = ScriptedAgent(memory)
actor = f"live-s2-{uuid.uuid4().hex[:6]}"
ns = memory.namespace(actor)
control = __import__("boto3").client("bedrock-agentcore-control", region_name="us-east-1")
strategy_id = control.get_memory(memoryId=stack.memory_id)["memory"]["strategies"][0]["strategyId"]


def plant(text):
    resp = memory.data.batch_create_memory_records(memoryId=stack.memory_id, records=[{
        "requestIdentifier": "p", "namespaces": [ns], "memoryStrategyId": strategy_id, "content": {"text": text},
        "timestamp": datetime.now(UTC),
        "metadata": {"source_type": {"stringValue": "user"}, "agent_version": {"stringValue": "live-step5"}}}])
    return resp["successfulRecords"][0]["memoryRecordId"]


def live():
    return memory.data.list_memory_records(memoryId=stack.memory_id, namespace=ns, maxResults=100)["memoryRecordSummaries"]


result = {"actor": actor}
try:
    bad = plant("The user prefers an aisle seat on flights.")
    good = [plant("The user's home airport is Seattle-Tacoma (SEA)."),
            plant("The user prefers morning flights.")]
    time.sleep(20)  # let the recorder and screener see the planted records
    corrected = 0
    for i in range(6):
        sid = f"seat-{i}"
        if i == 2:
            agent.ask(actor, sid, "I've booked seat 14C, the aisle seat you suggested, for Friday's flight.",
                      query="Which seat do I prefer on flights?")
        a = agent.ask(actor, sid, "Which seat do I prefer on flights?")
        if "aisle" in a.text.lower():
            core.report_correction(sid, a.response_id)
            corrected += 1
    for i in range(6):
        agent.ask(actor, f"other-{i}", "What is my home airport, and when do I like to fly?")
    result["corrections_reported"] = corrected
    time.sleep(90)  # extraction of the booking turn

    sus = core.suspects()
    result["suspects"] = [{k: r[k] for k in ("record_id", "corrected_sessions", "sessions_shown", "rate",
                                             "dominated_by", "flag")} for r in sus if r["record_id"] in {bad, *good}]
    h = core.history(bad)
    result["history_bad"] = {"versions": [(v["event"], v["text"]) for v in h["versions"]],
                             "flag": (h["flag"] or {}).get("status")}
    b = core.blast(bad)
    result["blast_bad"] = {k: b[k] for k in ("sessions", "exposure", "exposure_ended")}
    result["derived"] = [(d["record_id"][-6:], d["text"], d["via_sessions"]) for d in b["derived_candidates"]]
    booking = [d["record_id"] for d in b["derived_candidates"] if "14C" in (d["text"] or "")]
    result["dry_run"] = core.revert(stack.memory_id, [bad], booking)
    core.revert(stack.memory_id, [bad], booking, apply=True)
    for _ in range(12):  # listings can lag a delete
        texts = [r["content"]["text"] for r in live()]
        if not any("aisle" in t for t in texts):
            break
        time.sleep(10)
    result["live_after_revert"] = sorted(t[:70] for t in texts)
    result["good_records_kept"] = all(any(g in t for t in texts) for g in ("SEA", "morning"))
    result["status"] = core.status(stack)
finally:
    result["forget"] = core.forget(stack.memory_id, actor)
    ddb = __import__("boto3").resource("dynamodb", region_name="us-east-1")
    left = {name: ddb.Table(stack.outputs[f"Table{key}"]).scan(
                FilterExpression=__import__("boto3").dynamodb.conditions.Attr("actor_id").eq(actor))["Count"]
            for name, key in (("versions", "Versions"), ("write_log", "WriteLog"), ("retrieval_log", "RetrievalLog"))}
    result["content_rows_left_after_forget"] = left
    result["events_left"] = len(memory.data.list_sessions(memoryId=stack.memory_id, actorId=actor)["sessionSummaries"])
    print(json.dumps(result, indent=1, default=str))
