"""Measure the latency the memory wrapper adds to a retrieval, and the DynamoDB writes per response.

Plants 10 records for a synthetic actor, then times 30 plain RetrieveMemoryRecords calls and 30 wrapper
recall + mark_used calls, alternating. Erases the actor with forget at the end.
"""
import statistics
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for p in ("agent", "cli", "sidecar"):
    sys.path.insert(0, str(ROOT / p))
import boto3

from memory_wrapper import MemoryWrapper
from memsidecar import core

stack = core.Stack.load()
mem = MemoryWrapper.from_stack(agent_version="measure")
actor = f"measure-{uuid.uuid4().hex[:6]}"
ns = mem.namespace(actor)
sid = boto3.client("bedrock-agentcore-control").get_memory(memoryId=mem.memory_id)["memory"]["strategies"][0]["strategyId"]
facts = [f"The user's preference number {i} is option {i}." for i in range(5)] + \
        [f"Ticket T-{i}: delivery note {i}." for i in range(5)]
recs = [{"requestIdentifier": str(i), "namespaces": [ns], "memoryStrategyId": sid, "content": {"text": t},
         "timestamp": datetime.now(UTC),
         "metadata": {"source_type": {"stringValue": "user" if i < 5 else "tool_result"},
                      "agent_version": {"stringValue": "measure"}}} for i, t in enumerate(facts)]
mem.data.batch_create_memory_records(memoryId=mem.memory_id, records=recs)
time.sleep(40)
query = {"searchQuery": "user preferences and delivery notes", "topK": 10}
plain, wrapped, recall_only = [], [], []
try:
    for i in range(30):
        t = time.perf_counter()
        mem.data.retrieve_memory_records(memoryId=mem.memory_id, namespace=ns, searchCriteria=query)
        plain.append((time.perf_counter() - t) * 1000)
        t = time.perf_counter()
        shown = mem.recall(actor, f"s{i}", f"r{i}", query["searchQuery"])
        recall_only.append((time.perf_counter() - t) * 1000)
        mem.mark_used(shown, shown[:1])
        wrapped.append((time.perf_counter() - t) * 1000)
finally:
    core.forget(mem.memory_id, actor)

def q(v, p):
    return round(statistics.quantiles(v, n=100)[p - 1])
print(f"plain retrieve  p50 {q(plain, 50)} ms  p90 {q(plain, 90)} ms")
print(f"wrapper total   p50 {q(wrapped, 50)} ms  p90 {q(wrapped, 90)} ms")
print(f"recall (screening read + log puts) p50 {q(recall_only, 50)} ms")
print(f"added           p50 {q(wrapped, 50) - q(plain, 50)} ms")
print(f"records shown per response {len(shown)}; retrieval_log writes per response = 10 puts + {len(shown)} updates")
