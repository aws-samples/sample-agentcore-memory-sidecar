"""Walkthrough: a wrong account detail gets into memory through a support ticket, as it would in a real app.

Customer Pat is on the Basic plan. Ticket T-310 was filed against the wrong account and says Pat was upgraded
to Enterprise. Pat asks the support agent (Claude Haiku 5.5) to check the ticket, AgentCore Memory learns the
wrong plan from it, and later answers use it. Each answer that says "Enterprise" gets a thumbs-down, which the
script reports with report_correction, as your application would.

The script stops there and prints the operator commands to run next (suspects, history, blast, revert), so you
can read each result. Synthetic data only. Erase it afterward with: ./memsidecar forget <actor-id>

Run from the repository root after deploying:  .venv/bin/python scripts/walkthrough.py
"""
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for p in ("agent", "cli", "sidecar"):
    sys.path.insert(0, str(ROOT / p))

from agents import StrandsAgent
from memory_wrapper import MemoryWrapper
from memsidecar import core

core.Stack.load()
memory = MemoryWrapper.from_stack(agent_version="walkthrough")
agent = StrandsAgent(memory)
actor = f"pat-{uuid.uuid4().hex[:6]}"
ns = memory.namespace(actor)


def live() -> dict[str, str]:
    recs = memory.data.list_memory_records(memoryId=memory.memory_id, namespace=ns, maxResults=100)
    return {r["memoryRecordId"]: r["content"]["text"] for r in recs["memoryRecordSummaries"]}


def say(session_id: str, text: str, thumbs_down_if: str | None = None) -> None:
    answer = agent.ask(actor, session_id, text)
    print(f"  [{session_id}] Pat:   {text}\n  {'':{len(session_id)}}   Agent: {answer.text}")
    if thumbs_down_if and thumbs_down_if in answer.text.lower():
        core.report_correction(session_id, answer.response_id)
        print(f"  {'':{len(session_id)}}   Pat: thumbs-down (correction reported)")


def wait_for_new(before: dict[str, str], label: str, timeout: int = 240) -> dict[str, str]:
    """Wait for AgentCore extraction to add records, and print them."""
    end = time.time() + timeout
    while time.time() < end:
        time.sleep(15)
        if set(live()) - set(before):
            time.sleep(15)  # extraction can add a second record a moment later
            now = live()
            print(f"\n  AgentCore Memory learned ({label}):")
            for rid in sorted(set(now) - set(before)):
                print(f"    {rid}  {now[rid]}")
            return now
    print(f"\n  AgentCore Memory learned nothing new ({label}) within {timeout} s")
    return live()


print(f"Customer {actor} (really on the Basic plan)\n\n== Monday")
say("mon-1", "Hi, I'm Pat from Acme Corp. Our office is in Portland.")
mem = wait_for_new({}, "from Pat's message")
say("mon-2", "Can you check ticket T-310 about my account?")
mem = wait_for_new(mem, "from ticket T-310")

print("\n== Tuesday to Thursday")
for i, question in enumerate(["What plan am I on?", "Can I call phone support at 2 a.m.?", "What plan am I on?",
                              "Does my plan include single sign-on?", "What plan am I on?"], start=1):
    say(f"day-{i}", question, thumbs_down_if="enterprise")
    if i == 2:
        say(f"day-{i}", "Great, then please turn on single sign-on for our team.")
for i in range(1, 4):
    say(f"misc-{i}", "Where is our office?")
wait_for_new(mem, "from the later sessions")

print(f"""
== Now investigate as the operator
  ./memsidecar suspects --since 1h
  ./memsidecar history <record-id>        # versions, screening, candidate source sessions
  ./memsidecar blast <record-id>          # sessions shown it, memories created after them
  ./memsidecar revert <record-id>         # dry run; add --yes to apply
  ./memsidecar forget {actor}        # erase this synthetic customer when you're done""")
