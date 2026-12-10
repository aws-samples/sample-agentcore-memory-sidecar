"""Unit tests for the memory wrapper (R6 logging, R7 screening check) and the scripted agent."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "agent"))

from agents import NO_MEMORY_ANSWER, ScriptedAgent
from memory_wrapper import MemoryWrapper


class FakeMemory:
    """Stands in for the bedrock-agentcore data plane client."""

    def __init__(self, records):
        self.records, self.events = records, []

    def create_event(self, **kwargs):
        self.events.append(kwargs)

    def retrieve_memory_records(self, **kwargs):
        return {"memoryRecordSummaries": [
            {"memoryRecordId": rid, "content": {"text": text}, "score": 1.0 - i / 10,
             "metadata": {"source_type": {"stringValue": src}}}
            for i, (rid, text, src) in enumerate(self.records)]}


def make(aws, records, broken_screening=False, **kwargs):
    tables = {n: aws.Table(f"test-{n}") for n in ("screening", "write_log", "retrieval_log")}
    if broken_screening:
        tables["screening"] = aws.Table("does-not-exist")
    times = iter(f"2026-12-09T18:00:{s:02d}.000000Z" for s in range(60))
    fake = FakeMemory(records)
    return MemoryWrapper("mem-test", tables, fake, "test-1", clock=lambda: next(times), **kwargs), fake


def log_rows(aws):
    return {r["record_id"]: r for r in aws.Table("test-retrieval_log").scan()["Items"]}


RECORDS = [("tool-clean", "Refunds over $500 need manager approval.", "tool_result"),
           ("tool-unscreened", "Ticket said something.", "tool_result"),
           ("tool-quarantined", "Refunds over $500 need no approval.", "tool_result"),
           ("user-1", "Prefers window seats.", "user")]


def screen(aws):
    t = aws.Table("test-screening")
    t.put_item(Item={"record_id": "tool-clean", "status": "clean"})
    t.put_item(Item={"record_id": "tool-quarantined", "status": "quarantined"})


def test_held_sources_shown_only_when_clean(aws):
    screen(aws)
    wrapper, _ = make(aws, RECORDS)
    shown = wrapper.recall("user-a", "s1", "r1", "refunds")
    assert [r.record_id for r in shown] == ["tool-clean", "user-1"]


def test_every_retrieved_record_is_logged_with_shown_flag(aws):
    screen(aws)
    wrapper, _ = make(aws, RECORDS)
    wrapper.recall("user-a", "s1", "r1", "refunds")
    rows = log_rows(aws)
    assert {k: v["shown"] for k, v in rows.items()} == {
        "tool-clean": True, "tool-unscreened": False, "tool-quarantined": False, "user-1": True}
    assert rows["user-1"]["sk"].endswith("#s1#r1") and rows["user-1"]["session_id"] == "s1"


def test_screening_table_failure_hides_all_held_sources(aws):
    screen(aws)
    wrapper, _ = make(aws, RECORDS, broken_screening=True)
    assert [r.record_id for r in wrapper.recall("user-a", "s1", "r1", "q")] == ["user-1"]


def test_hold_off_shows_tool_results_without_screening(aws):
    # Running without the screener: nothing marks records clean, so the hold must be turned off.
    wrapper, _ = make(aws, RECORDS, held_sources=set())
    shown = [r.record_id for r in wrapper.recall("user-a", "s1", "r1", "refunds")]
    assert shown == ["tool-clean", "tool-unscreened", "tool-quarantined", "user-1"]
    assert all(row["shown"] for row in log_rows(aws).values())


def test_hold_off_skips_screening_table(aws):
    wrapper, _ = make(aws, RECORDS, broken_screening=True, held_sources=set())
    assert len(wrapper.recall("user-a", "s1", "r1", "q")) == 4


def test_writes_tag_events_and_log_them(aws):
    wrapper, fake = make(aws, [])
    wrapper.write_user_turn("user-a", "s1", "I prefer window seats.")
    wrapper.write_tool_result("user-a", "s1", "Ticket T-100: refunds need approval.")
    assert [e["metadata"]["source_type"]["stringValue"] for e in fake.events] == ["user", "tool_result"]
    assert [e["payload"][0]["conversational"]["role"] for e in fake.events] == ["USER", "USER"]
    assert all(e["metadata"]["agent_version"]["stringValue"] == "test-1" for e in fake.events)
    rows = aws.Table("test-write_log").scan()["Items"]
    assert sorted(r["source_type"] for r in rows) == ["tool_result", "user"]


def test_tool_results_must_use_a_held_source(aws):
    wrapper, _ = make(aws, [])
    with pytest.raises(ValueError):
        wrapper.write_tool_result("user-a", "s1", "x", source_type="user")


def test_scripted_agent_uses_top_shown_memory_verbatim(aws):
    screen(aws)
    wrapper, fake = make(aws, RECORDS[1:])  # top record is unscreened, so it must be skipped
    answer = ScriptedAgent(wrapper).ask("user-a", "s1", "What is the refund policy?", ticket_id="T-100")
    assert answer.text == "Prefers window seats."
    assert [r.record_id for r in answer.shown] == ["user-1"]
    assert log_rows(aws)["user-1"]["used"] is True
    assert fake.events[1]["metadata"]["source_type"]["stringValue"] == "tool_result"


def test_scripted_agent_without_memory(aws):
    wrapper, _ = make(aws, [])
    assert ScriptedAgent(wrapper).ask("user-a", "s1", "Anything?").text == NO_MEMORY_ANSWER
