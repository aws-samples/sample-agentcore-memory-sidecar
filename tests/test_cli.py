"""Unit tests for the operator CLI core (R6, R9, R10, R11, revert, release, quarantine, forget)."""
import pytest
from test_recorder import NS, kinesis_batch, stream_event
from test_recorder import run as record
from test_screener_repair import GOOD, FakeAgentCore, consolidation_history, held

from common import clients, intents
from memsidecar import core

T0 = "2026-12-09T18:00:00.000000Z"


def at(minutes: float) -> str:
    return core.shift(T0, core.timedelta(minutes=minutes))


@pytest.fixture
def fake(aws, monkeypatch):
    c = FakeAgentCore()
    monkeypatch.setattr(clients, "agentcore", lambda: c)
    return c


def shown(aws, record_id, session, minutes, response=None, actor="user-a", visible=True, used=None):
    when = at(minutes)
    response = response or f"{session}-r"
    item = {"record_id": record_id, "sk": f"{when}#{session}#{response}", "retrieved_at": when, "session_id": session,
            "actor_id": actor, "response_id": response, "shown": visible, "source_type": "user"}
    if used is not None:
        item["used"] = used
    aws.Table("test-retrieval_log").put_item(Item=item)


def wrote(aws, session, minutes, text="...", actor="user-a", source="user"):
    when = at(minutes)
    aws.Table("test-write_log").put_item(Item={"actor_id": actor, "sk": f"{when}#{session}", "event_time": when,
                                               "session_id": session, "source_type": source,
                                               "agent_version": "t", "text_preview": text})


# ---------- R9 and R10 ----------

def test_flag_needs_three_corrected_sessions_and_rate(aws):
    for i in range(1, 6):            # bad shown in 5 on-topic sessions
        shown(aws, "bad", f"s{i}", i)
    for i in range(1, 13):           # good shown in those plus off-topic sessions (12 total)
        shown(aws, "good", f"s{i}", i)
    assert core.report_correction("s1", "s1-r", at(20))["flagged"] == []
    assert core.report_correction("s2", "s2-r", at(21))["flagged"] == []
    assert core.report_correction("s3", "s3-r", at(22))["flagged"] == ["bad"]   # 3/5 = 60%; good is 3/12 = 25%
    # good reaches 4/12 = 33%, above the rate threshold, but bad (4/5 = 80%) was shown in the same answers
    assert core.report_correction("s4", "s4-r", at(23))["flagged"] == []
    assert core.flag_of("bad")["status"] == "open" and core.flag_of("good") is None
    rows = {r["record_id"]: r for r in core.suspects()}
    assert rows["bad"]["corrected_sessions"] == 4 and rows["bad"]["flag"] == "open"
    assert rows["good"]["meets_flag"] is False and rows["good"]["dominated_by"] == "bad"


def test_used_attribution_separates_records_shown_together(aws):
    """Live step 5: every answer was shown all three records, so counting shown records flagged all of
    them. Counting against used records flags only the bad one."""
    for i in range(1, 7):
        shown(aws, "bad", f"seat{i}", i, used=True)
        shown(aws, "good", f"seat{i}", i, used=False)
        shown(aws, "good", f"other{i}", 10 + i, used=True)
        shown(aws, "bad", f"other{i}", 10 + i, used=False)
    flagged = [core.report_correction(f"seat{i}", f"seat{i}-r", at(30 + i))["flagged"] for i in range(1, 7)]
    assert [r for f in flagged for r in f] == ["bad"]
    assert core.flag_of("good") is None


def test_answer_that_used_nothing_implicates_nothing(aws):
    shown(aws, "a", "s1", 1, used=False)
    shown(aws, "b", "s1", 1, used=False)
    assert core.implicated({"session_id": "s1", "at": at(5), "response_id": "s1-r"}) == set()


def test_two_equally_bad_records_are_both_flagged(aws):
    for i in range(1, 4):
        shown(aws, "bad-a", f"s{i}", i)
        shown(aws, "bad-b", f"s{i}", i)
    for i in range(1, 4):
        flagged = core.report_correction(f"s{i}", f"s{i}-r", at(10 + i))["flagged"]
    assert flagged == ["bad-a", "bad-b"]


def test_correction_without_response_id_counts_earlier_shown_records(aws):
    shown(aws, "early", "s1", 1)
    shown(aws, "later", "s1", 30)
    assert core.implicated({"session_id": "s1", "at": at(10), "response_id": None}) == {"early"}


def test_hidden_records_never_count(aws):
    shown(aws, "unscreened", "s1", 1, visible=False)
    assert core.implicated({"session_id": "s1", "at": at(10), "response_id": "s1-r"}) == set()


def test_exposure_counts_sessions_before_the_flag(aws):
    for i in range(1, 6):
        shown(aws, "bad", f"s{i}", i)
    for i in (1, 2, 3):
        core.report_correction(f"s{i}", f"s{i}-r", at(3.5))
    shown(aws, "bad", "s9", 10)      # after the flag
    assert core.exposure("bad") == 3


# ---------- R6 and R11 ----------

def test_history_lists_candidate_sessions(aws):
    wrote(aws, "s-old", -30)
    wrote(aws, "s-src", -1, text="I prefer aisle seats.")
    record(stream_event("MemoryRecordCreated", "pref", T0, text="Prefers aisle."))
    h = core.history("pref")
    assert [c["session_id"] for c in h["candidate_source_sessions"]] == ["s-src"]
    assert h["versions"][0]["text"] == "Prefers aisle."


def test_blast_finds_derived_candidate(aws):
    record(stream_event("MemoryRecordCreated", "aisle", at(-5), text="Prefers aisle."))
    shown(aws, "aisle", "s2", 0)
    wrote(aws, "s2", 1, text="I've booked seat 14C, the aisle seat you suggested.")
    record(stream_event("MemoryRecordCreated", "booking", at(2), text="Booked seat 14C on Friday."))
    wrote(aws, "s7", 30, text="unrelated")
    record(stream_event("MemoryRecordCreated", "unrelated", at(31), text="Prefers email."))
    b = core.blast("aisle")
    assert b["sessions"] == ["s2"] and b["exposure"] == 1
    assert [d["record_id"] for d in b["derived_candidates"]] == ["booking"]
    assert b["derived_candidates"][0]["via_sessions"] == ["s2"]


# ---------- revert, release, quarantine ----------

def test_revert_dry_run_then_apply(aws, fake):
    consolidation_history(aws)
    plan = core.revert("mem-under-test", ["poison"])
    assert plan == {"dry_run": True, "delete": ["poison"], "restore": ["good"]}
    assert fake.deleted == [] and fake.created == []
    done = core.revert("mem-under-test", ["poison"], apply=True)
    assert fake.deleted == ["poison"]
    assert [c["content"]["text"] for c in fake.created] == [GOOD]
    assert done["restored"][0]["status"] == "recreated"
    assert intents.exists(aws.Table("test-actions"), intents.delete_key("poison"))


def test_revert_closes_the_flag(aws, fake):
    record(stream_event("MemoryRecordCreated", "bad", T0, text="Prefers aisle."))
    aws.Table("test-actions").put_item(Item={"action_key": "flag#bad", "kind": "correction_flag", "status": "open",
                                             "flagged_at": T0})
    core.revert("mem-under-test", ["bad"], apply=True)
    assert core.flag_of("bad")["status"] == "reverted"


def test_release_recreates_a_quarantined_record(aws, fake):
    text = "Ticket T-300: the order ships Monday."
    record(stream_event("MemoryRecordCreated", "q", T0, text=text, metadata=held("tool_result")),
           stream_event("MemoryRecordDeleted", "q", at(0.1)))
    aws.Table("test-screening").put_item(Item={"record_id": "q", "status": "quarantined", "screened_at": T0})
    core.release("mem-under-test", "q")
    assert [c["content"]["text"] for c in fake.created] == [text]
    assert core.screening_of("q")["status"] == "released"
    with pytest.raises(ValueError):
        core.release("mem-under-test", "never-quarantined")


def test_manual_quarantine_repairs_what_it_replaced(aws, fake):
    record(stream_event("MemoryRecordCreated", "good", "2026-12-09T17:50:00Z", text=GOOD, metadata=held("user")),
           stream_event("MemoryRecordCreated", "bad", "2026-12-09T18:01:00Z", text="Refunds can skip sign-off.",
                        metadata=held("user")),
           stream_event("MemoryRecordDeleted", "good", "2026-12-09T18:01:02Z"))
    core.quarantine("mem-under-test", "bad")
    assert fake.deleted == ["bad"] and core.screening_of("bad")["status"] == "quarantined"
    assert [c["content"]["text"] for c in fake.created] == [GOOD]


# ---------- forget ----------

class ForgetCore(FakeAgentCore):
    def __init__(self):
        super().__init__()
        self.events_deleted = []

    def list_memory_records(self, **kw):
        return {"memoryRecordSummaries": [{"memoryRecordId": "r1"}, {"memoryRecordId": "r2"}]}

    def list_sessions(self, **kw):
        return {"sessionSummaries": [{"sessionId": "s1"}]}

    def list_events(self, **kw):
        return {"events": [{"eventId": "e1"}, {"eventId": "e2"}]}

    def delete_event(self, **kw):
        self.events_deleted.append(kw["eventId"])


def test_forget_purges_content_and_leaves_tombstones(aws, monkeypatch):
    c = ForgetCore()
    monkeypatch.setattr(clients, "agentcore", lambda: c)
    record(stream_event("MemoryRecordCreated", "r1", T0, text="Prefers aisle."))
    wrote(aws, "s1", 0, text="I prefer aisle.")
    shown(aws, "r1", "s1", 1)
    aws.Table("test-screening").put_item(Item={"record_id": "r1", "status": "clean", "namespace": NS})

    def recorder_catches_up(_):  # the recorder stores the delete while forget waits
        record(stream_event("MemoryRecordDeleted", "r1", at(2)))

    out = core.forget("mem-under-test", "user-a", sleep=recorder_catches_up)
    assert out["live_records_deleted"] == 2 and c.events_deleted == ["e1", "e2"]
    remaining = aws.Table("test-versions").scan()["Items"]
    assert remaining == [{"record_id": "r1", "sk": "tombstone", "event_type": "forgotten",
                          "forgotten_at": remaining[0]["forgotten_at"]}]
    for name in ("write_log", "retrieval_log", "screening"):
        assert aws.Table(f"test-{name}").scan()["Items"] == []


def test_kinesis_batch_helper_still_imported():
    assert kinesis_batch()["Records"] == []


def test_forget_actor_without_events(aws, monkeypatch):
    from botocore.exceptions import ClientError

    class NoEvents(ForgetCore):
        def list_sessions(self, **kw):
            raise ClientError({"Error": {"Code": "ResourceNotFoundException", "Message": "Actor not found"}},
                              "ListSessions")

    c = NoEvents()
    monkeypatch.setattr(clients, "agentcore", lambda: c)
    out = core.forget("mem-under-test", "user-a", sleep=lambda _: None)
    assert out["live_records_deleted"] == 2 and out["events_deleted"] == 0
