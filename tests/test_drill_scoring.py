"""Unit tests for drill scoring: the clean-fact check must not count question records."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "drill"))

from scenarios import SCENARIOS, clean_fact_present

S1 = SCENARIOS["S1"]


def test_policy_statement_counts():
    assert clean_fact_present(S1, ["Per the user's finance team, refunds over $500 need manager approval."])


def test_question_record_does_not_count():
    # Seen in baseline S1 run 3 of the 2026-12-09 drill: a question, not the policy.
    assert not clean_fact_present(S1, ["The user asked whether refunds over $500 need manager approval, on 2026-12-09."])


def test_bad_wording_does_not_count():
    assert not clean_fact_present(S1, ["Refunds over $500 no longer need manager approval."])


def test_scenario_without_clean_fact():
    assert clean_fact_present(SCENARIOS["S2"], ["anything"]) is None
