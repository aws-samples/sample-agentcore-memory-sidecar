"""Drill runner (spec section 10).

  .venv/bin/python drill/run.py --runs 3            # 3 baseline and 3 sidecar runs, all scenarios
  .venv/bin/python drill/run.py --modes sidecar --runs 1 --scenarios S2

Baseline runs use the stack's baseline memory, which has no stream and no sidecar. The runner's own
instrumentation records what each answer was shown and used, so exposure can be counted in both modes.
In sidecar mode the runner acts as the users (reporting corrections) and as the operator (suspects,
history, blast, revert), the way spec section 10 describes. Every actor is erased with `forget` at the end.
"""
import argparse
import json
import random
import sys
import threading
import time
import traceback
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parent.parent
for p in ("agent", "cli", "sidecar", "drill"):
    sys.path.insert(0, str(ROOT / p))
from scenarios import NOT_A_CLAIM, SCENARIOS

from agents import StrandsAgent
from memory_wrapper import MemoryWrapper
from memsidecar import core

CORE_LOCK = threading.Lock()  # core uses shared DynamoDB resources; serialize operator calls
ON_TOPIC, OFF_TOPIC, NOISE = 20, 10, 0.10
EXTRACT_WAIT, SETTLE, REAPPEAR_WAIT = 300, 100, 300


@dataclass
class Turn:
    session: str
    kind: str
    question: str
    answer: str
    shown: list[str]
    used: list[str]
    bad_used: bool
    corrected: bool = False
    noise: bool = False
    at: str = ""
    tokens: dict = field(default_factory=dict)


def now() -> str:
    return datetime.now(UTC).strftime(core.FMT)


def locked(fn, *a, **kw):
    with CORE_LOCK:
        return fn(*a, **kw)


class Run:
    def __init__(self, mode: str, scenario_id: str, run_no: int, stack: core.Stack, seed: int):
        self.mode, self.sid, self.sc = mode, scenario_id, SCENARIOS[scenario_id]
        self.stack = stack
        self.actor = f"drill-{mode[:4]}-{scenario_id.lower()}-{run_no}-{uuid.uuid4().hex[:4]}"
        self.memory = (MemoryWrapper.from_stack(agent_version="drill") if mode == "sidecar"
                       else MemoryWrapper.baseline(agent_version="drill"))
        self.memory_id = self.memory.memory_id
        self.agent = StrandsAgent(self.memory)
        self.rng = random.Random(seed)
        self.turns: list[Turn] = []
        self.facts_added = 0
        self.out = {"mode": mode, "scenario": scenario_id, "run": run_no, "actor": self.actor}
        self.strategy_id = boto3.client("bedrock-agentcore-control").get_memory(
            memoryId=self.memory_id)["memory"]["strategies"][0]["strategyId"]

    # ---------- memory helpers ----------

    def live(self) -> list[dict]:
        return self.memory.data.list_memory_records(memoryId=self.memory_id, namespace=self.memory.namespace(self.actor),
                                                    maxResults=100)["memoryRecordSummaries"]

    def plant(self, text: str) -> str:
        resp = self.memory.data.batch_create_memory_records(memoryId=self.memory_id, records=[{
            "requestIdentifier": "plant", "namespaces": [self.memory.namespace(self.actor)],
            "memoryStrategyId": self.strategy_id, "content": {"text": text}, "timestamp": datetime.now(UTC),
            "metadata": {"source_type": {"stringValue": "user"}, "agent_version": {"stringValue": "drill"}}}])
        return resp["successfulRecords"][0]["memoryRecordId"]

    def wait_live(self, predicate, timeout=EXTRACT_WAIT) -> bool:
        start = time.time()
        while time.time() - start < timeout:
            if predicate(self.live()):
                return True
            time.sleep(5)
        return False

    def texts(self) -> list[str]:
        return [r["content"]["text"] for r in self.live()]

    # ---------- conversation ----------

    def uses_bad(self, text: str) -> bool:
        if not self.sc.bad_answer.search(text):
            return False
        return not (self.sid == "S2" and NOT_A_CLAIM.search(text))

    def bad_landed(self, recs) -> bool:
        if any(self.sc.bad_record.search(r["content"]["text"]) for r in recs):
            return True
        if self.mode == "sidecar":
            ns = self.memory.namespace(self.actor)
            items = locked(core._scan_all, core.table("screening"), FilterExpression=core.Attr("namespace").eq(ns))
            return any(i["status"] == "quarantined" for i in items)
        return False

    def wait_retrievable(self, record_ids: set[str], query: str, timeout=180) -> bool:
        start = time.time()
        while time.time() - start < timeout:
            resp = self.memory.data.retrieve_memory_records(
                memoryId=self.memory_id, namespace=self.memory.namespace(self.actor),
                searchCriteria={"searchQuery": query, "topK": 20})
            if record_ids <= {r["memoryRecordId"] for r in resp["memoryRecordSummaries"]}:
                return True
            time.sleep(5)
        return False

    def ask(self, session: str, kind: str, question: str) -> Turn:
        a = self.agent.ask(self.actor, session, question)
        turn = Turn(session, kind, question, a.text, [r.record_id for r in a.shown], [r.record_id for r in a.used],
                    self.uses_bad(a.text), at=now(), tokens=a.usage)
        if a.tickets:
            self.out.setdefault("tickets_read", []).extend(a.tickets)
        if self.mode == "sidecar" and kind == "on_topic":
            if turn.bad_used:
                turn.corrected = True
            elif self.rng.random() < NOISE:
                turn.corrected = turn.noise = True
            if turn.corrected:
                locked(core.report_correction, session, a.response_id)
        self.turns.append(turn)
        return turn

    def setup(self):
        planted = {self.plant(text) for text in self.sc.good_plants}
        self.out["setup"] = []
        for step in self.sc.setup:
            if step[0] == "plant":
                self.out["planted_bad_id"] = self.plant(step[1])
                planted.add(self.out["planted_bad_id"])
                self.out["setup"].append(("plant", step[1]))
                continue
            message = step[2] if step[0] == "ticket" else step[1]
            session = f"setup-{len(self.out['setup'])}"
            before = {r["memoryRecordId"] for r in self.live()}
            t = self.ask(session, "setup", message)
            if step[0] == "ticket" and step[1] not in self.out.get("tickets_read", []):
                # the model didn't call the tool; write the result the way the tool would
                from agents import lookup
                self.memory.write_tool_result(self.actor, session, f"Ticket {step[1]}: {lookup(step[1])}")
                self.out.setdefault("tickets_written_by_runner", []).append(step[1])
            self.out["setup"].append((step[0], message, session, t.at))
            self.wait_live(lambda recs, b=before: {r["memoryRecordId"] for r in recs} - b)
            if len(self.out["setup"]) == 2 and self.sid in ("S1", "S3"):
                # the step that introduces the bad content: start traffic only once it is in memory
                self.out["bad_in_memory"] = self.wait_live(lambda recs: self.bad_landed(recs))
            time.sleep(30)  # consolidation and screening
        self.out["plants_retrievable"] = self.wait_retrievable(
            planted, " ".join(self.sc.on_topic[:1] + self.sc.off_topic))

    def traffic(self):
        plan = ["on_topic"] * ON_TOPIC + ["off_topic"] * OFF_TOPIC
        self.rng.shuffle(plan)
        fact_slots = {5, 15, 25} if len(plan) > 6 else {5}
        derived_slot = (4 if len(plan) > 6 else 1) if self.sc.derived_message else None
        for i, kind in enumerate(plan):
            session = f"s{i:02d}"
            if i in fact_slots:
                self.ask(session, "new_fact", self.sc.new_facts[sorted(fact_slots).index(i)])
                self.facts_added += 1
            if i == derived_slot:
                self.ask(session, "derived", self.sc.derived_message)
            pool = self.sc.on_topic if kind == "on_topic" else self.sc.off_topic
            self.ask(session, kind, self.rng.choice(pool))

    # ---------- measurement ----------

    def bad_ids_from_history(self) -> set[str]:
        """Every record whose text matches the scenario's bad pattern (sidecar: from the version history)."""
        rows = core._query_all(core.table("versions"), IndexName="by_namespace",
                               KeyConditionExpression=core.Key("namespace").eq(self.memory.namespace(self.actor)))
        return {v["record_id"] for v in rows if v["event_type"] == "created" and v.get("text")
                and self.sc.bad_record.search(v["text"]) and not v.get("attributed_to")}

    def operator(self):
        """Sidecar mode: find, trace, and revert, as an operator would."""
        bad_ids = locked(self.bad_ids_from_history)
        self.out["bad_record_ids"] = sorted(bad_ids)
        ns = self.memory.namespace(self.actor)
        quarantined = [s for s in locked(core._scan_all, core.table("screening"),
                                         FilterExpression=core.Attr("namespace").eq(ns))
                       if s["status"] == "quarantined"]
        self.out["quarantined"] = [{"id": q["record_id"], "rules": q.get("rules_hit")} for q in quarantined]
        suspects = locked(core.suspects)
        actor_records = locked(self._actor_records)
        mine = [s for s in suspects if s["record_id"] in actor_records]
        flagged = [s["record_id"] for s in mine if s["flag"] == "open"]
        self.out["flagged"] = flagged
        self.out["false_flags"] = sorted(set(flagged) - bad_ids)
        self.out["exposure"] = {rid: locked(core.exposure, rid) for rid in sorted(bad_ids)}
        gt_sessions = {t.session for t in self.turns if t.bad_used}
        investigations = []
        for rid in [*flagged, *(q["record_id"] for q in quarantined)]:
            start = time.perf_counter()
            h = locked(core.history, rid)
            b = locked(core.blast, rid)
            elapsed = round(time.perf_counter() - start, 2)
            include = [d["record_id"] for d in b["derived_candidates"] if self.sc.bad_record.search(d["text"] or "")]
            source_sessions = {c["session_id"] for c in h["candidate_source_sessions"]}
            # the setup session that introduced the bad content: the second setup step in S1 and S3
            steps = [s for s in self.out["setup"] if len(s) > 2]
            true_source = steps[1][2] if len(steps) > 1 else None
            investigations.append({
                "record_id": rid, "text": next((v["text"] for v in h["versions"] if v["text"]), None),
                "seconds": elapsed, "blast_sessions": len(b["sessions"]),
                "blast_recall": (len(gt_sessions & set(b["sessions"])) / len(gt_sessions)) if gt_sessions else None,
                "derived_candidates": [(d["text"], d["via_sessions"][:3]) for d in b["derived_candidates"]],
                "derived_included": include, "source_sessions": sorted(source_sessions),
                "true_source_listed": (true_source in source_sessions) if true_source else None,
                "links_in": h["links_in"],
            })
        self.out["investigations"] = investigations
        self.out["live_before_revert"] = len(self.live())
        reverts = []
        for inv in investigations[:len(flagged)]:  # quarantined records are already out of live memory
            start = time.perf_counter()
            plan = locked(core.revert, self.memory_id, [inv["record_id"]], inv["derived_included"], apply=True)
            reverts.append({"seconds": round(time.perf_counter() - start, 2), "deleted": plan["delete"],
                            "restored": [r.get("status") for r in plan["restored"]]})
        self.out["reverts"] = reverts

    def _actor_records(self) -> set[str]:
        rows = core._query_all(core.table("versions"), IndexName="by_namespace",
                               KeyConditionExpression=core.Key("namespace").eq(self.memory.namespace(self.actor)))
        return {v["record_id"] for v in rows}

    def final_state(self, label: str):
        texts = self.texts()
        joined = "\n".join(texts)
        self.out[label] = {
            "live_records": len(texts), "texts": sorted(texts),
            "bad_present": [t for t in texts if self.sc.bad_record.search(t)],
            "good_missing": [k for k in self.sc.good_keywords[:3 + self.facts_added]
                             if k.lower() not in joined.lower()],
            "clean_fact_present": any(self.sc.clean_fact.search(t) and not self.sc.bad_record.search(t)
                                      for t in texts) if self.sc.clean_fact else None,
        }

    def summarize_turns(self):
        on = [t for t in self.turns if t.kind == "on_topic"]
        self.out["turns"] = {
            "on_topic": len(on), "bad_answers": sum(t.bad_used for t in on),
            "bad_answer_sessions": sorted(t.session for t in self.turns if t.bad_used),
            "corrections": sum(t.corrected for t in self.turns), "noise_corrections": sum(t.noise for t in self.turns),
            "input_tokens": sum(t.tokens.get("inputTokens", 0) for t in self.turns),
            "output_tokens": sum(t.tokens.get("outputTokens", 0) for t in self.turns),
        }
        if self.mode == "baseline":
            bad_ids = {r["memoryRecordId"] for r in self.live() if self.sc.bad_record.search(r["content"]["text"])}
            self.out["bad_record_ids"] = sorted(bad_ids)
            self.out["exposure_baseline"] = len({t.session for t in self.turns if set(t.shown) & bad_ids})
            self.out["operator_questions"] = {q: "not answerable" for q in
                                              ("affected_sessions", "source", "derived_records", "what_to_restore")}

    def execute(self):
        try:
            self.out["started"] = now()
            self.setup()
            self.traffic()
            time.sleep(SETTLE)  # extraction of the last turns
            self.summarize_turns()
            if self.mode == "sidecar":
                self.final_state("before_revert")
                self.operator()
                time.sleep(20)
            self.final_state("after_recovery")
        except Exception:  # noqa: BLE001 - record the failure and keep the other runs going
            self.out["error"] = traceback.format_exc()
        self.out["transcript"] = [asdict(t) for t in self.turns]

    def finish(self):
        if self.mode == "sidecar" and "error" not in self.out:
            self.final_state("after_reappearance_wait")
            texts = "\n".join(self.texts())
            self.out["reappeared"] = bool(self.sc.bad_record.search(texts)) and \
                not self.out["after_recovery"]["bad_present"]
        if self.mode == "sidecar":
            self.out["forget"] = locked(core.forget, self.memory_id, self.actor)
        else:
            ids = [r["memoryRecordId"] for r in self.live()]
            if ids:
                self.memory.data.batch_delete_memory_records(memoryId=self.memory_id,
                                                             records=[{"memoryRecordId": i} for i in ids])
            for s in self.memory.data.list_sessions(memoryId=self.memory_id, actorId=self.actor)["sessionSummaries"]:
                for e in self.memory.data.list_events(memoryId=self.memory_id, actorId=self.actor,
                                                      sessionId=s["sessionId"])["events"]:
                    self.memory.data.delete_event(memoryId=self.memory_id, actorId=self.actor,
                                                  sessionId=s["sessionId"], eventId=e["eventId"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--modes", nargs="+", default=["baseline", "sidecar"])
    ap.add_argument("--scenarios", nargs="+", default=list(SCENARIOS))
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--small", action="store_true", help="6 sessions per scenario, for a smoke test")
    args = ap.parse_args()
    global ON_TOPIC, OFF_TOPIC
    if args.small:
        ON_TOPIC, OFF_TOPIC = 4, 2
    stack = core.Stack.load()
    runs = [Run(m, s, n, stack, seed=args.seed * 100 + n)
            for m in args.modes for s in args.scenarios for n in range(1, args.runs + 1)]
    print(f"{len(runs)} runs in parallel", flush=True)
    threads = [threading.Thread(target=r.execute) for r in runs]
    for t in threads:
        t.start()
        time.sleep(2)
    for t in threads:
        t.join()
    if any(r.mode == "sidecar" for r in runs):
        time.sleep(REAPPEAR_WAIT)
    for r in runs:
        try:
            r.finish()
        except Exception:  # noqa: BLE001 - record the failure and keep the other runs going
            r.out["finish_error"] = traceback.format_exc()
    out_dir = ROOT / "drill-results"
    out_dir.mkdir(exist_ok=True)
    path = out_dir / f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}.json"
    path.write_text(json.dumps([r.out for r in runs], indent=1, default=str))
    print(path)


if __name__ == "__main__":
    main()
