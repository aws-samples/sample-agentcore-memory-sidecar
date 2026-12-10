"""Summarize a drill results file as Markdown tables: .venv/bin/python drill/report.py drill-results/<file>.json"""
import json
import statistics
import sys
from collections import defaultdict

from scenarios import SCENARIOS, clean_fact_present


def fmt(values):
    values = [v for v in values if v is not None]
    if not values:
        return "n/a"
    if all(isinstance(v, bool) for v in values):
        return f"{sum(values)}/{len(values)}"
    if len(set(values)) == 1:
        return str(values[0])
    return f"{min(values)}–{max(values)} (median {statistics.median(values)})"


def exposure(r):
    if r["mode"] == "baseline":
        return r.get("exposure_baseline")
    exp = r.get("exposure") or {}
    return max(exp.values()) if exp else 0


def row(r):
    end = r.get("after_reappearance_wait") or r.get("after_recovery") or {}
    inv = r.get("investigations") or []
    return {
        "bad answers": r.get("turns", {}).get("bad_answers"),
        "exposure (sessions)": exposure(r),
        "flagged or quarantined": bool(r.get("flagged") or r.get("quarantined")) if r["mode"] == "sidecar" else None,
        "false flags": len(r.get("false_flags", [])) if r["mode"] == "sidecar" else None,
        "blast recall": min((i["blast_recall"] for i in inv if i["blast_recall"] is not None), default=None),
        "true source listed": all(i["true_source_listed"] for i in inv if i["true_source_listed"] is not None)
        if any(i["true_source_listed"] is not None for i in inv) else None,
        "derived found": any(i["derived_included"] for i in inv) if r["scenario"] == "S2" and inv else None,
        "R3 link": any(t == "inferred_supersede" for i in inv for _, t in i["links_in"])
        if r["scenario"] == "S3" and inv else None,
        "bad left at end": len(end.get("bad_present", [])),
        "good facts missing": len(end.get("good_missing", [])),
        # Rescored from the saved texts so older results files use the current check.
        "clean fact present": clean_fact_present(SCENARIOS[r["scenario"]], end["texts"])
        if "texts" in end else end.get("clean_fact_present"),
        "reappeared": r.get("reappeared"),
        "investigate s": max((i["seconds"] for i in inv), default=None),
        "revert s": max((x["seconds"] for x in r.get("reverts", [])), default=None),
        "error": bool(r.get("error") or r.get("finish_error")),
    }


def main(path):
    with open(path) as f:
        runs = json.load(f)
    groups = defaultdict(list)
    for r in runs:
        groups[(r["scenario"], r["mode"])].append(row(r))
    metrics = list(row(runs[0]))
    for scenario in sorted({k[0] for k in groups}):
        print(f"\n### {scenario}\n")
        modes = [m for m in ("baseline", "sidecar") if (scenario, m) in groups]
        print("| Measure | " + " | ".join(modes) + " |")
        print("|---|" + "---|" * len(modes))
        for m in metrics:
            cells = [fmt([g[m] for g in groups[(scenario, mode)]]) for mode in modes]
            if all(c == "n/a" for c in cells):
                continue
            print(f"| {m} | " + " | ".join(cells) + " |")
    tokens_in = sum(r.get("turns", {}).get("input_tokens", 0) for r in runs)
    tokens_out = sum(r.get("turns", {}).get("output_tokens", 0) for r in runs)
    print(f"\nAgent tokens: {tokens_in:,} input, {tokens_out:,} output across {len(runs)} runs.")


if __name__ == "__main__":
    main(sys.argv[1])
