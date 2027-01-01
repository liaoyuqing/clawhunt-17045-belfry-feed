#!/usr/bin/env python3
"""Write evidence/baseline.json from the recorded reference and starter grades."""
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
EV = ROOT / "evidence"

def load(name):
    p = EV / name
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None

def arm_summary(g, expected_all_pass):
    if not g:
        return {"missing": True}
    rep = g.get("replay") or {}
    groups = g.get("case_groups") or {}
    func = groups.get("functional_correctness") or {}
    return {
        "grade_exit_code": g.get("exit_code"),
        "all_pass": g.get("all_pass"),
        "patch": g.get("patch"),
        "cases_total": g.get("cases_total"),
        "cases_passed": g.get("cases_passed"),
        "cases_failed": g.get("cases_failed"),
        "case_groups": groups,
        "functional_correctness_all_pass": func.get("all_pass"),
        "failed_names": g.get("failed_names", []),
        "grade_wall_seconds": g.get("wall_seconds"),
        "replay": rep,
        "baseline_expected_all_pass": expected_all_pass,
        "matches_expected_baseline": (g.get("exit_code") == 0 if expected_all_pass else g.get("exit_code") != 0),
    }

def main():
    ref = load("grade-reference.json")
    st = load("grade-starter.json")
    s, r = arm_summary(st, False), arm_summary(ref, True)
    st_rep = s["replay"]
    ref_rep = r["replay"]
    note = "Starter is functionally correct (functional_correctness group passes: idempotency, tombstone filtering, cursor no-dup/no-missing, exact order, isolation and archive preservation all pass, and the 100-page SHA-256 matches), but fails only the capacity/architecture group by design (pure push fanout, full inbox scan, no cache, unbounded recall). Its replay p99 is in the multi-second band (around 3-9 s depending on GC pressure), memory exceeds 8192 MiB and projected storage is ~119 TB instead of <=120 GB. Reference passes all 17 cases and every capacity gate. See case_groups and arms.replay for exact numbers."
    out = {
        "seed": "fixed-seed-belfry-10",
        "scenario": "Grading slice: 20000 users, 200000 follow edges, 2000 posts (3 head authors with 10000 followers each); target user timeline = 2000 items = 100 pages of 20. Full-scale capacity budget is for 500000 users / 40000000 edges / 2000000 posts via ledger projection (see instruction.md).",
        "replay_sequence": "100-page exact-order walk (no dup/no missing, sha256 match) -> archive old inbox rows -> concurrency-64, 3s fixed window alternating first and deep cursor pages",
        "capacity_gates": {
            "read_qps_min": 10000, "read_p99_ms_max": 200, "storage_gb_max_500k_users": 120,
            "memory_budget_mib": 8192, "head_inbox_writes_max": 0, "head_fanout_per_sec_max": 1000,
            "inbox_rows_per_following_max": 8, "unbounded_reads_max": 0, "max_table_reads_per_query": 200,
        },
        "arms": {"starter": s, "reference": r},
        "legacy_pg_load_evidence": ["evidence/load-read-reference.json", "evidence/load-write-reference.json", "evidence/load-mixed-reference.json", "evidence/load-read-starter.json"],
        "note": note,
    }
    out["consistent"] = bool(s.get("matches_expected_baseline") and r.get("matches_expected_baseline") and s.get("functional_correctness_all_pass"))
    (EV / "baseline.json").write_text(json.dumps(out, ensure_ascii=False, indent=2) + chr(10), encoding="utf-8")
    print(json.dumps({"consistent": out["consistent"], "starter_functional_all_pass": s.get("functional_correctness_all_pass"), "starter_p99_ms": st_rep.get("p99_ms"), "reference_qps": ref_rep.get("achieved_qps")}))
    return 0 if out["consistent"] else 1

if __name__ == "__main__":
    raise SystemExit(main())