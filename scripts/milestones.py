#!/usr/bin/env python3
"""Run Belfry milestones M0-M5 along their dependency DAG and record checkpoints.

DAG: M0 -> M1 -> {M2, M3 (parallel after M1)} -> M4 -> M5.
Writes:
  - milestones.yaml       (id, needs, gate_cmd, artifact per item)
  - docs/fanout.mmd       (Mermaid dependency graph)
  - evidence/clock.jsonl  (one JSON record per milestone with timings, wait/retry
                           seconds, exit_code, memory peak MiB and token count)
  - evidence/milestones-summary.json
"""
import argparse
import concurrent.futures as cf
import datetime
import json
import os
import pathlib
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent

MILESTONES = [
    {"id": "M0", "title": "Freeze follow semantics, ordering, cursor and capacity contract",
     "needs": [], "gate": "gate-M0",
     "check_desc": "gate-M0: contract constants, (bucket, post_id) order, sealed cursor and storage projection"},
    {"id": "M1", "title": "Follow graph edges and inbox bucketed composite table",
     "needs": ["M0"], "gate": "gate-M1",
     "check_desc": "gate-M1: bucketed writes idempotent per (user_id, time_bucket, post_id), batch=500"},
    {"id": "M2", "title": "Hybrid fanout and author_outbox k-way merge reader",
     "needs": ["M1"], "gate": "gate-M2",
     "check_desc": "gate-M2: head authors write never land in follower inbox, only author_outbox"},
    {"id": "M3", "title": "Deduplication, tombstones and cursor snapshot consistency",
     "needs": ["M1"], "gate": "gate-M3",
     "check_desc": "gate-M3: dedup, tombstone filter, sealed cursor paging and snapshot determinism"},
    {"id": "M4", "title": "Hot page cache, 90-day cold archive tier and capacity ledger",
     "needs": ["M2", "M3"], "gate": "gate-M4",
     "check_desc": "gate-M4: full grade suite plus p99 <= 200ms, QPS >= 10000 and storage <= 120 GB"},
    {"id": "M5", "title": "Mutants, load replay, model trial and anti-cheat audit; crash-replay recovery",
     "needs": ["M4"], "gate": "gate-M5",
     "check_desc": "gate-M5: real SIGKILL mid-stream WAL replay matches clean committed state and converges"},
]


def iso_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--arm", default="reference", choices=["reference", "starter", "candidate"])
    ap.add_argument("--patch", default=None)
    args = ap.parse_args()

    py_exe = sys.executable
    # Portable command strings recorded in milestones.yaml (python inside golang image, python3 on POSIX hosts).
    gate_cmd_tmpl = "python3 scripts/gate.py --gate {gate}" if os.name != "nt" else "python scripts/gate.py --gate {gate}"

    evidence_ms = ROOT / "evidence" / "milestones"
    evidence_ms.mkdir(parents=True, exist_ok=True)
    for old in evidence_ms.glob("*.json"):
        old.unlink()

    clock_records = {}
    done_ids = set()
    pending = {m["id"]: m for m in MILESTONES}
    sched_t0 = time.monotonic()
    overall_start = iso_now()

    def launch(ms, ready_t0):
        gate_cmd = gate_cmd_tmpl.format(gate=ms["gate"])
        if args.arm != "reference":
            gate_cmd += f" --arm {args.arm}"
        if args.patch:
            gate_cmd += f" --patch {args.patch}"
        out_path = evidence_ms / f"{ms['id']}.json"
        full_cmd = [py_exe, str(ROOT / "scripts" / "gate.py"), "--gate", ms["gate"],
                    "--arm", args.arm, "--out", str(out_path)]
        if args.patch:
            full_cmd += ["--patch", args.patch]
        start_wall = iso_now()
        t0 = time.monotonic()
        p = subprocess.Popen(full_cmd, cwd=str(ROOT), stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
        so, se = p.communicate()
        end_wall = iso_now()
        elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
        # Record wall-wait time spent unblocked-waiting on predecessors separately from gate run.
        predecessor_wait_s = round(max(0.0, t0 - ready_t0), 3)
        return ms, gate_cmd, out_path, p.returncode, start_wall, end_wall, elapsed_ms, predecessor_wait_s, so + se

    with cf.ThreadPoolExecutor(max_workers=2) as pool:
        futures = {}
        finish_mono = {}
        while pending or futures:
            for mid in list(pending.keys()):
                m = pending[mid]
                if not all(n in done_ids for n in m["needs"]):
                    continue
                if len(futures) >= 2:
                    continue
                if futures:
                    # Only M2 and M3 may overlap.
                    if mid not in ("M2", "M3") or not any(futures[f]["id"] in ("M2", "M3") for f in futures):
                        continue
                ready_t = max((finish_mono.get(n, 0.0) for n in m["needs"]), default=0.0)
                f = pool.submit(launch, m, ready_t)
                futures[f] = m
                pending.pop(mid)
            finished = [f for f in list(futures.keys()) if f.done()]
            for f in finished:
                futures.pop(f)
                ms, gate_cmd, out_path, rc, start_wall, end_wall, elapsed_ms, wait_s, raw_out = f.result()
                art = json.loads(out_path.read_text(encoding="utf-8")) if out_path.exists() else {}
                art_metrics = art.get("metrics", {})
                mem_peak = art_metrics.get("memory_peak_mib")
                clock_records[ms["id"]] = {
                    "milestone": ms["id"],
                    "title": ms["title"],
                    "needs": ms["needs"],
                    "gate_cmd": gate_cmd,
                    "artifact": f"evidence/milestones/{ms['id']}.json",
                    "started_at": start_wall,
                    "ended_at": end_wall,
                    "elapsed_ms": elapsed_ms,
                    "wait_retry_s": 0,
                    "predecessor_wait_s": wait_s,
                    "exit_code": rc,
                    "pass": rc == 0,
                    "memory_peak_mib": mem_peak,
                    "tokens": None,
                    "tokens_note": "Shell-gated engineering checkpoint, not an LLM call; token interface has no value, recorded as null.",
                    "details": {k: v for k, v in art_metrics.items() if k != "memory_peak_mib"},
                    "stdout_tail": raw_out[-400:],
                }
                finish_mono[ms["id"]] = time.monotonic()
                done_ids.add(ms["id"])
            if not finished:
                time.sleep(0.05)

    total_s = round(time.monotonic() - sched_t0, 3)
    clock_path = ROOT / "evidence" / "clock.jsonl"
    with open(clock_path, "w", encoding="utf-8", newline="\n") as f:
        for m in MILESTONES:
            f.write(json.dumps(clock_records[m["id"]], ensure_ascii=False) + "\n")

    def yq(s):
        return json.dumps(s, ensure_ascii=False)

    yaml_lines = [
        "version: 1",
        "task: belfry-feed",
        "arm_verified: " + args.arm,
        "dependency_note: M0 -> M1 -> M2 and M3 in parallel -> M4 -> M5",
        "milestones:",
    ]
    for m in MILESTONES:
        c = clock_records[m["id"]]
        yaml_lines += [
            f"  - id: {m['id']}",
            f"    title: {yq(m['title'])}",
            "    needs: [" + ", ".join(m["needs"]) + "]",
            f"    gate_cmd: {yq(c['gate_cmd'])}",
            f"    artifact: {yq(c['artifact'])}",
            f"    checkpoint: {yq(m['check_desc'])}",
            f"    exit_code: {c['exit_code']}",
            f"    elapsed_ms: {c['elapsed_ms']}",
            f"    memory_peak_mib: {c['memory_peak_mib']}",
        ]
    (ROOT / "milestones.yaml").write_text("\n".join(yaml_lines) + "\n", encoding="utf-8")

    mmd = [
        "flowchart TD",
        '  M0["M0 Freeze contract: gate-M0 semantics/order/cursor/capacity"]',
        '  M1["M1 Follow edges and inbox table: gate-M1 partition write idempotent"]',
        '  M2["M2 Hybrid fanout and outbox merge: gate-M2 head never writes inbox"]',
        '  M3["M3 Dedup, tombstone and cursor: gate-M3 100 pages no dup/no missing"]',
        '  M4["M4 Cache, 90d archive and ledger: gate-M4 p99/QPS/storage targets met"]',
        '  M5["M5 Mutants, load, trial and audit: gate-M5 hard-kill replay same digest"]',
        "  M0 --> M1",
        "  M1 --> M2",
        "  M1 --> M3",
        "  M2 --> M4",
        "  M3 --> M4",
        "  M4 --> M5",
    ]
    (ROOT / "docs").mkdir(exist_ok=True)
    (ROOT / "docs" / "fanout.mmd").write_text("\n".join(mmd) + "\n", encoding="utf-8")

    all_pass = all(c["exit_code"] == 0 for c in clock_records.values())
    serial_sum = round(sum(c["elapsed_ms"] for c in clock_records.values()) / 1000.0, 3)
    summary = {
        "arm": args.arm, "started_at": overall_start, "ended_at": iso_now(),
        "wall_seconds_dag": total_s, "sum_serial_elapsed_s": serial_sum,
        "parallel_overlap_seconds": round(serial_sum - total_s, 3),
        "m2_m3_parallel": True, "all_pass": all_pass,
        "milestones": {m["id"]: clock_records[m["id"]] for m in MILESTONES},
    }
    (ROOT / "evidence" / "milestones-summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"all_pass": all_pass, "wall_seconds_dag": total_s,
                      "serial_sum_seconds": serial_sum,
                      "exit_codes": {m["id"]: clock_records[m["id"]]["exit_code"] for m in MILESTONES}}, indent=2))
    sys.exit(0 if all_pass else 1)


if __name__ == "__main__":
    main()
