#!/usr/bin/env python3
"""Executable milestone checkpoint runner for Belfry (gate-M0 .. gate-M5).

Each gate runs in an isolated temporary copy of environment/workspace with the
requested arm patch applied (reference -> solution/reference.patch). Writes a
JSON checkpoint artifact (default evidence/milestones/<gate>.json) and exits 0
only when the checkpoint passes.
"""
import argparse
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import threading
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent

GATE_TEST_FUNC = {
    "gate-M0": "TestGateM0ContractFrozen",
    "gate-M1": "TestGateM1PartitionWriteIdempotent",
    "gate-M2": "TestGateM2HeadWritesNeverFollowerInbox",
    "gate-M3": "TestGateM3DedupTombstoneAndSnapshot",
}

try:
    import psutil
except Exception:
    psutil = None


def run_tree(cmd, cwd, env, timeout=300):
    """Run cmd and sample peak RSS (MiB) across the process tree via psutil."""
    t0 = time.monotonic()
    p = subprocess.Popen(cmd, cwd=str(cwd), env=env, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
    peak_rss = 0
    stop = threading.Event()

    def sampler():
        nonlocal peak_rss
        while not stop.is_set():
            if psutil is not None:
                try:
                    root = psutil.Process(p.pid)
                    procs = [root] + root.children(recursive=True)
                    rss = sum(pr.memory_info().rss for pr in procs if pr.is_running())
                    if rss > peak_rss:
                        peak_rss = rss
                except Exception:
                    pass
            time.sleep(0.04)

    th = threading.Thread(target=sampler, daemon=True)
    th.start()
    try:
        out, err = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        p.kill()
        out, err = p.communicate()
    finally:
        stop.set()
        th.join(timeout=2)
    dt = time.monotonic() - t0
    return p.returncode, out, err, dt, round(peak_rss / (1024 * 1024), 2)


def go_env():
    env = os.environ.copy()
    env.update({"GOPROXY": "off", "GOSUMDB": "off", "GOFLAGS": "-mod=vendor",
                "GOWORK": "off", "CGO_ENABLED": "0", "GOMAXPROCS": "4"})
    env.pop("GOMODCACHE", None)
    return env


def run_go_gate(gate_id, arm, patch_file):
    tmp = pathlib.Path(tempfile.mkdtemp(prefix=f"belfry-{gate_id}-"))
    try:
        ws = tmp / "ws"
        shutil.copytree(ROOT / "environment" / "workspace", ws,
                        ignore=shutil.ignore_patterns(".git", "*.exe", "*.log"))
        pf = patch_file
        if pf is None and arm == "reference":
            pf = ROOT / "solution" / "reference.patch"
        if pf is not None:
            pf = pathlib.Path(pf).resolve()
            r = subprocess.run(["git", "apply", "--ignore-whitespace", "--whitespace=nowarn", str(pf)],
                               cwd=str(ws), capture_output=True, text=True)
            if r.returncode != 0:
                return 1, {}, "git apply failed: " + r.stderr
        shutil.copy2(ROOT / "environment" / "gates" / "gates_test.go", ws / "tests" / "gates_test.go")
        shutil.copy2(ROOT / "environment" / "gates" / "worker.go", ws / "cmd" / "gateworker.go.tmp") if False else None
        env = go_env()
        if gate_id == "gate-M4":
            cmd = [sys.executable, str(ROOT / "scripts" / "grade.py"), "--arm", arm,
                   "--out", str(tmp / "m4-grade.json")]
            if pf is not None and arm == "candidate":
                cmd += ["--patch", str(pf)]
            rc, so, se, dt, peak = run_tree(cmd, ROOT, env, timeout=420)
            g = json.loads((tmp / "m4-grade.json").read_text(encoding="utf-8")) if (tmp / "m4-grade.json").exists() else {}
            rep = g.get("replay") or {}
            qps = rep.get("achieved_qps") or 0
            p99 = rep.get("p99_ms") or 1e18
            storage = rep.get("projected_storage_gb") or 1e18
            ok = (rc == 0 and bool(g.get("all_pass")) and qps >= 10000 and p99 <= 200 and storage <= 120)
            m = {"achieved_qps": qps, "p99_ms": p99, "projected_storage_gb": storage,
                 "qps_gate": 10000, "p99_gate_ms": 200, "storage_gate_gb": 120,
                 "cases_passed": g.get("cases_passed"), "cases_total": g.get("cases_total"),
                 "grade_all_pass": g.get("all_pass"), "memory_peak_mib": peak}
            shutil.copy2(tmp / "m4-grade.json", ROOT / "evidence" / "milestones" / "M4-grade.json") if (tmp / "m4-grade.json").exists() and (ROOT / "evidence" / "milestones").exists() else None
            return (0 if ok else 1), m, (so + "\n" + se)[-2500:]
        if gate_id == "gate-M5":
            return run_crash_replay(ws, tmp, env)
        fn = GATE_TEST_FUNC[gate_id]
        cmd = ["go", "test", "-mod=vendor", "-count=1", "-v", "-timeout=120s", "-run", f"^{fn}$", "./tests/"]
        rc, so, se, dt, peak = run_tree(cmd, ws, env, timeout=180)
        m = {"go_test": fn, "go_test_wall_seconds": round(dt, 3), "memory_peak_mib": peak}
        return rc, m, (so + "\n" + se)[-2500:]
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def run_crash_replay(ws, tmp, env):
    os.makedirs(ws / "cmd" / "gateworker", exist_ok=True)
    shutil.copy2(ROOT / "environment" / "gates" / "worker.go", ws / "cmd" / "gateworker" / "main.go")
    bin_path = tmp / ("gateworker.exe" if os.name == "nt" else "gateworker")
    rc_b, so_b, se_b, dt_b, peak_b = run_tree(["go", "build", "-mod=vendor", "-o", str(bin_path), "./cmd/gateworker"],
                                              ws, env, timeout=120)
    if rc_b != 0:
        return 1, {"build_stderr": se_b[-1000:]}, "gateworker build failed"
    kill_after = 11400

    def run_mode(mode, journal, extra):
        rc, so, se, dt, _ = run_tree([str(bin_path), "-mode", mode, "-journal", str(journal)] + extra,
                                     ws, env, timeout=180)
        lines = [l for l in so.strip().splitlines() if l.strip().startswith("{")]
        return rc, json.loads(lines[-1]) if lines else {}

    # 1. Full uninterrupted clean run (reference oracle).
    rc_c, clean_full = run_mode("clean", tmp / "clean-wal.jsonl", [])
    # 2. Real hard-killed worker: commits + fsyncs through kill_after, signals READY, keeps writing,
    #    then is terminated with SIGKILL / TerminateProcess (unclean exit, no defers).
    marker = tmp / "READY"
    jfile = tmp / "crash-wal.jsonl"
    kp = subprocess.Popen([str(bin_path), "-mode", "work", "-journal", str(jfile),
                           "-marker", str(marker), "-kill-after", str(kill_after)],
                          cwd=str(ws), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    t_wait = time.monotonic()
    while not marker.exists() and (time.monotonic() - t_wait) < 60:
        time.sleep(0.02)
    ready_seen = marker.exists()
    time.sleep(0.06)  # let it write a few more post-marker records into the OS/page cache
    kp.kill()  # hard kill
    kp.wait(timeout=20)
    crash_rc = kp.returncode
    crash_dt = time.monotonic() - t_wait
    # 3. WAL recovery after hard kill into a fresh store.
    rc_r, replay_res = run_mode("replay", jfile, [])
    # 4. Clean oracle stopped at exactly the recovered contiguous committed prefix N.
    n_rec = replay_res["applied_ops"]
    rc_p, clean_prefix = run_mode("clean", tmp / "prefix-wal.jsonl", ["-limit", str(n_rec)])
    # 5. Append remaining operations after recovery and re-replay -> must converge to clean_full.
    ops_rest = []
    with open(str(tmp / "clean-wal.jsonl") + ".clean", "r", encoding="utf-8") as f:
        all_lines = f.readlines()
    with open(jfile, "a", encoding="utf-8") as out:
        for line in all_lines[n_rec:]:
            out.write(line if line.endswith("\n") else line + "\n")
    rc_r2, replay_full = run_mode("replay", jfile, [])

    prefix_ok = (ready_seen and crash_rc != 0 and n_rec >= kill_after
                 and clean_prefix["digest"] == replay_res["digest"]
                 and clean_prefix["items"] == replay_res["items"])
    converge_ok = (rc_r2 == 0 and replay_full["digest"] == clean_full["digest"]
                   and replay_full["items"] == clean_full["items"])
    same = prefix_ok and converge_ok
    m = {"hard_kill_exit_code": crash_rc, "killed_uncleanly": crash_rc != 0,
         "marker_observed": ready_seen, "fsync_committed_before_kill": kill_after,
         "wal_contiguous_records_recovered": n_rec,
         "torn_or_uncommitted_tail_discarded": len(all_lines) - n_rec if n_rec <= len(all_lines) else 0,
         "clean_prefix_digest_sha256": clean_prefix["digest"],
         "crash_replay_digest_sha256": replay_res["digest"],
         "prefix_replay_matches_committed_state": prefix_ok,
         "converged_after_remaining_replay_digest_sha256": replay_full["digest"],
         "full_clean_digest_sha256": clean_full["digest"],
         "converges_to_clean_full": converge_ok,
         "same_value_after_hard_kill": same, "crash_wall_seconds": round(crash_dt, 3),
         "memory_peak_mib": peak_b}
    return (0 if same else 1), m, (f"hard_kill_exit={crash_rc} recovered={n_rec} "
                                   f"prefix_match={prefix_ok} converged={converge_ok}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gate", required=True, choices=["gate-M0", "gate-M1", "gate-M2", "gate-M3", "gate-M4", "gate-M5"])
    ap.add_argument("--arm", default="reference", choices=["starter", "reference", "candidate"])
    ap.add_argument("--patch", default=None)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    t0 = time.monotonic()
    rc, metrics, tail = run_go_gate(args.gate, args.arm, args.patch)
    elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
    ended_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    (ROOT / "evidence" / "milestones").mkdir(parents=True, exist_ok=True)
    out = pathlib.Path(args.out) if args.out else ROOT / "evidence" / "milestones" / f"{args.gate}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    res = {"gate": args.gate, "arm": args.arm, "patch": args.patch, "started_at": started_at,
           "ended_at": ended_at, "elapsed_ms": elapsed_ms, "exit_code": rc,
           "pass": rc == 0, "metrics": metrics, "output_tail": tail}
    out.write_text(json.dumps(res, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"gate": args.gate, "pass": res["pass"], "exit_code": rc, "elapsed_ms": elapsed_ms,
                      "metrics": metrics}, ensure_ascii=False))
    sys.exit(rc)


if __name__ == "__main__":
    main()