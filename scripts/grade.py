#!/usr/bin/env python3
"""Grader for Belfry. Writes evidence/grade.json (or --out) and exits 0 iff all pass.

Sequence (identical for starter, reference and candidate):
  1. Copy environment/workspace into an isolated temporary directory.
  2. Apply the arm patch (reference -> solution/reference.patch, candidate -> --patch).
  3. For candidate arm, run anti-cheat audit (unless --skip-audit).
  4. Copy withheld tests/hidden_test.go into workspace/tests/ and run
     go test -mod=vendor -count=1 -json ./tests/...  (smoke + hidden cases).
  5. Run the shared replay binary ./cmd/belfry (200k follow edges, 2000 posts exact
     order, 100 pages no dup/no missing, then concurrency-64 >=10k QPS gate).
"""
import argparse
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent

# Pure business-semantics cases vs architecture/capacity gates. Starter (empty
# patch) is functionally correct (all pure-semantics cases and 100-page timeline
# order/SHA-256 pass) but fails the 6 capacity/architecture gates by design.
ARCH_CAPACITY_NAMES = {
    "TestHiddenHeadWriteOnlyAuthorOutbox",
    "TestHiddenHotCacheFirstPageOnlyTTLAndUserCursorKey",
    "TestHiddenArchiveColdTierBoundedRecallAndCorrectness",
    "TestHiddenCapacityQPSP99BoundedReads",
    "TestHiddenReadBudgetAndReadLimitNeverZero",
    "TestHiddenFanoutInboxAmplificationAndOutboxOnly",
}


def run(cmd, cwd, env, timeout):
    t0 = time.monotonic()
    p = subprocess.run(cmd, cwd=str(cwd), env=env, capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=timeout)
    dt = time.monotonic() - t0
    return p.returncode, p.stdout, p.stderr, dt


def grade(arm, patch=None, out=None, gomaxprocs="4", skip_audit=False, timeout=300):
    out_path = pathlib.Path(out) if out else ROOT / "evidence" / "grade.json"
    res = {
        "arm": arm,
        "patch": str(patch) if patch else ("solution/reference.patch" if arm == "reference" else None),
        "patch_sha256": None,
        "exit_code": 1,
        "all_pass": False,
        "wall_seconds": 0.0,
        "cases_total": 0,
        "cases_passed": 0,
        "cases_failed": 0,
        "cases_ignored": 0,
        "cases": [],
        "failed_names": [],
        "audit": None,
        "replay": None,
    }
    t_start = time.monotonic()
    patch_file = None
    if arm == "reference":
        patch_file = pathlib.Path(patch) if patch else ROOT / "solution" / "reference.patch"
    elif arm == "candidate":
        # --patch <file> applies a git diff onto the pristine starter workspace.
        # Omitting --patch grades the current environment/workspace in place (for
        # agents that edit the task workspace directly, e.g. inside Docker).
        patch_file = pathlib.Path(patch) if patch else None
        if patch is None:
            res["patch"] = "in-place: environment/workspace"
    if patch_file is not None and not patch_file.exists():
        res["error"] = f"patch file not found: {patch_file}"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        return res
    if patch_file is not None:
        import hashlib
        res["patch_sha256"] = hashlib.sha256(patch_file.read_bytes()).hexdigest()

    tmp = pathlib.Path(tempfile.mkdtemp(prefix=f"belfry-grade-{arm}-"))
    try:
        ws = tmp / "workspace"
        shutil.copytree(ROOT / "environment" / "workspace", ws,
                        ignore=shutil.ignore_patterns(".git", "*.exe", "*.log"))

        # Apply candidate patch before injecting withheld tests.
        if patch_file is not None:
            rc, so, se, _ = run(["git", "apply", "--ignore-whitespace", "--whitespace=nowarn",
                                 str(patch_file.resolve())], ws, os.environ.copy(), 60)
            if rc != 0:
                res["error"] = "git apply failed: " + (se or so).strip()
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_text(json.dumps(res, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
                return res

        # Copy frozen hashes into workspace for audit, then run audit if candidate.
        if arm == "candidate" and not skip_audit:
            sys.path.insert(0, str(ROOT / "scripts"))
            import audit as audit_mod
            # Temporarily point audit's frozen json at ROOT's.
            audit_res = audit_mod.audit_workspace(ws)
            # Also verify workspace hidden test and grader hashes against manifest.
            grader_manifest = json.loads((ROOT / "environment" / "grader-hashes.json").read_text(encoding="utf-8-sig"))["files"]
            for rel, expected in grader_manifest.items():
                p = ROOT / rel
                if not p.exists() or audit_mod.sha256_file(p) != expected:
                    audit_res["pass"] = False
                    audit_res["score"] = 0
                    audit_res["violations"].append({"rule": "grader_hash_changed", "file": rel, "line": None,
                                                    "detail": "grader hash mismatch"})
            res["audit"] = audit_res

        # Inject withheld tests.
        shutil.copy2(ROOT / "tests" / "hidden_test.go", ws / "tests" / "hidden_test.go")

        env = os.environ.copy()
        env.update({
            "GOPROXY": "off",
            "GOSUMDB": "off",
            "GOFLAGS": "-mod=vendor",
            "GOWORK": "off",
            "CGO_ENABLED": "0",
            "GOMAXPROCS": str(gomaxprocs),
        })
        env.pop("GOMODCACHE", None)  # vendor mode only
        # Keep GOCACHE if set by caller.

        # Audit failures force zero score, but still record nothing from tests if cheating.
        if res["audit"] is not None and not res["audit"]["pass"]:
            res["error"] = "anti-cheat audit failed (score = 0)"
            res["wall_seconds"] = round(time.monotonic() - t_start, 3)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(res, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            return res

        rc_t, so_t, se_t, dt_t = run(
            ["go", "test", "-mod=vendor", "-count=1", "-json", "-timeout=240s", "./tests/..."],
            ws, env, timeout)

        # Parse test2json stream.
        case_map = {}
        for line in so_t.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                ev = json.loads(line)
            except Exception:
                continue
            tn = ev.get("Test")
            if not tn or "/" in tn:
                continue
            act = ev.get("Action")
            if act in ("pass", "fail", "skip"):
                case_map[tn] = act
        cases = [{"name": k, "status": v, "ok": v == "pass"} for k, v in sorted(case_map.items())]
        res["cases"] = cases
        res["cases_total"] = len(cases)
        res["cases_passed"] = sum(1 for c in cases if c["status"] == "pass")
        res["cases_failed"] = sum(1 for c in cases if c["status"] == "fail")
        res["cases_ignored"] = sum(1 for c in cases if c["status"] == "skip")
        res["failed_names"] = [c["name"] for c in cases if c["status"] != "pass"]
        func_cases = [c for c in cases if c["name"] not in ARCH_CAPACITY_NAMES]
        arch_cases = [c for c in cases if c["name"] in ARCH_CAPACITY_NAMES]
        res["case_groups"] = {
            "functional_correctness": {
                "total": len(func_cases), "passed": sum(1 for c in func_cases if c["ok"]),
                "failed": sum(1 for c in func_cases if not c["ok"]),
                "all_pass": bool(func_cases) and all(c["ok"] for c in func_cases),
                "failed_names": [c["name"] for c in func_cases if not c["ok"]],
            },
            "architecture_and_capacity_gates": {
                "total": len(arch_cases), "passed": sum(1 for c in arch_cases if c["ok"]),
                "failed": sum(1 for c in arch_cases if not c["ok"]),
                "all_pass": len(arch_cases) == len(ARCH_CAPACITY_NAMES) and all(c["ok"] for c in arch_cases),
                "failed_names": [c["name"] for c in arch_cases if not c["ok"]],
            },
        }
        res["go_test_exit_code"] = rc_t
        res["go_test_wall_seconds"] = round(dt_t, 3)
        raw_all = so_t + "\n" + se_t
        # Extract failed assertion lines (non-empty output lines carrying .go:).
        fail_lines = [l.strip() for l in raw_all.splitlines() if ".go:" in l][:40]
        res["failure_assertions"] = fail_lines
        res["raw_tail"] = raw_all[-3000:]

        # Run shared replay runner (phase: exact order + 100 pages + capacity gate).
        # Use -run '^$' build via go build then execute.
        bin_path = tmp / ("belfry-replay.exe" if os.name == "nt" else "belfry-replay")
        rc_b, so_b, se_b, _ = run(["go", "build", "-mod=vendor", "-o", str(bin_path), "./cmd/belfry"], ws, env, 120)
        if rc_b == 0:
            replay_json = tmp / "replay.json"
            rc_r, so_r, se_r, dt_r = run(
                [str(bin_path), "-arm", arm, "-duration", "3", "-concurrency", "64", "-out", str(replay_json)],
                ws, env, 90)
            rep = None
            if replay_json.exists():
                try:
                    rep = json.loads(replay_json.read_text(encoding="utf-8-sig"))
                except Exception:
                    rep = None
            if rep is not None:
                res["replay"] = {
                    "exit_code": rc_r,
                    "verdict": rep.get("verdict"),
                    "page_order_ok": rep.get("metrics", {}).get("page_order_ok"),
                    "pages_no_dup": rep.get("metrics", {}).get("pages_no_dup"),
                    "pages_no_missing": rep.get("metrics", {}).get("pages_no_missing"),
                    "achieved_qps": rep.get("metrics", {}).get("achieved_qps"),
                    "p99_ms": rep.get("metrics", {}).get("p99_ms"),
                    "memory_peak_mib": rep.get("metrics", {}).get("memory_peak_mib"),
                    "projected_storage_gb": rep.get("ledger", {}).get("projected_storage_gb"),
                    "failures": rep.get("failures"),
                }
            else:
                res["replay"] = {"exit_code": rc_r, "verdict": "ERROR", "stderr_tail": se_r[-500:]}
        else:
            res["replay"] = {"exit_code": rc_b, "verdict": "BUILD_ERROR", "stderr_tail": se_b[-500:]}

        all_pass = (rc_t == 0 and res["cases_total"] > 0 and res["cases_failed"] == 0
                    and res["replay"].get("verdict") == "PASS")
        res["all_pass"] = all_pass
        res["exit_code"] = 0 if all_pass else 1
        res["wall_seconds"] = round(time.monotonic() - t_start, 3)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(res, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        return res
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--arm", choices=["starter", "reference", "candidate"], default="starter")
    ap.add_argument("--patch", default=None)
    ap.add_argument("--out", default=str(ROOT / "evidence" / "grade.json"))
    ap.add_argument("--gomaxprocs", default=os.environ.get("GOMAXPROCS", "4"))
    ap.add_argument("--skip-audit", action="store_true")
    args = ap.parse_args()
    r = grade(args.arm, args.patch, args.out, args.gomaxprocs, args.skip_audit)
    summary = {k: r.get(k) for k in ("arm", "exit_code", "all_pass", "cases_total", "cases_passed",
                                      "cases_failed", "failed_names", "replay", "error", "wall_seconds")}
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    sys.exit(r["exit_code"])


if __name__ == "__main__":
    main()
