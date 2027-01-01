#!/usr/bin/env python3
"""Self-contained Harbor verifier driver run from /tests by tests/test.sh.

Reads the agent-modified workspace (default /workspace), runs the anti-cheat audit
and the 17-case suite plus the shared replay capacity harness, then writes:
  <out>/grade.json   detailed JSON report
  <out>/score.json   summary with reward and pass/fail fields
  <out>/reward.txt   1 or 0 (fail-closed: any exception, OOM or missing JSON -> 0)
Exits 0 iff reward is 1, else 1.
"""
import argparse
import json
import pathlib
import sys
import time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "grader"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace", default=None)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    ws = pathlib.Path(args.workspace) if args.workspace else pathlib.Path('/workspace')
    out_dir = pathlib.Path(args.out) if args.out else pathlib.Path('/logs/verifier')
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
    except Exception:
        out_dir = pathlib.Path('/tmp/verifier')
        out_dir.mkdir(parents=True, exist_ok=True)

    out_json = out_dir / "grade.json"
    reward = 0
    err = None
    g = {}
    t0 = time.monotonic()
    try:
        if not (ws / "go.mod").is_file():
            raise RuntimeError(f"candidate workspace {ws} has no go.mod")
        import grade as grade_mod  # tests/grader/grade.py
        g = grade_mod.grade("candidate", None, str(out_json), ws_dir=ws)
        audit_pass = bool((g.get("audit") or {}).get("pass"))
        all_pass = (g.get("all_pass") is True and g.get("exit_code") == 0
                    and audit_pass and g.get("cases_total") == 17
                    and g.get("cases_passed") == 17 and g.get("cases_failed") == 0)
        reward = 1 if all_pass else 0
    except Exception as exc:
        err = repr(exc)
        reward = 0

    summary = {
        "workspace": str(ws),
        "reward": reward,
        "all_pass": bool(g.get("all_pass")) and reward == 1,
        "audit_pass": (g.get("audit") or {}).get("pass"),
        "cases_total": g.get("cases_total"),
        "cases_passed": g.get("cases_passed"),
        "cases_failed": g.get("cases_failed"),
        "failed_names": g.get("failed_names"),
        "error": g.get("error") or err,
        "replay": g.get("replay"),
        "wall_seconds": round(time.monotonic() - t0, 3),
    }
    (out_dir / "score.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    (out_dir / "reward.txt").write_text(("1\n" if reward == 1 else "0\n"), encoding="utf-8")
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0 if reward == 1 else 1


if __name__ == '__main__':
    sys.exit(main())
