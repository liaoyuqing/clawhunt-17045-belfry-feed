#!/usr/bin/env python3
"""Offline, disconnected container verification of the Belfry Harbor task.

Runs inside golang:1.24.2-bookworm with --network none, --cpus 4, GOFLAGS=-mod=vendor
and GOPROXY=off (vendored Go modules, zero network access):
  1. visible smoke tests on starter workspace: go test -mod=vendor ./tests/... (exit 0)
  2. grade ARM=reference inside --memory 8g cgroup (exit 0, 17/17 + capacity PASS)
  3. grade ARM=starter inside --memory 8g cgroup (starter exceeds 8 GiB RAM: OOM-killed, non-zero)
  4. grade ARM=starter without the 8g cgroup cap (network still none): completes and exits 1
     with failed capacity cases and replay verdict=FAIL.
"""
import json
import pathlib
import shutil
import subprocess
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
EV = ROOT / "evidence" / "offline"
IMAGE = "golang:1.24.2-bookworm"


def docker_run(out_dir, args, log_name, memory="8g"):
    cmd = [
        "docker", "run", "--rm", "--network", "none", "--cpus", "4",
    ]
    if memory:
        cmd += ["--memory", memory]
    cmd += [
        "-e", "GOPROXY=off", "-e", "GOSUMDB=off", "-e", "GOFLAGS=-mod=vendor",
        "-e", "GOWORK=off", "-e", "GOMAXPROCS=4", "-e", "GOCACHE=/tmp/gocache",
        "-v", f"{ROOT}:/repo:ro", "-v", f"{out_dir}:/out",
        IMAGE,
    ] + args
    t0 = time.monotonic()
    p = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=420)
    dt = round(time.monotonic() - t0, 3)
    log_file = out_dir / log_name
    log_file.write_text("COMMAND: " + " ".join(cmd) + "\nEXIT_CODE: " + str(p.returncode) +
                        "\nWALL_SECONDS: " + str(dt) + "\n\n--- STDOUT ---\n" + p.stdout +
                        "\n--- STDERR ---\n" + p.stderr, encoding="utf-8")
    return p.returncode, dt, log_file, str(log_file.relative_to(ROOT)).replace("\\", "/")


def main():
    out_dir = EV
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)
    runs = []

    rc1, dt1, _, log1 = docker_run(
        out_dir,
        ["bash", "-c", "cp -r /repo/environment/workspace /tmp/ws && cd /tmp/ws && go test -mod=vendor -count=1 -v ./tests/..."],
        "smoke.log")
    runs.append({"check": "visible_smoke_tests_offline", "command": "go test -mod=vendor -count=1 -v ./tests/...",
                 "network": "none", "cpus": 4, "memory": "8g", "exit_code": rc1, "expected_exit_code": 0,
                 "wall_seconds": dt1, "log": log1, "ok": rc1 == 0})

    rc2, dt2, _, log2 = docker_run(
        out_dir,
        ["python3", "/repo/scripts/grade.py", "--arm", "reference", "--out", "/out/grade-reference.json"],
        "grade-reference.log", memory="8g")
    g2 = json.loads((out_dir / "grade-reference.json").read_text(encoding="utf-8")) if (out_dir / "grade-reference.json").exists() else {}
    runs.append({
        "check": "grade_reference_offline_container", "arm": "reference",
        "command": "make grade ARM=reference", "network": "none", "cpus": 4, "memory": "8g", "image": IMAGE,
        "exit_code": rc2, "expected_exit_code": 0, "wall_seconds": dt2,
        "cases_passed": g2.get("cases_passed"), "cases_total": g2.get("cases_total"),
        "replay_verdict": (g2.get("replay") or {}).get("verdict"),
        "achieved_qps": (g2.get("replay") or {}).get("achieved_qps"),
        "p99_ms": (g2.get("replay") or {}).get("p99_ms"),
        "memory_peak_mib": (g2.get("replay") or {}).get("memory_peak_mib"),
        "log": log2, "grade_json": "evidence/offline/grade-reference.json", "ok": rc2 == 0 and bool(g2.get("all_pass")),
    })

    rc3, dt3, _, log3 = docker_run(
        out_dir,
        ["python3", "/repo/scripts/grade.py", "--arm", "starter", "--out", "/out/grade-starter-8g.json"],
        "grade-starter-8g.log", memory="8g")
    starter_oom_ok = rc3 != 0
    runs.append({
        "check": "grade_starter_offline_in_8g_memory_cgroup", "arm": "starter",
        "command": "make grade ARM=starter (8 GiB cgroup)", "network": "none", "cpus": 4, "memory": "8g",
        "exit_code": rc3, "expected": "non-zero (starter exceeds 8 GiB RAM and is OOM-killed before writing grade json)",
        "wall_seconds": dt3, "log": log3, "ok": starter_oom_ok,
        "note": "Non-zero exit (non-green grade JSON with child RLIMIT_AS guard, or 137/139 if unguarded) under 8 GiB cgroup; Harbor tests/test.sh always fails closed to reward=0.",
    })

    rc4, dt4, _, log4 = docker_run(
        out_dir,
        ["python3", "/repo/scripts/grade.py", "--arm", "starter", "--out", "/out/grade-starter.json"],
        "grade-starter.log", memory=None)
    g4 = json.loads((out_dir / "grade-starter.json").read_text(encoding="utf-8")) if (out_dir / "grade-starter.json").exists() else {}
    runs.append({
        "check": "grade_starter_offline_container_uncapped_ram", "arm": "starter",
        "command": "make grade ARM=starter (network none, 4 cpus, RAM uncapped so replay completes)", "network": "none", "cpus": 4, "memory": "uncapped",
        "exit_code": rc4, "expected_exit_code": 1, "wall_seconds": dt4,
        "cases_passed": g4.get("cases_passed"), "cases_total": g4.get("cases_total"),
        "failed_names": g4.get("failed_names"),
        "replay_verdict": (g4.get("replay") or {}).get("verdict"),
        "achieved_qps": (g4.get("replay") or {}).get("achieved_qps"),
        "p99_ms": (g4.get("replay") or {}).get("p99_ms"),
        "memory_peak_mib": (g4.get("replay") or {}).get("memory_peak_mib"),
        "log": log4, "grade_json": "evidence/offline/grade-starter.json",
        "ok": rc4 == 1 and not g4.get("all_pass") and (g4.get("replay") or {}).get("verdict") == "FAIL",
    })

    ok = all(r["ok"] for r in runs)
    summary = {"offline": True, "docker_network_mode": "none", "cpus": 4, "memory_budget_gb": 8,
               "image": IMAGE, "go_version": "1.24.2", "module_mode": "vendor (GOPROXY=off, GOSUMDB=off)",
               "all_ok": ok, "runs": runs}
    (ROOT / "evidence" / "offline-check.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps({"all_ok": ok, "runs": [(r["check"], r["exit_code"], r["ok"]) for r in runs]}, indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
