#!/usr/bin/env python3
"""Replay Belfry load against the running legacy stack (PG + Redis + Kafka).

Usage:
  python scripts/load.py --profile read|write|mixed --arm starter|reference|candidate [--reset]
Outputs evidence/load-<profile>-<arm>.json and exits with the runner's exit code.
"""
import argparse
import json
import pathlib
import shutil
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "-f", str(ROOT / "environment" / "docker-compose.yml"), "--project-name", "belfry-legacy"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", choices=["read", "write", "mixed"], default="read")
    ap.add_argument("--arm", choices=["starter", "reference", "candidate"], default="reference")
    ap.add_argument("--patch", default=None, help="candidate patch to apply inside an isolated temp copy")
    ap.add_argument("--duration", default="3")
    ap.add_argument("--concurrency", default="64")
    ap.add_argument("--no-reset", action="store_true")
    args = ap.parse_args()

    # Build the replay binary on Linux inside the golang image (or use prebuilt).
    # Easiest portable path: copy workspace into build/load-ws-<pid> on host, apply patch
    # if needed, and run go run inside a runner container on the compose network.
    import tempfile
    tmp_host = pathlib.Path(tempfile.mkdtemp(prefix="belfry-load-"))
    try:
        ws = tmp_host / "workspace"
        shutil.copytree(ROOT / "environment" / "workspace", ws,
                        ignore=shutil.ignore_patterns(".git", "*.exe"))
        if args.patch:
            subprocess.run(["git", "apply", "--ignore-whitespace", str(pathlib.Path(args.patch).resolve())],
                           cwd=str(ws), check=True)
        elif args.arm == "reference":
            subprocess.run(["git", "apply", "--ignore-whitespace", str((ROOT / "solution" / "reference.patch").resolve())],
                           cwd=str(ws), check=True)
        out_name = f"load-{args.profile}-{args.arm}.json"
        host_out = ROOT / "evidence" / out_name
        host_out.parent.mkdir(parents=True, exist_ok=True)
        host_out.unlink(missing_ok=True)

        dsn = "host=postgres user=belfry dbname=belfry sslmode=disable"
        redis_addr = "redis:6379"
        kafka = "kafka:9092"
        cmd = COMPOSE + [
            "run", "--rm", "--no-deps",
            "-v", f"{ws}:/work/ws",
            "-v", f"{ROOT / 'evidence'}:/out",
            "-w", "/work/ws",
            "-e", "GOPROXY=off", "-e", "GOSUMDB=off", "-e", "GOFLAGS=-mod=vendor", "-e", "GOWORK=off",
            "-e", "GOCACHE=/tmp/gocache", "-e", "GOMAXPROCS=4",
            "postgres",
        ]
        # Override image to golang image via docker run --network belfry-legacy-net_belfry
        # instead of compose run so we use golang:1.24.2-bookworm directly.
        full = [
            "docker", "run", "--rm",
            "--network", "belfry-legacy-net",
            "--cpus", "4", "--memory", "8g",
            "-v", f"{ws}:/work/ws",
            "-v", f"{host_out.parent}:/out",
            "-w", "/work/ws",
            "-e", "GOPROXY=off", "-e", "GOSUMDB=off", "-e", "GOFLAGS=-mod=vendor", "-e", "GOWORK=off",
            "-e", "GOCACHE=/tmp/gocache", "-e", "GOMAXPROCS=4",
            "golang:1.24.2-bookworm",
            "go", "run", "-mod=vendor", "./cmd/belfry",
            "-arm", args.arm, "-backend", "pg",
            "-profile", args.profile,
            "-duration", str(args.duration), "-concurrency", str(args.concurrency),
            "-pg-dsn", dsn, "-redis-addr", redis_addr, "-kafka-brokers", kafka,
            "-out", f"/out/{out_name}",
        ]
        if not args.no_reset:
            full.append("-reset-pg")
        t0 = time.monotonic()
        print(f"[load] profile={args.profile} arm={args.arm} running on legacy stack...", flush=True)
        p = subprocess.run(full, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=900)
        dt = time.monotonic() - t0
        meta_path = host_out.parent / (out_name[:-5] + "-meta.json")
        meta = {"command_profile": args.profile, "arm": args.arm, "exit_code": p.returncode,
                "wall_seconds": round(dt, 3), "image": "golang:1.24.2-bookworm", "cpus": 4, "memory": "8g",
                "network": "belfry-legacy-net", "pg_dsn_host": "postgres", "redis_addr": "redis:6379",
                "kafka_brokers": "kafka:9092", "stderr_tail": p.stderr[-2000:]}
        if host_out.exists():
            try:
                rep = json.loads(host_out.read_text(encoding="utf-8-sig"))
                meta["verdict"] = rep.get("verdict")
                mm = rep.get("metrics", {})
                meta["metrics"] = {k: mm[k] for k in ("achieved_qps", "p50_ms", "p99_ms", "memory_peak_mib", "page_order_ok", "pages_no_dup", "unbounded_reads", "table_reads_per_query", "kafka_produced", "kafka_consumed", "write_posts", "inbox_rows") if k in mm}
                meta["failures"] = rep.get("failures")
                meta["note"] = "Legacy PG stack is a load-replay measurement; exit code reflects replay correctness (100-page order, bounded recall, memory, Kafka completeness), while make grade enforces the offline 10k-QPS/p99/120GB capacity gates."
            except Exception:
                pass
        meta_path.write_text(json.dumps(meta, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(json.dumps(meta, indent=2, ensure_ascii=False), flush=True)
        sys.exit(p.returncode)
    finally:
        shutil.rmtree(tmp_host, ignore_errors=True)


if __name__ == "__main__":
    main()
