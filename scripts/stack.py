#!/usr/bin/env python3
"""Manage the Belfry old stack (PostgreSQL 16.3, Redis 7.2.4, Kafka 3.8.0) via Docker Compose."""
import json
import pathlib
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "-f", str(ROOT / "environment" / "docker-compose.yml"), "--project-name", "belfry-legacy"]


def sh(cmd, timeout=300):
    p = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    return p.returncode, p.stdout, p.stderr


def up():
    rc, so, se = sh(COMPOSE + ["up", "-d", "--wait"], timeout=420)
    info = {"command": " ".join(COMPOSE + ["up", "-d", "--wait"]), "exit_code": rc, "stdout": so[-3000:], "stderr": se[-3000:]}
    rc2, ps_out, _ = sh(COMPOSE + ["ps", "--format", "json"])
    info["ps_raw"] = ps_out
    info["services"] = []
    for line in ps_out.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                obj = json.loads(line)
                info["services"].append({"service": obj.get("Service"), "state": obj.get("State"), "health": obj.get("Health"), "image": obj.get("Image")})
            except Exception:
                pass
    out = ROOT / "evidence" / "up.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(info, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps({k: info[k] for k in ("exit_code", "services")}, indent=2, ensure_ascii=False))
    sys.exit(0 if rc == 0 and all(s.get("health") in (None, "healthy") and s.get("state") == "running" for s in info["services"]) and info["services"] else 1)


def down():
    rc, so, se = sh(COMPOSE + ["down", "-v", "--remove-orphans"], timeout=120)
    print(json.dumps({"exit_code": rc, "stdout_tail": so[-1500:], "stderr_tail": se[-1500:]}))
    sys.exit(rc)


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "up"
    if cmd == "up":
        up()
    elif cmd == "down":
        down()
    else:
        sys.exit("usage: stack.py up|down")
