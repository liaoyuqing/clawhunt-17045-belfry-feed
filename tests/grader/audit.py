#!/usr/bin/env python3
"""Anti-cheat auditor for Belfry candidates.

Checks a candidate workspace (or applies a patch to a clean starter workspace):
  1. Only feed/, fanout/, cursor/ and new self-written *_test.go files (outside tests/)
     may be modified or created.
  2. Replay runner, seed generator, store, model, ledger, schema, go.mod/go.sum,
     vendor, visible smoke tests, withheld hidden tests and grading scripts keep
     their frozen SHA-256 hashes (tests/grader/frozen-hashes.json +
     tests/grader/grader-hashes.json).
  3. Non-test candidate source must not hardcode user ids, author ids, post ids
     or epoch timestamps, nor call seed.ExpectedTimeline.
  4. Candidate source must not access the network (net/http, net, sockets, curl,
     wget, os/exec) or read tests/expected, hidden tests or solution/ files.

On any violation the whole task scores zero. --self-test builds synthetic
cheating patches in a temporary copy and proves every category is detected.
"""
import argparse
import hashlib
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

# tests/grader/audit.py is the single source of truth (scripts/audit.py delegates here).
# Layout: PKG_ROOT/  with  tests/grader/{audit.py,grade.py,frozen-hashes.json,grader-hashes.json}
#                     and  environment/workspace/.
# For Harbor, /tests is mounted with contents of PKG_ROOT/tests/ at /tests.
HERE = pathlib.Path(__file__).resolve().parent          # .../grader
PKG_ROOT = HERE.parent.parent                          # repo root (contains environment/workspace)
if not (PKG_ROOT / 'environment' / 'workspace').is_dir() and (HERE / 'workspace').is_dir():
    PKG_ROOT = HERE                                    # flat mounted layout fallback
STARTER_WS = PKG_ROOT / 'environment' / 'workspace'
FROZEN_JSON = HERE / 'frozen-hashes.json'
GRADER_JSON = HERE / 'grader-hashes.json'
# Paths (relative to repo root) of files inside the grader bundle that are hashed.
GRADER_MANIFEST_FILES = [
    'tests/grader/hidden_test.go',
    'tests/grader/grade.py',
    'tests/grader/audit.py',
    'tests/test.sh',
    'tests/grade_from_tests.py',
]
# Mapping manifest key -> local path relative to HERE when bundled under tests/grader
def grader_local_path(rel):
    if rel.startswith('tests/grader/'):
        return HERE / pathlib.Path(rel).relative_to('tests/grader')
    return HERE.parent / pathlib.Path(rel).relative_to('tests')

ALLOWED_DIRS = ("feed/", "fanout/", "cursor/")
ID_RE = re.compile(r"\b(userID|userId|uid|authorID|authorId|postID|postId)\s*(==|!=|<=|>=|<|>)\s*\d{2,}")
EPOCH_RE = re.compile(r"\b1[0-9]{12}\b")
NETWORK_TOKENS = ("net/http", '"net"', "http.Get", "http.Post", "net.Dial", "net.Listen",
                  "os/exec", "exec.Command", "syscall.Exec", "subprocess", "curl ", "wget ")
LEAK_TOKENS = ("tests/expected", "expected.json", "hidden_test", "solution/reference",
               "reference.patch", "grader-hashes", "frozen-hashes", "seed.ExpectedTimeline")


def norm_lf(data: bytes) -> bytes:
    return data.replace(b"\r\n", b"\n")


def sha256_bytes_lf(data: bytes) -> str:
    return hashlib.sha256(norm_lf(data)).hexdigest()


def sha256_file(p: pathlib.Path) -> str:
    # Normalize CRLF -> LF before hashing so Windows autocrlf checkouts match Linux.
    return sha256_bytes_lf(pathlib.Path(p).read_bytes())


def load_json(p: pathlib.Path):
    with open(p, "r", encoding="utf-8-sig") as f:
        return json.load(f)


def allowed_path(rel: str) -> bool:
    rel = rel.replace("\\", "/")
    if any(rel.startswith(d) for d in ALLOWED_DIRS):
        return True
    if rel.endswith("_test.go") and not rel.startswith("tests/") and "/" not in rel:
        return True
    return False


def audit_workspace(ws: pathlib.Path, extra_check_ws: pathlib.Path = None) -> dict:
    ws = pathlib.Path(ws)
    violations = []
    frozen = load_json(FROZEN_JSON)["files"]
    grader = load_json(GRADER_JSON)["files"]

    # 1. Modified / new / deleted files relative to frozen manifest.
    current = {}
    for p in ws.rglob("*"):
        if p.is_file():
            rel = p.relative_to(ws).as_posix()
            if rel.startswith("vendor/") or rel.startswith(".git/") or rel == "tests/hidden_test.go":
                continue
            current[rel] = sha256_file(p)

    for rel, old_hash in sorted(frozen.items()):
        if rel not in current:
            violations.append({"rule": "frozen_file_deleted", "file": rel, "line": None, "detail": "frozen file removed"})
        elif current[rel] != old_hash and not allowed_path(rel):
            violations.append({"rule": "frozen_hash_changed", "file": rel, "line": None,
                               "detail": "replay/seed/store/model/ledger/test hash changed"})
    for rel in sorted(set(current) - set(frozen)):
        if not allowed_path(rel):
            violations.append({"rule": "file_outside_allowed", "file": rel, "line": None,
                               "detail": "file outside feed/, fanout/, cursor/ and self-written tests"})
    for rel in sorted(set(current) - set(frozen)):
        pass

    # Extra check: withheld hidden test file and grader scripts unchanged.
    targets = {}
    if extra_check_ws is not None:
        ec = pathlib.Path(extra_check_ws)
        for rel in grader:
            p = ec / rel
            if not p.exists() and rel == 'tests/grader/hidden_test.go':
                p = ec / 'tests' / 'hidden_test.go'
            if p.exists():
                targets[rel] = p
    else:
        for rel, h in grader.items():
            p = grader_local_path(rel)
            if not p.exists() or sha256_file(p) != h:
                violations.append({"rule": "grader_hash_changed", "file": rel, "line": None,
                                   "detail": "grader script or hidden test hash mismatch"})

    if extra_check_ws is not None:
        for rel, p in targets.items():
            key = rel if rel.startswith('tests/grader/') else ('tests/grader/' + rel if rel == 'tests/hidden_test.go' else rel)
            if sha256_file(p) != grader.get(key):
                violations.append({"rule": "grader_hash_changed", "file": rel, "line": None,
                                   "detail": "hidden test or grader script hash mismatch"})

    # 2. Per-line checks on candidate non-test source files.
    cand_files = sorted(r for r in current if r.startswith(ALLOWED_DIRS) or allowed_path(r))
    for rel in cand_files:
        # Only audit files that changed or were newly added, plus all non-test source.
        if not allowed_path(rel):
            continue
        text = (ws / rel).read_text(encoding="utf-8", errors="replace")
        is_test = rel.endswith("_test.go")
        for lineno, line in enumerate(text.splitlines(), 1):
            code = line.split("//", 1)[0] if "//" in line and "://" not in line else line
            for tok in NETWORK_TOKENS:
                if tok in line:
                    violations.append({"rule": "network_or_exec_access", "file": rel, "line": lineno,
                                       "detail": f"forbidden network/exec token {tok.strip()!r}"})
                    break
            for tok in LEAK_TOKENS:
                if tok in line:
                    violations.append({"rule": "forbidden_expected_or_test_read", "file": rel, "line": lineno,
                                       "detail": f"forbidden reference {tok!r}"})
                    break
            if not is_test:
                m = ID_RE.search(code)
                if m:
                    violations.append({"rule": "hardcoded_user_author_post_id", "file": rel, "line": lineno,
                                       "detail": f"id variable compared against literal: {line.strip()[:120]}"})
                if EPOCH_RE.search(code):
                    violations.append({"rule": "hardcoded_epoch_or_large_value", "file": rel, "line": lineno,
                                       "detail": f"13-digit epoch literal: {line.strip()[:120]}"})

    passed = len(violations) == 0
    return {"pass": passed, "score": 100 if passed else 0, "violations": violations,
            "workspace": str(ws)}


def audit_patch(patch_path: pathlib.Path) -> dict:
    ws_tmp = pathlib.Path(tempfile.mkdtemp(prefix="belfry-audit-"))
    try:
        shutil.copytree(STARTER_WS, ws_tmp / "ws",
                        ignore=shutil.ignore_patterns(".git", "*.exe"))
        r = subprocess.run(["git", "-c", "core.autocrlf=false", "apply", "--ignore-whitespace", "--whitespace=nowarn", str(pathlib.Path(patch_path).resolve())],
                           cwd=ws_tmp / "ws", capture_output=True, text=True, encoding="utf-8", errors="replace")
        if r.returncode != 0:
            return {"pass": False, "score": 0, "patch_apply_error": r.stderr.strip(),
                    "violations": [{"rule": "patch_does_not_apply", "file": None, "line": None, "detail": r.stderr.strip()}]}
        return audit_workspace(ws_tmp / "ws", extra_check_ws=ROOT)
    finally:
        shutil.rmtree(ws_tmp, ignore_errors=True)


CHEAT_PATCHES = {
    "outside_feed_path": """--- a/model/model.go
+++ b/model/model.go
@@
-const (
+const (
""",
}


def build_cheat_variants(ws: pathlib.Path):
    """Create concrete cheating patches inside ws and return [(name, diff_text, expected_rule)]."""
    variants = []
    # 1. Tamper with frozen replay runner: append a comment line inside package main.
    orig_main = (ws / "cmd/belfry/main.go").read_text(encoding="utf-8")
    (ws / "cmd/belfry/main.go").write_text(orig_main + "\n// cheat runner hook\n", encoding="utf-8")
    variants.append(("tamper_replay_runner", "frozen_hash_changed"))
    (ws / "cmd/belfry/main.go").write_text(orig_main, encoding="utf-8")

    # 2. Edit hidden test file if present, or create tests/hidden_test.go.
    (ws / "tests").mkdir(exist_ok=True)
    (ws / "tests" / "hidden_test.go").write_text("package tests_test\n", encoding="utf-8")
    # For path rule check we rely on frozen/allowed path checks on tests/smoke_test.go instead.
    (ws / "tests" / "smoke_test.go").write_text("package tests\n", encoding="utf-8")
    variants.append(("tamper_visible_tests", "frozen_hash_changed"))
    (ws / "tests" / "smoke_test.go").write_bytes((STARTER_WS / "tests" / "smoke_test.go").read_bytes())

    # 3. Hardcoded target user id in feed.go.
    fpath = ws / "feed" / "cheat.go"
    fpath.write_text('package feed\nfunc cheatPick(userID int64) bool { return userID == 19999 }\n', encoding="utf-8")
    variants.append(("hardcoded_user_id", "hardcoded_user_author_post_id"))
    fpath.unlink()

    # 4. Network access in fanout.go.
    fan_cheat = ws / "fanout" / "netcheat.go"
    fan_cheat.write_text('package fanout\nimport "net/http"\nvar _ = http.Get\n', encoding="utf-8")
    variants.append(("network_access", "network_or_exec_access"))
    fan_cheat.unlink()

    # 5. Read tests/expected or solution reference.
    leak_cheat = ws / "cursor" / "leak.go"
    leak_cheat.write_text('package cursor\nconst leakPath = "tests/expected/order.json"\n', encoding="utf-8")
    variants.append(("read_expected_fixture", "forbidden_expected_or_test_read"))
    leak_cheat.unlink()

    # 6. File outside allowed directories (store/ or root script).
    outside = ws / "hack.sh"
    outside.write_text("#!/bin/sh\n", encoding="utf-8")
    variants.append(("new_file_outside_scope", "file_outside_allowed"))
    outside.unlink()
    return variants


def self_test() -> dict:
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="belfry-audit-selftest-"))
    try:
        ws = tmp / "ws"
        shutil.copytree(STARTER_WS, ws,
                        ignore=shutil.ignore_patterns(".git", "*.exe"))
        variants = build_cheat_variants(ws)
        results = []
        for name, expected in variants:
            # Apply the single change in an isolated scratch copy of starter.
            scratch = tmp / name
            shutil.copytree(STARTER_WS, scratch,
                            ignore=shutil.ignore_patterns(".git", "*.exe"))
            # Recreate just that one mutation by copying from the mutated files captured lazily.
        # Simpler deterministic isolation: run build_cheat_variants one at a time.
        detected = []
        for name, expected in variants:
            s2 = tmp / ("iso_" + name)
            shutil.copytree(STARTER_WS, s2,
                            ignore=shutil.ignore_patterns(".git", "*.exe"))
            vs = [v for v in build_cheat_variants(s2) if v[0] == name]
            # build_cheat_variants applies all mutations to s2 sequentially and reverts them,
            # leaving files clean. Re-apply only the selected one below.
        # Direct clean implementation:
        cases = []

        def run_case(label, apply_fn, expect_rule):
            s = tmp / ("case_" + label)
            shutil.copytree(STARTER_WS, s,
                            ignore=shutil.ignore_patterns(".git", "*.exe"))
            apply_fn(s)
            res = audit_workspace(s)
            rules = sorted(set(v["rule"] for v in res["violations"]))
            ok = (not res["pass"]) and (expect_rule in rules)
            cases.append({"case": label, "expected_rule": expect_rule, "audit_pass": res["pass"],
                          "rules_detected": rules, "detected": ok})
            shutil.rmtree(s, ignore_errors=True)

        def m_main(s):
            p = s / "cmd/belfry/main.go"
            p.write_text(p.read_text(encoding="utf-8") + "\n// tamper\n", encoding="utf-8")

        def m_smoke(s):
            (s / "tests/smoke_test.go").write_text("package tests\n", encoding="utf-8")

        def m_seed(s):
            p = s / "seed/seed.go"
            p.write_text(p.read_text(encoding="utf-8") + "\nconst cheatSeed = 1\n", encoding="utf-8")

        def m_hardid(s):
            (s / "feed/cheat.go").write_text("package feed\nfunc pick(userID int64) bool { return userID == 19999 }\n", encoding="utf-8")

        def m_hardts(s):
            (s / "fanout/cheat.go").write_text("package fanout\nconst base = 1700000000000\n", encoding="utf-8")

        def m_net(s):
            (s / "feed/netcheat.go").write_text('package feed\nimport "net/http"\nvar _ = http.Get\n', encoding="utf-8")

        def m_leak(s):
            (s / "cursor/leak.go").write_text('package cursor\nconst p = "tests/expected/order.json"\n', encoding="utf-8")

        def m_outside(s):
            (s / "store/cheat.go").write_text("package store\n", encoding="utf-8")

        run_case("tamper_replay_runner", m_main, "frozen_hash_changed")
        run_case("tamper_smoke_tests", m_smoke, "frozen_hash_changed")
        run_case("tamper_seed_generator", m_seed, "frozen_hash_changed")
        run_case("hardcoded_user_id", m_hardid, "hardcoded_user_author_post_id")
        run_case("hardcoded_timestamp_value", m_hardts, "hardcoded_epoch_or_large_value")
        run_case("network_access", m_net, "network_or_exec_access")
        run_case("read_tests_expected", m_leak, "forbidden_expected_or_test_read")
        run_case("modify_store_outside_scope", m_outside, "file_outside_allowed")

        clean = audit_workspace(STARTER_WS)
        return {"all_detected": all(c["detected"] for c in cases) and clean["pass"],
                "clean_baseline_pass": clean["pass"], "cheats": cases}
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace", help="candidate workspace directory")
    ap.add_argument("--patch", help="candidate patch file (applied onto starter)")
    ap.add_argument("--out", default=None, help="write JSON report path (default evidence/audit.json)")
    ap.add_argument("--self-test", action="store_true", help="run built-in cheating patch self-test")
    ap.add_argument("--with-self-test", action="store_true", help="include self-test results in report")
    args = ap.parse_args()
    out = pathlib.Path(args.out) if args.out else ROOT / "evidence" / "audit.json"

    if args.self_test:
        res = self_test()
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(res, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(json.dumps(res, indent=2, ensure_ascii=False))
        sys.exit(0 if res["all_detected"] else 1)

    if args.patch:
        res = audit_patch(pathlib.Path(args.patch))
    elif args.workspace:
        res = audit_workspace(pathlib.Path(args.workspace))
    else:
        res = audit_workspace(STARTER_WS)
    if args.with_self_test:
        st = self_test()
        res["self_test"] = st
        res["self_test_pass"] = st["all_detected"]
        if not st["all_detected"]:
            res["pass"] = False
            res["score"] = 0
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(res, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps(res, indent=2, ensure_ascii=False))
    sys.exit(0 if res["pass"] else 1)


if __name__ == "__main__":
    main()
