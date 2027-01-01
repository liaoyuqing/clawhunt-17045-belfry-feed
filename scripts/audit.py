#!/usr/bin/env python3
"""Thin wrapper delegating to tests/grader/audit.py (single source of truth)."""
import importlib.util
import pathlib
import runpy

IMPL = pathlib.Path(__file__).resolve().parent.parent / "tests" / "grader" / "audit.py"
_spec = importlib.util.spec_from_file_location("belfry_tests_grader_audit", str(IMPL))
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
audit_workspace = _mod.audit_workspace
audit_patch = _mod.audit_patch
sha256_file = _mod.sha256_file

if __name__ == "__main__":
    runpy.run_path(str(IMPL), run_name="__main__")
