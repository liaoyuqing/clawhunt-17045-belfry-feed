#!/usr/bin/env python3
"""Thin wrapper delegating to tests/grader/grade.py (single source of truth)."""
import importlib.util
import pathlib
import runpy

IMPL = pathlib.Path(__file__).resolve().parent.parent / "tests" / "grader" / "grade.py"
_spec = importlib.util.spec_from_file_location("belfry_tests_grader_grade", str(IMPL))
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
grade = _mod.grade
ARCH_CAPACITY_NAMES = _mod.ARCH_CAPACITY_NAMES

if __name__ == "__main__":
    runpy.run_path(str(IMPL), run_name="__main__")
