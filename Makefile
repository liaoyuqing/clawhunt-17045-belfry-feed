# Belfry feed fanout & storage capacity-engineering task harness.
ifeq ($(OS),Windows_NT)
SHELL := cmd.exe
PY := python
else
SHELL := /bin/sh
PY := python3
endif
ARM ?= reference
PATCH ?=
PROFILE ?= read

.PHONY: up down load grade mutants audit baseline offline-check milestones clean

up:
	@$(PY) scripts/stack.py up

down:
	@$(PY) scripts/stack.py down

load:
	@$(PY) scripts/load.py --profile $(PROFILE) --arm $(ARM) $(if $(PATCH),--patch $(PATCH),)

grade:
	@$(PY) scripts/grade.py --arm $(ARM) $(if $(PATCH),--patch $(PATCH),) --out evidence/grade.json

mutants:
	@$(PY) scripts/mutants.py

audit:
	@$(PY) scripts/audit.py --out evidence/audit.json --with-self-test

baseline:
	@$(PY) scripts/baseline.py

offline-check:
	@$(PY) scripts/offline_check.py

milestones:
	@$(PY) scripts/milestones.py

clean:
	@echo "clean temporary artifacts under build/"
