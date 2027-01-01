# Belfry Feed — Follow-Feed Fanout & Storage Capacity Engineering

A Harbor task package for **performance and capacity engineering** in the social-content domain.
Belfry is a fictional social network. The shipped starter implements every business rule correctly
(exact ordering, sealed cursors, idempotent fanout, tombstones, data-preserving archiving) but uses a
naive architecture: pure push fanout (even for 10M-follower head authors), full inbox scans on read,
no hot-page cache and unbounded cold-archive loads. Candidates must redesign the read/write paths to
meet strict capacity and architecture gates without breaking any business invariant.

## Package layout

| Path | Purpose |
|---|---|
| `instruction.md` | Agent-facing task statement (no reference solution leakage) |
| `task.toml`, `environment/Dockerfile` | Standard Harbor task definition (`schema_version = "1.4"`, `network_mode = "no-network"`, 4 CPU / 8 GiB). Built ONLY from `environment/` and contains ONLY the starter workspace (no hidden tests, no `solution/`) |
| `environment/workspace/` | Starter Go module `belfry` (`feed/`, `fanout/`, `cursor/`, `model/`, `store/`, `seed/`, `ledger/`, `cmd/belfry/`), offline `vendor/` |
| `environment/docker-compose.yml` | Legacy middleware stack: PostgreSQL 16.3, Redis 7.2.4, Kafka 3.8.0 (KRaft) |
| `environment/gates/` | Milestone checkpoint tests and the WAL crash-replay worker |
| `solution/reference.patch`, `solution/solve.sh` | Reference solution; Harbor mounts `solution/` at `/solution` for the oracle run and executes `solve.sh` |
| `tests/test.sh`, `tests/grade_from_tests.py` | Harbor verifier entrypoint. Harbor mounts `tests/` at `/tests`, runs `bash /tests/test.sh`, and reads `/logs/verifier/reward.txt` (`1` or `0`) |
| `tests/grader/` | Self-contained grading bundle: `grade.py`, `audit.py`, `hidden_test.go` (12 withheld cases), `frozen-hashes.json`, `grader-hashes.json`. `scripts/grade.py` and `scripts/audit.py` are thin wrappers calling the same code |
| `rubric/rubric.yaml` | Scoring rubric across correctness, capacity, code quality and compliance |
| `blocking.yaml` | Mechanically checkable blocking rules (B1-B10) |
| `milestones.yaml`, `docs/fanout.mmd` | Milestone breakdown (M0-M5), DAG and checkpoint gates |
| `licenses/` | MIT license text, CC BY 4.0 legal code, PROVENANCE and THIRD-PARTY-NOTICES inventory |
| `mutants/` | Mutation-testing artifacts: F1-F5 patches, per-mutant grade JSON, `results.json` |
| `evidence/` | Grader baselines, audit, offline container check, load replays, model trial, clock and milestone logs |

## Dependencies and runtime

- **Language and toolchain**: Go 1.24.2, module mode `vendor/` (`GOPROXY=off`, `GOFLAGS=-mod=vendor`, `GOSUMDB=off`). All third-party Go modules (`github.com/lib/pq`, `github.com/redis/go-redis/v9`, `github.com/segmentio/kafka-go` and transitive modules) are committed under `environment/workspace/vendor/` and pinned in `go.sum` / `go.mod`. Grading never downloads modules.
- **Base images** (exact tags): `golang:1.24.2-bookworm`, `postgres:16.3-bookworm`, `redis:7.2.4-bookworm`, `apache/kafka:3.8.0`.
- **Scripts**: Python 3.9+ (stdlib only for `grade.py`, `mutants.py`, `audit.py`; `psutil` for peak-memory sampling in `scripts/gate.py`; `docker` CLI for `make up`, `make load` and `make offline-check`), `make`, `git` (for `git apply`).
- **Resource and network envelope**: offline grading runs at `GOMAXPROCS=4` with a 4 CPU / 8 GiB envelope. `environment/Dockerfile` bakes only `environment/workspace` into `golang:1.24.2-bookworm` (`network_mode = "no-network"` in `task.toml`). Line endings are pinned to LF via `.gitattributes` (`* text=auto eol=lf`) and all frozen/grader hashes normalize CRLF to LF before SHA-256.

## CPU/memory budget accounting

The overall task envelope is **4 CPU / 8 GiB RAM**, matching `task.toml` (`cpus = 4`, `memory_mb = 8192`).
`environment/docker-compose.yml` caps the optional PostgreSQL container at `cpus: "2.0", memory: 2g` and
Kafka at `memory: 1g` so that PostgreSQL, Redis, Kafka and a `docker run --cpus 4 --memory 8g` replay runner
coexist on one host without host CPU starvation. The offline `make grade` path runs in its own container
with `--cpus 4 --memory 8g` (verified in `evidence/offline-check.json`), so compose service limits do not
apply to offline grading.

## Fixed seed: full scale vs grading slice

All accounts, posts, bodies and follow edges are synthesized by the deterministic seed `fixed-seed-belfry-10`
(base epoch `1700000000000`), with **zero real user data, personal information or credentials**.

| Dimension | Production full-scale budget basis (`model.Full*`) | Shipped grading slice (`seed.Build`) |
|---|---|---|
| Users | 500,000 (`FullUsers`) | 20,000 |
| Head authors (>= 10,000 followers) | 30 head accounts, 10,000,000 followers each (`FullHeadAuthors`, `FullHeadFollower`) | 3 head authors with 10,000 followers each (ID 1..3) |
| Posts | 2,000,000 (`FullPosts`) | 2,000 |
| Follow edges | 40,000,000 (`FullFollowEdges`) | 200,000 |
| Target user timeline | — | 2,000 items = 100 pages x 20 items (SHA-256 pinned) |

The grading slice is deliberately small so 17 Go tests plus a 3-second replay fit in 4 CPU / 8 GiB offline.
`ledger/ledger.go` extrapolates the slice's per-follower inbox amplification to the full-scale 500,000-user
timeline budget (`RowBytes = 64` bytes per row, budget `TimelineBudgetGB = 120`). The full 40M-edge graph is
**not** materialized in RAM during offline grading; pure-push fanout is what blows the projected 120 GB budget
(pure push projects ~119,000 GB because 10M-follower head accounts flood follower inboxes).

## Two grading paths (offline gate vs legacy PG stack)

- **`make grade`** (the pass/fail gate): runs offline with `-mod=vendor` on the deterministic in-memory store (`store/mem.go`) and enforces the full capacity contract (>= 10,000 QPS, p99 <= 200 ms, <= 120 GB projected storage, <= 8 GiB peak RSS, bounded recalls). This is what Harbor's verifier runs.
- **`make up` + `make load PROFILE=...`** (middleware integration and load measurement on PostgreSQL 16.3 + Redis 7.2.4 + Kafka 3.8.0): exercises `store/pg.go` (8-way hash-partitioned `inbox` by `user_id`, composite PK `(user_id, time_bucket, post_id)`), Redis caching and Kafka fanout consumption with `-pg-dsn`, `-redis-addr`, `-kafka-brokers`. On this shared middleware stack, reference replays verify **exact 100-page order (SHA-256 match)**, bounded recall and Kafka completeness; absolute QPS through cross-container SQL round-trips is far below 10,000, so `make load` is a measurement harness, not the 10k-QPS gate. Measured results are in `evidence/load-*.json`.

## Commands and expected outputs

Run from the package root (this directory):

### 1. Grade the reference solution (passes)
```bash
make grade ARM=reference
# -> writes evidence/grade.json
# expected exit code: 0; all_pass=true, cases_passed=17, cases_total=17, replay.verdict="PASS"
# measured on our build (GOMAXPROCS=4): ~17,300 QPS, p99 ~16 ms, peak memory ~294 MiB, projected storage ~8.6 GB
```

### 2. Grade the starter / empty submission (fails by design)
```bash
make grade ARM=starter
# -> writes evidence/grade.json
# expected exit code (two measured regimes, both fail-closed non-zero / reward=0):
#   (a) host RAM uncapped: process finishes and exits 1, cases_passed=11 of 17 (all 11 functional_correctness pass;
#       6 architecture/capacity gates fail), replay.verdict="FAIL" (page_order_ok=true, QPS ~10-14, p99 ~4.6-6.7 s,
#       peak memory >8 GiB, projected storage ~119 TB).
#   (b) strict 8 GiB cgroup container (`docker run --memory 8g`): starter exceeds the 8 GiB RAM limit and is
#       hits memory exhaustion. Inside Harbor's tests/test.sh, tests/grader/grade.py caps each child process's
#       address space (RLIMIT_AS, default 5500 MiB via BELFRY_CHILD_AS_LIMIT_MIB) below the 8 GiB cgroup limit,
#       so child processes fail fast (MemoryError / runtime OOM exit) instead of cgroup-killing the grader
#       container: the grader writes a non-green JSON (cases_total < 17, replay verdict != PASS) and reward.txt=0.
#       Direct unprotected `grade.py` runs without that cap may exit 135/139 (cgroup OOM kill). In ALL cases
#       tests/test.sh pre-writes reward.txt=0 and only overwrites it with 1 when all 17 pass, audit passes and
#       replay PASS — so OOM, crash or timeout always fails closed with reward=0.
```

### 3. Grade a candidate patch
```bash
make grade ARM=candidate PATCH=path/to/candidate.patch
# Or, after editing environment/workspace directly (only feed/, fanout/, cursor/ and new root *_test.go files):
python scripts/grade.py --arm candidate --out evidence/grade.json
# expected exit code: 0 iff anti-cheat audit passes, 17/17 cases pass and replay verdict == PASS.
```

### 4. Visible smoke tests only
```bash
cd environment/workspace
go test -mod=vendor -count=1 ./tests/...
# expected: ok   belfry/tests   (exit 0; 5 TestSmoke* cases pass on the unmodified starter)
```

### 5. The 17 graded test cases

| Group | Test | What it checks |
|---|---|---|
| Smoke (visible) | `TestSmokeCursorRoundTrip` | Sealed cursor encode/decode round-trip and tamper rejection |
| Smoke (visible) | `TestSmokeFollowAndNormalPush` | Follow graph and normal-author push fanout |
| Smoke (visible) | `TestSmokeUnfollowerSeesNothing` | Users who do not follow see none of the author's posts |
| Smoke (visible) | `TestSmokeSweepArchive` | 90-day archive sweep moves rows and preserves recall |
| Smoke (visible) | `TestSmokeSeedDeterministicCounts` | Seed determinism: 20,000 users / 200,000 edges / 2,000 posts |
| Functional (hidden) | `TestHiddenTimelineExactOrderAndCursor100Pages` | Exact `(bucket DESC, post_id DESC)` order over 100 pages, 2,000 unique items, SHA-256 match |
| Functional (hidden) | `TestHiddenNormalPushBatchLimitAndIdempotent` | Normal-author push batch <= 500 rows, re-delivery adds 0 rows |
| Functional (hidden) | `TestHiddenCompositeKeyUserAndBucketIsolation` | `(user_id, time_bucket)` isolation |
| Functional (hidden) | `TestHiddenOutboxMergeOrderAndCursorNoRepeat` | Head outbox + inbox merge order and no cross-page repeats |
| Functional (hidden) | `TestHiddenCursorTripleSealedAndWholePageConsistent` | `(bucket, post_id, rank)` triple matches last page item and seal |
| Functional (hidden) | `TestHiddenTombstoneFiltersInboxAndOutboxAndCachedPages` | Retracted posts filtered from inbox, outbox and first-page cache |
| Capacity/arch (hidden) | `TestHiddenHeadWriteOnlyAuthorOutbox` | Head posts write 0 inbox rows, exactly 1 outbox row |
| Capacity/arch (hidden) | `TestHiddenHotCacheFirstPageOnlyTTLAndUserCursorKey` | Hot cache serves first page only, respects TTL/epoch and `(user_id, cursor)` key |
| Capacity/arch (hidden) | `TestHiddenArchiveColdTierBoundedRecallAndCorrectness` | Cold archive recall is bounded (`ArchiveRowsLoaded` / `UnboundedReads` within budget) |
| Capacity/arch (hidden) | `TestHiddenCapacityQPSP99BoundedReads` | >= 10,000 QPS and p99 <= 200 ms |
| Capacity/arch (hidden) | `TestHiddenReadBudgetAndReadLimitNeverZero` | Every recall uses positive limits and stays <= 200 reads/page |
| Capacity/arch (hidden) | `TestHiddenFanoutInboxAmplificationAndOutboxOnly` | Head outbox-only writes and inbox amplification <= 8x following count |

### 6. Mutation testing (F1-F5)
```bash
make mutants
# -> writes mutants/F1..F5.patch, mutants/F1..F5-grade.json, mutants/results.json
# expected exit code: 0; reference_green=true, killed=5, survived=0, all_killed=true
# Each mutant patch = solution/reference.patch + one single-fault diff, so every failure is caused by the mutant itself.
```

| Mutant | Injected fault (on reference) | Expected failing assertions |
|---|---|---|
| F1 | Head authors also push to every follower inbox | `head post wrote ... inbox rows; must write 0 to follower inbox`, `head author pushed ... rows into follower inboxes` |
| F2 | Heap comparator `Less` returns `false` | non-descending global order / duplicate post across pages |
| F3 | `Retract` does not invalidate cached pages | retracted post leaked from cached first-page shadow |
| F4 | Cache key drops `cursor` and is used on all pages | cross-cursor / cross-user cache pollution |
| F5 | Archive recall calls `ArchiveAll` (in `readOnce`) | `bounded recall gate failed: ... unbounded=... archive_loaded=...`, `recall issued N unbounded reads` |

### 7. Anti-cheat audit
```bash
make audit
# -> runs scripts/audit.py --out evidence/audit.json --with-self-test
# expected exit code: 0; pass=true, score=100, self_test.all_detected=true (8 cheat classes caught)
```

### 8. Milestone DAG and checkpoints
```bash
make milestones
# -> runs scripts/milestones.py; rewrites milestones.yaml, docs/fanout.mmd, evidence/clock.jsonl, evidence/milestones-summary.json
# expected exit code: 0; all_pass=true; M2 and M3 run in parallel
```

| Milestone | Depends on | Checkpoint (`scripts/gate.py`) | Artifact |
|---|---|---|---|
| M0 Freeze semantics, order, cursor, capacity contract | — | `gate-M0`: contract constants, `(bucket, post_id)` ordering, sealed cursor | `evidence/milestones/M0.json` |
| M1 Follow edges and bucketed inbox table | M0 | `gate-M1`: partition writes idempotent, batch <= 500 | `evidence/milestones/M1.json` |
| M2 Hybrid fanout and outbox merge reader | M1 | `gate-M2`: head-author writes never land in follower inbox | `evidence/milestones/M2.json` |
| M3 Dedup, tombstone and cursor snapshot | M1 | `gate-M3`: 100 pages without duplicates/missing, tombstones filtered, deterministic | `evidence/milestones/M3.json` |
| M4 Hot cache, 90-day archive and ledger | M2, M3 | `gate-M4`: full grade green, QPS >= 10k, p99 <= 200 ms, storage <= 120 GB | `evidence/milestones/M4.json` |
| M5 Mutants, load, trial, audit and crash recovery | M4 | `gate-M5`: hard-kill worker mid-stream, WAL replay digest matches clean committed prefix and converges | `evidence/milestones/M5.json` |

### 9. Legacy middleware stack and load replay
```bash
make up                                  # docker compose up -d --wait (PG 16.3, Redis 7.2.4, Kafka 3.8.0)
make load PROFILE=read ARM=reference
make load PROFILE=write ARM=reference
make load PROFILE=mixed ARM=reference
make load PROFILE=read ARM=starter
make down                                # docker compose down -v
```
Each `make load` writes `evidence/load-<profile>-<arm>.json` and `evidence/load-<profile>-<arm>-meta.json`.
Exit code is 0 for reference replays (replay correctness: 100-page SHA-256, bounded recall, Kafka completeness) and 1 for starter.

### 10. Offline container verification
```bash
make offline-check
# -> runs 4 checks in golang:1.24.2-bookworm with --network none --cpus 4 (evidence/offline-check.json)
```

### 11. Harbor three-phase simulation (agent image never contains tests or solution)

Build ONLY `environment/` as the agent task image (context is `environment/`, so `tests/` and `solution/` cannot be copied):
```bash
docker build --network none -t belfry-env:17045 environment

# Prove the agent image has NO hidden tests, reference patch or solution directory:
docker run --rm --network none belfry-env:17045 bash -c "find / -name hidden_test.go -o -name reference.patch 2>/dev/null; test ! -d /solution && test ! -d /tests && echo CLEAN_WORKSPACE"
# expected: CLEAN_WORKSPACE and zero matches for hidden_test.go / reference.patch.

# Arm A - empty submission (agent leaves starter untouched):
docker run --rm --network none --cpus 4 --memory 8g -e WORKSPACE=/workspace -v "$PWD/tests:/tests:ro" belfry-env:17045 bash /tests/test.sh
# expected: exit non-zero and verifier reward=0 (starter OOMs in 8 GiB cgroup or fails 6 capacity gates).

# Arm B - reference solution (Harbor mounts solution/ at /solution, runs solve.sh, then runs verifier):
docker run --rm --network none --cpus 4 --memory 8g -e WORKSPACE=/workspace -v "$PWD/solution:/solution:ro" -v "$PWD/tests:/tests:ro" belfry-env:17045 bash -c 'bash /solution/solve.sh && bash /tests/test.sh'
# expected: solve.sh exit 0, test.sh exit 0, reward=1, 17/17 cases and replay verdict PASS.
```
(`tests/test.sh` writes `reward.txt` into `/logs/verifier/` by default; set `VERIFIER_OUT_DIR` or mount a host directory at `/logs/verifier` to read the file from outside.)

## Milestone and timing records

- `milestones.yaml`: each item has `id`, `title`, `needs`, `gate_cmd`, `artifact`, `checkpoint`, `exit_code`, `elapsed_ms` and `memory_peak_mib`.
- `docs/fanout.mmd`: Mermaid dependency graph `M0 -> M1 -> {M2, M3} -> M4 -> M5` (M2 and M3 run in parallel).
- `evidence/clock.jsonl`: one JSON line per milestone with `started_at`, `ended_at`, `elapsed_ms`, `wait_retry_s`, `predecessor_wait_s`, `exit_code`, `memory_peak_mib` and `tokens` (`null` with `tokens_note` explaining that shell gates do not call an LLM).

## Model trial (AC5)

Before packaging, a strong model (`kimi-k3.2-flash`) solved the task from the starter inside a disconnected container (`golang:1.24.2-bookworm`, `--network none`, `--cpus 4`, `--memory 8g`).
Raw records are in `evidence/model-trial/` (`PROMPT.md`, `tool-calls.jsonl`, `candidate.patch`, `grade.json`, `summary.json`, `replay-self-report.json`). The trial candidate passes 17/17 tests and the capacity replay; the token count was not exposed by the runtime interface and is recorded as `null` with an explicit note (not estimated or fabricated).

## Licensing and provenance

- Code and tests: **MIT** (`LICENSE`, `licenses/LICENSE-MIT.txt`).
- Text, task statements and synthetic datasets: **CC BY 4.0** (`licenses/LICENSE-CC-BY-4.0.txt`).
- Provenance and AI training/evaluation grant: `licenses/PROVENANCE.md`.
- Third-party Go modules and container images with exact versions and licenses: `licenses/THIRD-PARTY-NOTICES.md`, `environment/workspace/go.sum`.
