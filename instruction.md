# Belfry Social Timeline: Follow-Feed Fanout and Storage Capacity Engineering

## Task summary

Belfry is a fictional social-content app. Every user must be able to read a strictly
ordered, cursor-paginated follow timeline of the authors they follow. The service you are
given is functionally correct but architecturally naive: the write path pushes every post
into the inbox of every follower (including head authors with ten million followers), the
read path scans the whole inbox table and loads the whole cold archive for every page, and
there is no hot page cache at all. Your job is to turn this naive-but-correct service into
one that satisfies a hard capacity and architecture contract - bounded reads, bounded
writes, a hot first-page cache, a cold archive tier and a projected storage budget - while
keeping every business invariant exact: timeline order, sealed cursors, idempotent fanout,
tombstone filtering and lossless archiving. You may not weaken, approximate or special-case
the business semantics to make the numbers pass.

**Deliverable**: edit `feed/`, `fanout/` and `cursor/` (plus optional new top-level `*_test.go` files) directly in the Go module
workspace inside the task container (`/workspace`). Harbor grades your modified workspace automatically by
running `tests/test.sh` offline. If you are running the package locally from a full checkout, you can also export
your changes as a git diff and run `make grade ARM=candidate PATCH=path/to/candidate.patch`.

## 1. Workspace layout and edit scope

Inside the Harbor task container the workspace is the Go module `belfry` at `/workspace` (`$WORKSPACE`; in a full local repository checkout it is at `environment/workspace`). Everything you need to build and run it is already there, including the vendored dependency tree. Withheld tests are mounted by the verifier only after you finish; they are not in the task image.

| Path | Role | May you edit it? |
|---|---|---|
| `model/model.go` | frozen contract constants and shared types | no |
| `cursor/cursor.go` | sealed page cursor encode/decode | **yes** |
| `feed/feed.go` | read path, publish, retraction, archive sweep | **yes** |
| `fanout/fanout.go` | write path | **yes** |
| `store/store.go` | storage interface (the contract you program against) | no |
| `store/mem.go` | in-memory backend, used by the grader | no |
| `store/pg.go` | PostgreSQL backend | no |
| `store/schema.sql` | PostgreSQL schema | no |
| `seed/seed.go` | deterministic seed and expected-timeline generator | no |
| `ledger/ledger.go` | capacity ledger and projection | no |
| `cmd/belfry/main.go` | replay harness that produces the gate metrics | no |
| `cmd/belfry/write_pg.go` | PostgreSQL write helpers | no |
| `tests/smoke_test.go` | five visible smoke tests | no |
| `go.mod`, `go.sum`, `vendor/` | pinned dependencies and vendored sources | no |

`feed/`, `fanout/` and `cursor/` are the only source directories you may modify. You may
add your own new `*_test.go` files at the workspace top level (not inside `tests/`). Every
other byte of the workspace is hash-checked by the grader before your patch is even run.

The public API you must keep working (it is used by the visible tests, the withheld tests
and the replay harness): `feed.New(store, nowFunc) *feed.Service`, `(*feed.Service).Publish`,
`(*feed.Service).Timeline(userID, cursorStr) (feed.Page, error)`, `(*feed.Service).Retract`,
`(*feed.Service).SweepArchive(nowMS) (int, error)`, `fanout.Publish`, `fanout.PublishBatch`,
`fanout.IsHead`, `cursor.Encode`, `cursor.Decode`, `cursor.TripleOf`, `cursor.RankOf`, and
every type and constant in `model`.

## 2. Fixed data model and determinism

* Seed name is frozen: `fixed-seed-belfry-10`. Base epoch is `1700000000000`; post `i` is
  created at base epoch plus `i * 7` minutes.
* The shipped grading slice is **20000 users, 200000 follow edges, 2000 posts**.
* Three head authors have **10000 followers each**. Three hundred ordinary authors have
  ids in the range 4..303 and a few hundred followers each.
* One designated target user follows **every** author, so its timeline contains exactly
  **2000 items = 100 pages x 20 items**.
* Page size is 20 (`model.PageSize`). A time bucket is one hour (`model.BucketMS`) and the
  bucket of a post is `created_at / BucketMS`.
* Determinism is part of the contract: the same seed must always produce the same users,
  edges, posts and therefore the same timeline order. The grader pins the SHA-256 digest of
  the expected 2000-item order and compares it with what your read path actually returns.
* There is no real user data anywhere in this task: every account, post body and follow
  edge is synthetic.

## 3. Full-scale budget versus the shipped grading slice

These are two different things and the difference is the single most common source of
confusion in this task. The full-scale constants in `model/model.go` are the basis the
storage budget is extrapolated from; they are **not** the size of the dataset you will see
running locally.

| Dimension | Full-scale budget basis (`model.Full*`) | Shipped grading slice |
|---|---|---|
| Users | 500000 (`FullUsers`) | 20000 |
| Head authors | 30 (`FullHeadAuthors`) | 3 |
| Followers per head author | 10000000 (`FullHeadFollower`) | 10000 |
| Posts | 2000000 (`FullPosts`) | 2000 |
| Follow edges | 40000000 (`FullFollowEdges`) | 200000 |

Concretely:

* The **slice** is deliberately small so that 17 Go tests plus a three-second replay fit
  into 4 CPU and 8 GiB with no network. Nothing materialises the 40-million-edge graph in
  RAM.
* The **projection** reported as `projected_storage_gb` is computed by `ledger/ledger.go`
  from the full-scale constants and the row size `model.RowBytes` (64 bytes per timeline
  row), scaled to the 500000-user budget of `model.TimelineBudgetGB` (120 GB). It does not
  depend on the slice size.
* A pure-push design projects roughly 119000 GB and blows the 120 GB budget by three orders
  of magnitude, because head-account posts fan out to every follower. A compliant design
  projects roughly 8.6 GB.
* The slice is **not** the full seed. Never treat the slice numbers as the production
  numbers, and never treat the projection as a measurement of the slice.

## 4. Ordering and cursor contract

* Timeline order is `time_bucket DESC`, then `post_id DESC` for ties inside one bucket.
  `model.Before` implements exactly this comparison.
* The page cursor is the sealed triple `(time_bucket, post_id, rank)`:
  - `time_bucket` and `post_id` identify the last item of the page that was just served;
  - `rank` is the number of items of that last bucket that the page contains.
* The triple is encoded into an opaque URL-safe token and sealed. A token whose bucket,
  post id, rank or seal has been altered must be rejected with an error, not silently
  accepted and not silently repaired.
* Every page of 20 items must be internally consistent: the cursor a page emits must
  describe that page exactly (same last item, same rank).
* Walking 100 pages with the emitted cursors must yield exactly 2000 items, with no
  duplicate and nothing missing, and the order must match the expected order digest.
* When a page is the last one, `HasMore` is false and no continuation cursor is emitted.
* Cursors are opaque to clients: they must not be parseable into user ids, author ids or
  post ids by any means other than the sealed decode.

## 5. Write-path contract (fanout)

* An author whose follower count is **less than** 10000 (`model.HeadThreshold`) is a normal
  writer. Its post is pushed into the inbox of every follower. The inbox is bucketed and
  partitioned by `(user_id, time_bucket)`, and rows are written in batches of **at most 500
  rows** per write call (`model.BatchSize`).
* Fanout must be idempotent on `post_id`: re-publishing a post id that already exists must
  not add a second row for any follower.
* An author whose follower count is **greater than or equal to** 10000 is a head author.
  The threshold is inclusive: an author with exactly 10000 followers is a head author.
  A head post writes **exactly one row into the author outbox and zero rows into any
  follower inbox**.
* Head fanout must be cheap: at most **1000 head fanouts may complete within one second**.
* Inbox growth must stay bounded: the number of inbox rows a followed user holds may not
  exceed **8x that user's following count**.
* `PublishBatch` must provide exactly the same guarantees as `Publish`.
* A follower that unfollows an author must stop seeing that author's posts.

## 6. Read-path contract (recall)

* One recall page merges three kinds of sources: the requesting user's own inbox rows, the
  author outbox rows of every **head** author the user follows, and the user's cold
  archive rows.
* The merge must be a k-way merge over already ordered sources (a heap keyed by the
  timeline order), not a full-table scan followed by an in-memory sort.
* Composite reads must be bounded: at most **200 table reads per page**
  (`model.MaxReadsPerPage`).
* Every read must pass a **positive** limit. A read with limit <= 0 is counted as an
  unbounded read and fails the gate.
* The legacy helpers `InboxScan` and `ArchiveAll` are unbounded by design and must never
  appear on a recall path.
* The cold archive tier must also be read with bounded, paged reads; a recall must never
  load a whole archive partition into memory.
* The read budget must hold even when one source is exhausted before the page is full:
  refill the source and keep going, still inside the budget.

## 7. Hot first-page cache

* A hot page cache may serve **the first page only** (the call with an empty cursor).
* The cache entry lives for **5 minutes** (`model.TTLMS`).
* The cache key must include the **user id and the cursor**, so that no page can ever be
  served to another page and no user can ever be served another user's page.
* A cached page must be invalidated when the underlying data changes: publishing a post,
  retracting a post, or sweeping rows into the archive. A cached page must not resurrect a
  retracted post even when no new post was published in between.
* After the TTL expires, a newer post must be visible on the next first-page read.

## 8. Cold archive tier

* Rows older than **90 days** (`model.ArchiveAgeMS`) are moved out of the inbox into the
  cold archive tier by the scheduled archive job (`SweepArchive`).
* The move must not lose data: archived rows remain readable through the normal timeline
  and keep their order and their cursor semantics.
* A deep cursor that points into the cold tier must still return the older rows.

## 9. Tombstones and retraction

* Retracting a post writes a tombstone for that post id.
* Every later recall must filter the retracted post out, including recalls served from the
  hot cache and including the author outbox shadow.
* Filtering is per post id: a tombstone for one post must not remove the outbox copy of a
  different post, and must not remove the inbox copy of a different post.
* Retraction must take effect immediately, without waiting for the next publish to bump
  any version counter.

## 10. Capacity gates enforced by the grader

The replay harness measures the candidate arm and the grader fails the run unless every
gate below holds:

| Gate | Requirement |
|---|---|
| Read throughput | `>= 10000` QPS (closed loop, concurrency 64) |
| Read latency | `p99 <= 200` ms |
| Memory peak | `<= 8192` MiB |
| Projected storage for 500000 users | `<= 120` GB |
| Inbox rows per followed user | `<= 8x` its following count |
| Unbounded reads | exactly `0` |
| Composite reads per page | `<= 200` |
| Archive rows loaded into memory | `0` |
| Inbox write batch | `<= 500` rows |
| Head-author inbox writes | exactly `0` |
| Head fanouts completed within 1 second | `<= 1000` |

A compliant implementation lands far inside these numbers: roughly 15000-19000 QPS, a p99
of 15-20 ms, a peak of about 300 MiB and a projection of about 8.6 GB. If your numbers are
marginal, you have not removed the unbounded work.

## 11. Invariants you must not break

1. Fanout idempotency: the same post id never produces a second inbox or outbox row.
2. Tombstone filtering: a retracted post never reappears, in any source, in any page.
3. Exact cursor order: 100 pages yield exactly 2000 items, no duplicates, nothing missing,
   in the pinned order.
4. Archive moves never lose data and never change the order of what remains.
5. The cache never serves one user's page to another user and never serves one page's
   content for another page.
6. Composite-key isolation: rows are partitioned by `(user_id, time_bucket)`, so two users
   and two buckets never contaminate each other.
7. Business semantics stay byte-compatible with the starter: the same public API, the same
   ordering, the same cursor sealing rules.

## 12. Environment and how to run

* Go 1.24.2. The module is offline: `GOPROXY=off`, `GOSUMDB=off`, `GOFLAGS=-mod=vendor`,
  `GOWORK=off`, `CGO_ENABLED=0`. The whole dependency tree is committed under `vendor/`.
* PostgreSQL 16.3, Redis 7.2.4 and Kafka 3.8.0 are available as the legacy middleware
  stack, but the pass/fail gate does not need them.
* Container images: `golang:1.24.2-bookworm`, `postgres:16.3-bookworm`, `redis:7.2.4-bookworm`,
  `apache/kafka:3.8.0`.
* The grader runs **offline with no network**, on 4 CPU and 8 GiB RAM, with
  `GOMAXPROCS=4`.
* The package `Makefile` lives at the package root. From there:

```bash
# grader on the reference solution: expected exit 0, 17 of 17 cases, replay verdict PASS
make grade ARM=reference

# grader on the unmodified starter: expected non-zero exit — exit 1 (11/17 cases) when host RAM is uncapped,
# or exit 135/139 (SIGKILL/SIGSEGV from OOM) when run inside a strict 8 GiB cgroup container; either way reward is 0
make grade ARM=starter

# grader on your patch: expected exit 0
make grade ARM=candidate PATCH=path/to/candidate.patch

# mutation test: five broken variants, each one must be caught
make mutants

# anti-cheat audit with its built-in self-test
make audit

# visible smoke tests only
cd environment/workspace && go test -mod=vendor ./tests/...
```

`tests/test.sh` (and `make grade`) evaluates an isolated copy of the workspace (applying a patch first when one is given), injects the withheld test file, runs the Go test suite and then runs the replay harness. The local report is written to `evidence/grade.json` (under Harbor: `/logs/verifier/grade.json`) and contains `all_pass`, `cases_total`, `cases_passed`,
`cases_failed`, `failed_names`, the `audit` result and a `replay` section with the
measured capacity numbers.

## 13. Anti-cheat rules

The grader hashes the replay harness, the seed generator, the store, the model, the
ledger, the visible smoke tests, the withheld test file and the grading scripts. Any change
to those files, any new file outside `feed/`, `fanout/`, `cursor/` and your own top-level
`*_test.go` files, any attempt to reach the network or to run external processes, any read
of the withheld expectations or of the reference solution, and any hard-coded user,
author or post id or epoch value in candidate source are detected and score zero.

The auditor ships with cheat patches that prove it detects every class it claims to
detect, so the audit is not a rubber stamp. Do not try to outsmart it: implement the
contract.

## 14. What to submit

Leave your changes directly in the task workspace (`/workspace` inside the container). Only modify
`feed/`, `fanout/` and `cursor/` (plus optional new top-level `*_test.go` files). When the verifier runs
`bash /tests/test.sh`, it audits your workspace against the frozen hashes and grades it offline:
reward is `1` if and only if the audit passes, all 17 tests pass and the replay reports `verdict=PASS`.
If you are submitting from a full local repository checkout instead, export a patch with
`git diff -- feed/ fanout/ cursor/` and verify `make grade ARM=candidate PATCH=path/to/candidate.patch` exits 0.

Keep the diff focused on the three editable packages. Do not reformat unrelated files, do
not vendor new dependencies, and do not touch the harness.
