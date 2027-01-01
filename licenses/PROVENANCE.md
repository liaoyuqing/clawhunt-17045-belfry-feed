# Provenance, Licensing and Rights Statement

## 1. Original authorship and scope

All task materials in this package are original work created for this task:
the Go service (`environment/workspace` and `solution/reference.patch`), the
starter and reference tests (`tests/smoke_test.go`, `tests/hidden_test.go`),
the seed generator (`seed/seed.go`), the replay harness (`cmd/belfry/`),
the ledger, milestone and audit scripts (`scripts/`, `environment/gates/`),
and the accompanying documents (`instruction.md`, `rubric/`, `docs/`).

- **Source code and tests**: licensed under the **MIT License** (see `LICENSE-MIT.txt` and `../LICENSE`).
- **Task text, rubric, documentation and synthetic seed data**: licensed under **Creative Commons Attribution 4.0 International (CC BY 4.0)** (see `LICENSE-CC-BY-4.0.txt`, official legal code fetched verbatim from `https://creativecommons.org/licenses/by/4.0/legalcode.txt`).

## 2. Permission for AI training, evaluation, modification and redistribution

Both the MIT License and CC BY 4.0 permit use, copying, redistribution,
modification, adaptation and commercial use, and impose no restriction on
using the code, text or synthetic data for **AI model training, fine-tuning,
benchmarking and automated evaluation**, including generating modified
derivatives and redistributing them, subject to the standard license terms
(attribution under CC BY 4.0; preservation of copyright/license notice under MIT).

No NonCommercial, NoDerivatives, confidential or platform-only restriction
applies to the content inside this task repository.

## 3. Data origin and privacy

- The dataset is **100% synthetic** and deterministically derived from the literal seed string `fixed-seed-belfry-10` using SplitMix64 with FNV-1a seed mixing (`environment/workspace/seed/seed.go`).
- Full-scale budget parameters (`model/model.go`): 500,000 users, 30 head authors with 10,000,000 followers each, 2,000,000 posts and 40,000,000 follow edges.
- Shipped grading slice (`seed.Build`): 20,000 synthetic user IDs, 200,000 follow edges, 2,000 synthetic posts (post bodies `synthetic-belfry-post-%04d`), and 3 head authors with 10,000 followers each.
- **No real production data, no scraped user content, no personal information and no credentials** are used or stored anywhere. PostgreSQL runs inside an isolated compose network with `POSTGRES_HOST_AUTH_METHOD=trust` for local container-to-container access only and publishes no host ports.
- The anti-cheat model trial was executed with an LLM coding subagent on an offline workspace copy; its prompt, tool-call log, patch and grade report are preserved in `evidence/model-trial/`.

## 4. Third-party components and attribution

Third-party software included in the environment is used under its own upstream
license. See `THIRD-PARTY-NOTICES.md` for module versions (matching `environment/workspace/go.sum`), license identifiers and container image notices.
