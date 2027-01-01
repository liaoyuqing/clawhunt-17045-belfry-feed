# Third-Party Notices

All vendored Go dependencies below are redistributed with their upstream
license files preserved verbatim inside `environment/workspace/vendor/`.
Module checksums and versions match `environment/workspace/go.sum` and `go.mod`.

## Vendored Go modules

| Module | Version | License | Vendored license file |
|---|---|---|---|
| `github.com/lib/pq` | `v1.10.9` | MIT | `vendor/github.com/lib/pq/LICENSE.md` |
| `github.com/redis/go-redis/v9` | `v9.7.0` | BSD-2-Clause | `vendor/github.com/redis/go-redis/v9/LICENSE` |
| `github.com/segmentio/kafka-go` | `v0.4.47` | MIT | `vendor/github.com/segmentio/kafka-go/LICENSE` |
| `github.com/cespare/xxhash/v2` (indirect) | `v2.2.0` | MIT | `vendor/github.com/cespare/xxhash/v2/LICENSE.txt` |
| `github.com/dgryski/go-rendezvous` (indirect) | `v0.0.0-20200823014737-9f7001d12a5f` | MIT | `vendor/github.com/dgryski/go-rendezvous/LICENSE` |
| `github.com/klauspost/compress` (indirect) | `v1.15.9` | BSD-3-Clause | `vendor/github.com/klauspost/compress/LICENSE` (subpackages include additional BSD/MIT notices in their own `LICENSE` files) |
| `github.com/pierrec/lz4/v4` (indirect) | `v4.1.15` | BSD-3-Clause | `vendor/github.com/pierrec/lz4/v4/LICENSE` |

Go standard library: Copyright The Go Authors, BSD-3-Clause (shipped in the
`golang:1.24.2-bookworm` image and toolchain).

## Container images (downloaded from Docker Hub or mirror, tags pinned)

| Image | Upstream project | Upstream license |
|---|---|---|
| `golang:1.24.2-bookworm` | Go toolchain + Debian 12 | BSD-3-Clause (Go) / Debian package licenses |
| `postgres:16.3-bookworm` | PostgreSQL 16.3 + Debian 12 | PostgreSQL License (liberal MIT-style) / Debian package licenses |
| `redis:7.2.4-bookworm` | Redis 7.2.4 + Debian 12 | BSD-3-Clause (Redis 7.2.4, prior to the Redis 8 licensing change) / Debian package licenses |
| `apache/kafka:3.8.0` | Apache Kafka 3.8.0 | Apache License 2.0 |

Container images are pulled by Docker at `docker compose` build/up time and are
not bundled in this repository. No image layer is modified or relicensed.