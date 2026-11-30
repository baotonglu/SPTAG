## Summary

Add opt-in, single-node multi-tenant SPANN (`MULTITENANT=ON`) with tenant-isolated head indexes, shared node-owned posting storage, allocation-bounded head residency, and crash-safe checkpoint/recovery:

- **Pluggable shared posting backends**: support RocksDB, FILEIO, and TiKV postings behind a unified `PostingBackend` interface, while node-owned RocksDB stores tenant metadata and recovery logs.
- **Allocation-bounded head cache (`ResidentMemory`) & 1,024-tenant RSS efficiency**: bound resident tenant heads under a positive byte budget (`32 GiB` default, tracking live index allocations, overlap, and active mutation reservations — not process RSS) with whole-tenant approximate LRU eviction, `ReadEpoch` reclamation, and worker-exit workspace retirement. Background `ThreadPool` / `SPDKThreadPool` workers and `4,096`-bucket cache-line-aligned `FineGrainedRWLock` / `FineGrainedLock` tables initialize lazily on first write (`0` background threads and `0` lock-table bytes for read-only tenants), `ExtraWorkSpace` releases pooled scratch on destruction and skips unused `AsyncReadRequest` arrays on synchronous stores, and `TenantIndexManager::Open()` validates clean tenant snapshot manifests without eagerly loading/resaving clean tenants.
- **Backend hot-path & distributed TiKV parity**:
  - **RocksDB / FILEIO**: skip redundant membership hash lookups for proven-dense loaded `LocalVersionMap`s (`0` tombstones) and preserve complete posting pages across managed FILEIO merges (`+13.0%` vs native `O_DIRECT` FILEIO on SIFT1M).
  - **TiKV**: honor and archive/restore distributed per-VID `TiKVVersionMap` keys (`no local cache`), perform post-heap Top-K version checks with lazy sorted tombstone refill, use `std::shared_mutex` + binary search over sorted region routes with thread-local gRPC `CompletionQueue`s, batch archive restore/delete via `RawBatchPut`/`RawBatchDelete` across live region splits, and fail closed on uncertain mutations without blind replay.
- **Interfaces & tooling**: server/socket RPCs, Python `SPTAGClient` bindings, offline `tenanttool` CLI, unit/smoke suites, and reproducible in-process benchmark harnesses (`tenantperf`, `postingbackendperf`).
- **Documentation**:
  - [Multi-tenant quick start](https://github.com/baotonglu/SPTAG/blob/6d09db33685d3ebeddbdb15e830ab4f20e33e054/docs/MultiTenantQuickStart.md)
  - [Multi-tenant configuration & recovery design](https://github.com/baotonglu/SPTAG/blob/6d09db33685d3ebeddbdb15e830ab4f20e33e054/docs/MultiTenantDesign.md)
  - [Head-index cache design](https://github.com/baotonglu/SPTAG/blob/6d09db33685d3ebeddbdb15e830ab4f20e33e054/docs/HeadIndexCacheDesign.md)
  - [Release validation & benchmark report](https://github.com/baotonglu/SPTAG/blob/6d09db33685d3ebeddbdb15e830ab4f20e33e054/docs/MultiTenantReleaseValidation.md)

`MULTITENANT` defaults to `OFF`; enabling it automatically enables the RocksDB build dependency even for FILEIO/TiKV postings. TiKV remains optional (`TIKV=ON/OFF`). Client-only builds can address a remote tenant-enabled server without a local manager.

## Commit structure

1. `9ffff3da` — `Add opt-in multi-tenant SPANN with pluggable postings and bounded head residency`
2. `b88495f5` — `Add multi-tenant unit, TiKV client, smoke, and benchmark suites`
3. `6d09db33` — `Document multi-tenant SPANN design, quick start, and validation`

## Validation

| Check | Result |
| --- | --- |
| Local tenant/backend/core tests (`SPTAGTenantTest` + core suites) | 131 cases / 7,438 assertions passed |
| Live-TiKV backend suite (`SPTAGTenantTest` on owned cluster) | 35 cases / 6,322 assertions passed |
| TiKV client regression suite (`SPTAGTiKVClientTest`) | 21 cases / 236 assertions passed |
| Live-TiKV 1M-SIFT archive restore/rearchive across region splits | Exact SHA256 match (`2,240,481` posting + per-VID version keys in `54.1s`) |
| End-to-end CLI / Python / socket / crash-recovery smoke (`Test/tenant_smoke.py`) | Passed |
| Native Python & legacy socket (`MULTITENANT=ON` and `MULTITENANT=OFF`) | Passed |
| Multi-tenant SIFT1M matrix (`1/8/32/128` tenants, 4 strata, 3 backends, 3 repeats) | **117/117** seats (**39/39** 3-repeat groups), `0` unexpected API errors, `1,323,585` exact distance checks, `7,242` reopened VID memberships |
| Multi-tenant SIFT10M 1,024-tenant scale & RSS verification (shared RocksDB) | `1,024` resident tenants occupy `914.0 MiB` tracked `ResidentMemory`, `8,909–9,580` uniform QPS (`Recall@5 = 0.9993`), `10,968–11,181` small-tenant QPS (`Recall@5 = 1.0000`) |
| Single-tenant SIFT1M native (`62deacc6`) vs current (`16` threads, `10,000` queries, 3 repeats/backend) | **9/9** equal-answer pairs (`50,000` identical ordered Top-5 rows each, `97.802%` tie-aware recall) |

### Single-tenant SIFT1M comparison vs target base (`62deacc6`, median of 3 fresh-process repeats, 16 threads)

| Backend | Native QPS (`62deacc6`) | Managed QPS | Delta | Native / Managed p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| RocksDB | 2,334.4 | 4,680.2 | +100.5% | 12.9 / 4.9 |
| FILEIO | 1,932.5 | 2,184.5 | +13.0% | 13.0 / 13.5 |
| TiKV | 833.5 | 1,253.2 | +50.4% | 28.0 / 18.5 |

Both native and managed TiKV use distributed per-VID `TiKVVersionMap` (`2,000,000` keys across two layers, zero local cache). Physical posting layouts differ between private and shared backends (RocksDB SST/blob vs merge-operand layout, compacted vs shared FILEIO blocks, and 4-byte little-endian vs 8-byte big-endian TiKV posting keys); full methodology, 39-group multi-tenant results, and diagnostics are in [`docs/MultiTenantReleaseValidation.md`](https://github.com/baotonglu/SPTAG/blob/6d09db33685d3ebeddbdb15e830ab4f20e33e054/docs/MultiTenantReleaseValidation.md).

## Known limitations / review notes

- **Pre-existing baseline test failures**: unchanged target base fails `8/22` native suites (`AlgoTest`, `ConcurrentHashMapTest`, `DedupCandidateTest`, `IterativeScanTest`, `ReconstructIndexSimilarityTest`, `SPFreshTest`, `SSDServingTest`, `SpannWorkspaceTest`); `MULTITENANT=ON` and `MULTITENANT=OFF` fail `7/22`. This PR does not suppress or claim all baseline suites pass.
- **Whole-head LRU under severe capacity pressure**: 50%-budget cyclic 32/128-tenant workloads repeatedly load/evict whole heads as expected, and 50%-budget mixed 8/32-tenant workloads safely reject writes (`3,666` explicit capacity rejections, `0` errors) before VID/log allocation when head growth reservations exceed half-budgets.
- **Scope**: single-node, trusted-caller tenancy (`ResidentMemory` bounds tracked index allocations + reservations, not process RSS/backend caches; no tenant authentication, cross-node failover, or Windows backend certification).

Rebased onto `users/qiazh/pre-merge-tikv-bugfix` at `62deacc681cc3218fd3eaa377a07d35340850374`.
