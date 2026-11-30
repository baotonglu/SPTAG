# SIFT10M 1024-Tenant Benchmark Report (2026-11-27)

## 1. Setup & Workload
- **Dataset**: SIFT10M (`sift-first-10m.u8bin`, 10,000,000 × 128D UInt8, L2), 10,000 queries (`queries-10000.u8bin`), TopK=5.
- **Layout (`skewed`, 1,024 tenants = 10,000,000 vectors)**:
  - **8 Large**: 500,000 vectors/tenant (4.0M total, 40%)
  - **56 Medium**: 62,500 vectors/tenant (3.5M total, 35%)
  - **960 Small**: 2,604–2,605 vectors/tenant (2.5M total, 25%; `<10K` small-tenant tier)
- **Index Config**: `profile-build16.ini` (2-layer SPANN, BKT head, `MaxCheck=4096`, `SearchInternalResultNum=64`, `PostingPageLimit=4`, shared `ROCKSDBIO`, 3 GiB RocksDB block cache).
- **Execution**: In-process C++ driver (`bench_1024`), 16 query threads pinned to CPUs 0–15 (`taskset -c 0-15`), `OMP_NUM_THREADS=8`, `OPENBLAS_NUM_THREADS=1`. Fixture stored on NVMe `/datadisk`.

## 2. Build & Storage Breakdown (`skewed_1024_build.csv`)
- **Total Create**: `1,921.99 s` (~32 min); **Checkpoint**: `0.31 s`; **Close**: `0.34 s`; **On-disk size**: `13 GiB` (`du -sh`).

| Tier | Tenants | Total Vectors | Build Total | Build Median (Min–Max) | Snapshot Total | Snapshot Median |
|---|---:|---:|---:|---:|---:|---:|
| Large (500K) | 8 | 4,000,000 | 548.0 s | 68.97 s (67.1–69.3 s) | 65.3 MiB | 8,371 KiB |
| Medium (62.5K) | 56 | 3,500,000 | 847.7 s | 15.14 s (14.9–15.3 s) | 57.4 MiB | 1,051 KiB |
| Small (~2.6K) | 960 | 2,500,000 | 526.2 s | 531.0 ms (398–1,239 ms) | 44.7 MiB | 47.6 KiB |
| **Total** | **1,024** | **10,000,000** | **1,922.0 s** | — | **167.4 MiB** | — |

*Observation*: Small-tenant build time degrades from ~430 ms (tenants 64–128) to ~700 ms (tenants 960–1024) as total tenant count grows.

## 3. Root-Cause Diagnosis of Baseline RSS Amplification & LRU Bloat

Microbenchmarks (`rss_micro`, `rss_diag` + `mallinfo2()`) identified 5 exact causes of the baseline 19.24 MiB/tenant RSS and +4.6 GiB LRU RSS growth:
1. **Eager background thread pools + per-thread `ExtraWorkSpace` (`10.86 MiB RSS` / `24.72 MiB heap` + `9 OS threads` per loaded tenant)**: `ExtraDynamicSearcher::LoadIndex()` eagerly spawned `2 layers × 4 = 8` `SPDKThreadPool` threads (plus 1 `BKT::ThreadPool` thread), and each background thread immediately initialized a thread-local `ExtraWorkSpace` (`1 MiB` deduper + `2 MiB` page buffers) even for read-only tenants.
2. **Eager `FineGrainedRWLock` & `FineGrainedLock` tables (`7.26 MiB RSS` per tenant)**: `2 × FineGrainedRWLock` (`Bucket[32768]` = `2 × 3.00 MiB`) + `FineGrainedLock` (`mutex[32768]` = `1.25 MiB`) zero-initialized 7.26 MiB on construction despite read queries never touching either lock.
3. **Glibc per-thread malloc arena fragmentation during LRU churn (`+6.88 GiB` retained `fordblks` free heap)**: Spawning and destroying 9 OS threads per tenant across thousands of Load/Evict cycles created dozens of glibc per-thread arenas with interleaved multi-MiB allocations that `free()` could not return to the OS (`uordblks` stayed flat, proving arena retention rather than a C++ leak).
4. **Unneeded `m_diskRequests` (`84 KiB`) + `m_freeWorkSpaceIds` churn on synchronous `PostingBackend`s**: Above the 64-slot `InstanceThreadLocalWorkSpaceFactory` cap, evicting/recreating `ExtraWorkSpace` repeatedly allocated 512 `AsyncReadRequest` structs that `CompletesRequestsBeforeReturn()` backends never inspect, and `~ExtraWorkSpace()` missed `ReleaseScratch()`.
5. **Unconditional `Load() + Save()` of all 1,024 clean tenants during `Open()`**: `TenantIndexManager::Initialize()` materialized, loaded, and saved every tenant even when `recovery_log` had zero post-checkpoint entries.

### Fixes Implemented
- `Helper::ThreadPool` & `ExtraDynamicSearcher::SPDKThreadPool`: Lazy worker thread creation on first `add()`/`addfront()` (`0` background threads & `0` background `ExtraWorkSpace`s for read-only tenants).
- `COMMON::FineGrainedLock` & `COMMON::FineGrainedRWLock`: Lazy `std::call_once` allocation on first lock access + cache-line-aligned 4,096-bucket sharding (`512 KiB` on active writers vs `3 MiB`, and `0 B` on cold/read-only tenants) for `FineGrainedRWLock` while preserving per-key `shared_timed_mutex` semantics.
- `SPANN::ExtraWorkSpace` & `SPANN::Index::InitWorkSpace`: Added `ReleaseScratch()` in `~ExtraWorkSpace()` and skipped unused `m_diskRequests` / `m_freeWorkSpaceIds` allocation when `CompletesRequestsBeforeReturn()` is true.
- `TenantIndexManager::Initialize()`: Skip `Load() + Save()` on `Open()` for tenants with zero pending WAL records while validating snapshot manifests (`ValidateSnapshotManifest`).

## 4. Before vs After Fix Comparison (`query_summary.csv`, Round 2)

### Per-Tenant Footprint (`rss_micro` / `rss_diag`)
- **Per loaded 2.6K-vector tenant**: `19.24 MiB RSS` (`32.29 MiB` heap, `+9` OS threads) → **`1.26 MiB RSS` (`1.11 MiB` heap, `+0` OS threads)** (**15.3× RSS reduction**; remaining ~1.1 MiB is ~0.9 MiB BKT/Dataset + ~0.2 MiB `LocalVersionMap`).
- **256 resident small tenants (`rss_diag` `512 MiB` cache)**: `5,338 MiB → 488 MiB RSS` (**10.9× lower**); after 3 LRU churn passes: `15,999 MiB → 1,159 MiB RSS` (**13.8× lower**, zero growth between pass 2 and pass 3).

### A. Homogeneous Small-Tenant Active Scaling (All-Resident, 3 GiB RocksDB Cache)
| Label | Active Small Tenants | QPS (Before → After) | p99 ms (Before → After) | Recall@5 | Actual RSS MiB (Before → After) |
|---|---:|---:|---:|---:|---:|
| `scale_small_16` | 16 | 14,564 → **14,874** | 1.53 → **1.53** | 1.0000 | 3,982* → **2,144*** |
| `scale_small_32` | 32 | 13,824 → **13,519** | 1.60 → **1.65** | — | 3,166 → **982** |
| `scale_small_64` | 64 | 12,646 → **13,498** | 2.07 → **1.57** | — | 3,842 → **1,077** |
| `scale_small_128` | 128 | 12,834 → **12,303** | 1.64 → **2.60** | — | 5,264 → **1,274** |
| `scale_small_256` | 256 | 11,951 → **12,326** | 2.21 → **1.74** | — | 7,860 → **1,662** |
| `scale_small_512` | 512 | 11,284 → **11,019** | 1.83 → **2.51** | — | 13,208 → **2,431** |
| `scale_small_960` | 960 | 9,740 → **10,740 (+10.3%)** | 3.12 → **1.91 (−39%)** | 1.0000 | 23,705* → **4,927*** (**−79.2%**) |

*\*Includes 1.22 GiB raw SIFT10M file loaded by the benchmark harness when `--verify-recall 1` is enabled (~3.7 GiB actual node RSS at 960 small tenants, mostly the 3 GiB shared RocksDB block cache + ~1.1 GiB tenant heads/version maps).*

### B. Full 1,024-Tenant Mixed Workloads (All-Resident, 3 GiB RocksDB Cache)
| Label | Routing | QPS (Before → After) | p99 ms (Before → After) | Recall@5 | Actual RSS MiB (Before → After) |
|---|---|---:|---:|---:|---:|
| `allres_1024_uniform` | Uniform (1,024) | 7,722 → **8,179 (+5.9%)** | 7.87 → **5.73** | 0.9993 | 25,371* → **5,265*** (**−79.2%**) |
| `allres_1024_hot80_20` | 80/20 Hot (1,024) | 4,803 → **5,078 (+5.7%)** | 9.59 → **7.50** | 0.9993 | 27,602* → **5,327*** (**−80.7%**) |
| `allres_1024_zipf1` | Zipf α=1.0 (1,024) | 3,412 → **3,931 (+15.2%)** | 12.72 → **7.46** | 0.9941 | 28,482* → **5,354*** (**−81.2%**) |
| `allres_large_8` | Large only (8×500K) | 3,285 → **3,292** | 6.52 → **6.48** | 0.9882 | 5,200* → **4,871*** |

### C. LRU Eviction Pressure on 1,024 Tenants (3 GiB RocksDB Cache)
| Label | `max_res` | Routing | QPS (Before → After) | p99 ms (Before → After) | Avg Load / Evict ms | RSS r1 → r2 MiB (Before → After) |
|---|---:|---|---:|---:|---:|---:|
| `lru256_1024_hot80_20` | 256 | 80/20 Hot | 2,224 → **2,963 (+33.2%)** | 35.87 → **22.75** | 16.2/7.6 → **13.3/4.2** | `14,347 → 17,840` ⇒ **`3,964 → 4,052`** |
| `lru256_1024_zipf1` | 256 | Zipf α=1.0 | 1,496 → **1,988 (+32.9%)** | 41.04 → **31.20** | 16.1/7.6 → **13.3/4.2** | `17,372 → 21,987` ⇒ **`4,101 → 4,183`** |
| `lru256_1024_uniform` | 256 | Uniform | 626 → **807 (+28.9%)** | 53.47 → **37.24** | 24.2/2.1 → **18.8/0.1** | `13,499 → 14,533` ⇒ **`2,572 → 2,647`** |
| `lru64_1024_zipf1` | 64 | Zipf α=1.0 | 785 → **1,002 (+27.6%)** | 136.10 → **120.61** | 16.4/5.9 → **13.5/3.5** | `7,877 → 9,929` ⇒ **`4,163 → 4,317`** |
| `lru64_1024_hot80_20` | 64 | 80/20 Hot | 655 → **893 (+36.3%)** | 140.25 → **119.18** | 20.8/4.1 → **16.5/1.8** | `5,572 → 5,758` ⇒ **`2,489 → 2,594`** |
| `lru64_1024_uniform` | 64 | Uniform | 542 → **685 (+26.4%)** | 59.95 → **38.60** | 24.6/2.0 → **19.2/0.1** | `4,575` ⇒ **`1,768`** |

## 5. Follow-Up Verification: 4,096-Bucket `alignas(64)` `FineGrainedRWLock` (2026-11-28)

Upgrading `FineGrainedRWLock` from `256` unaligned buckets to `4,096` cache-line-aligned (`alignas(64)`) buckets (`rwlock_mixed_bench`, `rss_micro`, `rss_diag`, `bench_1024`):

- **Lock-Table Contention (`4,000` active posting locks)**:
  - **16 threads**: `54.64` → **`82.28 Mops/s` (`1.51×`)**
  - **32 threads**: `46.10` → **`66.48 Mops/s` (`1.44×`)**
  - **64 threads**: `33.71` → **`47.68 Mops/s` (`1.41×`)**
- **Memory Footprint (`rss_micro` / `rss_diag`)**:
  - Cold / read-only tenant `FineGrainedRWLock`: **`0.000 MiB`**; active writing tenant (`100` locks touched): **`0.524 MiB`** (`5.7×` smaller than baseline `3.00 MiB`).
  - 256 resident small tenants: **`487.7 MiB RSS`**; after 3 LRU churn passes across 1,024 tenants: **`1,158.8 MiB RSS`** (`uord=622.8 MiB`, flat across passes 2–3).
- **Multi-Tenant Mixed 80% Search / 20% Insert Stress (`16` active tenants)**:
  - **16 threads**: **`6,060.0 QPS`** (`p99 = 4.49 ms`) + **`1,531.3 inserts/s`**, `0` errors.
  - **32 threads**: **`7,411.4 QPS`** (`p99 = 7.26 ms`) + **`1,855.6 inserts/s`**, `0` errors.
- **Representative SIFT10M 1,024-Tenant Re-Verification (Round 1 / Round 2)**:
  - `scale_small_960`: **`10,770 / 10,589 QPS`**, `p99 = 2.01 ms`, `Recall@5 = 1.0000`, `RSS = 4,928 MiB*`
  - `allres_1024_uniform`: **`8,654 / 8,098 QPS`**, `p99 = 5.73 ms`, `Recall@5 = 0.9993`, `RSS = 5,273 MiB*`
  - `allres_1024_zipf1`: **`4,059 / 3,891 QPS`**, `p99 = 7.53 ms`, `Recall@5 = 0.9941`, `RSS = 5,348 MiB*`
  - `lru256_1024_hot80_20`: **`2,963 / 2,978 QPS`**, `p99 = 22.54 ms`, `avg_evict = 3.75 ms`, `RSS = 3,973 → 4,068 MiB`


