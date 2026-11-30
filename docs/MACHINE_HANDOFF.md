# SPTAG Multi-Tenant Machine Migration & Context Handoff (2026-11-30)

> This document captures all active branches, pull requests, design specs, presentation decks, benchmark scripts, and Copilot CLI setup so work can resume seamlessly on a new machine with zero lost context.

---

## 1. Quick-Start Bootstrap on the New Machine

### 1.1 Clone Repository & Remotes
```bash
git clone git@github.com:baotonglu/SPTAG.git
cd SPTAG
git remote add upstream https://github.com/microsoft/SPTAG.git
git fetch origin
git fetch upstream users/qiazh/pre-merge-tikv-bugfix users/zhangt/merge-distributed-to-tikv
git submodule update --init --recursive
```

### 1.2 Restore Copilot CLI Completion Bell & Resume Context
```bash
# 1. Checkout this handoff archive branch (or cherry-pick docs/tools)
git checkout archive/multitenant-handoff-20261130

# 2. Install ~/.copilot completion bell hook (tmux + VS Code Remote-SSH compatible)
bash tools/copilot-handoff/install.sh

# 3. Resume prior cloud-indexed session OR start a new session pointing at this file:
#    copilot --resume bdc176fc-dad0-4047-b20e-44617f35d16f
#    (Or in a fresh copilot session: "请先阅读 docs/MACHINE_HANDOFF.md 恢复我们的上下文")
```

---

## 2. Branch & Pull Request Map

| Branch / PR | Commit | Purpose & Current State |
| :--- | :--- | :--- |
| **`origin/feature/single-node-multitenant-spann`** (`microsoft/SPTAG#475`) | `6d09db33` | **Clean PR branch** (3 commits: `9ffff3da` impl, `b88495f5` tests/harnesses, `6d09db33` docs), rebased onto `upstream/users/qiazh/pre-merge-tikv-bugfix` (`62deacc6`). CLA & docs CI green; ready for review/merge. |
| **`origin/archive/multitenant-handoff-20261130`** | `HEAD` | **Full workspace archive** stacked on `6d09db33`: adds product slides, distributed multi-tenant specs/roadmaps, interactive HTML guides, reference PDFs, and all Nov 2026 evaluation harnesses & CSV/JSON summaries. |
| **`upstream/users/zhangt/merge-distributed-to-tikv`** (`microsoft/SPTAG#448`) | `9cce5fd8` | Colleague's Distributed Job Routing PR (`AnnService/inc/Core/SPANN/Distributed/*`, 13 headers). Waiting for `#448` + `#475` to merge before starting Phase-1 Distributed Multi-Tenant coding (`PR-D1..D4`). |

---

## 3. Key Deliverables & File Index (on `archive/multitenant-handoff-20261130`)

### 3.1 Single-Node Multi-Tenant (`#475`) Docs
- `docs/MultiTenantQuickStart.md` — Server, Python `SPTAGClient`, and `tenanttool` CLI quick start.
- `docs/MultiTenantDesign.md` — Node architecture, shared RocksDB/FILEIO/TiKV schemas, WAL/checkpoint recovery, and wire protocol.
- `docs/HeadIndexCacheDesign.md` — `ResidentMemory` byte-capacity ledger, whole-tenant LRU, `ReadEpoch` lock-free search, lazy `4,096`-bucket `alignas(64)` lock tables, and lazy background thread pools.
- `docs/MultiTenantReleaseValidation.md` — Complete SIFT1M (`117/117` matrix + `9/9` single-tenant native pairs) & SIFT10M (`1,024`-tenant RSS) validation report.
- `docs/MultiTenantReplacementPR.md` — Latest formatted PR description for `microsoft/SPTAG#475`.

### 3.2 Product Presentation & Distributed Multi-Tenant Design
- `docs/presentations/SPTAG-MultiTenant-Product.pptx` & `.pdf` — 8-slide product presentation (5 slides on single-node multi-tenant + 3 slides on distributed multi-tenant architecture & roadmap, styled after `docs/Agentic-Inference-Collaboration.pdf`).
- `docs/DistributedMultiTenantRoadmap.md` — High-level gap analysis synthesizing `#475`, `#448`, and product proposal `docs/ann-tenant.pdf`.
- `docs/DistributedMultiTenantDesign.md` — **Module-level Phase-1 technical specification** (exact TiKV key schema `"o"`, `"c/*"`, `"t/*"`, `"h/*"`, `"l/*"`, `"v*"`, `RawCAS` `ownerEpoch` fencing, `0x20–0x27` `PacketType` assignment, `TenantRouteHeader`, `W = 0 / 1 / K` two-phase transitions, and `PR-D1..D4` plan).
- `docs/DistributedJobRouting_VisualGuide.html` & `docs/DistributedMultiTenantDesign_1_and_3.html` — Interactive HTML visual guides explaining `#448` and `ann-tenant.pdf`.

### 3.3 Key Evaluation Harnesses & Verified Results
- `evaluation/2026-11-28-single-tenant-62deacc6/` — Single-tenant SIFT1M native (`62deacc6`) vs managed (`#475`) 3-repeat comparison (`9/9` equal 50k Top-5 rows, `97.802%` recall):
  - **FILEIO**: `1,932.5` → **`2,184.5 QPS` (`+13.0%`)**
  - **TiKV** (distributed `TiKVVersionMap`, `0` local cache): `833.5` → **`1,253.2 QPS` (`+50.4%`)**, p99 `28.0` → `18.5 ms`
  - **RocksDB***: `2,334.4` → **`4,680.2 QPS` (`+100.5%`)**, p99 `12.9` → `4.9 ms`
- `evaluation/2026-11-27-sift10m-1024-tenants/` — SIFT10M `1,024`-tenant skewed benchmark + RSS & `4,096`-bucket `alignas(64)` lock contention suite (`bench_1024.cpp`, `rss_micro.cpp`, `rss_diag.cpp`, `rwlock_mixed_bench.cpp`, `README.md`):
  - All `1,024` resident tenants (10M vectors) occupy **`914.0 MiB`** tracked `ResidentMemory`; `9,580 / 8,909 QPS` uniform (`Recall@5 = 0.9993`), `11,181 / 10,968 QPS` small-tenant (`Recall@5 = 1.0000`); `4,096`-bucket `alignas(64)` `FineGrainedRWLock` achieves **`1.49×–1.71×`** higher lock throughput across `16–64` threads.
- `evaluation/2026-11-18-multitenant-release/` — `117/117` formal SIFT1M multi-tenant matrix (`1/8/32/128` tenants × 4 strata × 3 backends × 3 repeats).

---

## 4. Standard Build & Test Commands (Important Repository Conventions)

> **Build Isolation Note**: On Linux, CMake outputs libraries and binaries directly into `<source_tree>/Release/`. Always use separate `git worktree` checkouts when comparing `MULTITENANT=ON` vs `MULTITENANT=OFF` or baseline vs candidate builds.

```bash
cmake -S . -B /tmp/build-mt -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DMULTITENANT=ON -DROCKSDB=ON -DTIKV=ON -DTBB=ON -DFOLLY=OFF -DRABITQ=OFF -DGPU=OFF

cmake --build /tmp/build-mt \
  --target SPTAGTenantTest SPTAGTiKVClientTest tenanttool tenantperf postingbackendperf server _SPTAG _SPTAGClient \
  --parallel 8

./Release/SPTAGTenantTest --run_test=MultiTenant,PostingBackends --report_level=short
./Release/SPTAGTiKVClientTest --run_test=TiKVPostingClient --report_level=short
python3 Test/tenant_smoke.py --bin-dir Release
```
