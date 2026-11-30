# Single-Tenant SIFT1M Native (`62deacc6`) vs Managed (`7b2d5aa1`) Comparison (2026-11-28)

## Protocol
- **Native SPANN (`62deacc6`, `MULTITENANT=OFF`)**: unmodified upstream target base `users/qiazh/pre-merge-tikv-bugfix` (`62deacc681cc3218fd3eaa377a07d35340850374`), compiled via `Test/tenant_perf.cpp` in `legacy` mode (`nativebench_62deacc6`).
- **Managed Single-Tenant SPANN (`MULTITENANT=ON`)**: rebased PR `microsoft/SPTAG#475` (`feature/single-node-multitenant-spann`), compiled via `Test/tenant_perf.cpp` in `tenant` mode (`tenantperf`).
- **Dataset & Measurement**: SIFT1M (`1,000,000 × 128D UInt8`, L2, 2-layer SPANN, `MaxCheck=4096`), `10,000` queries, `16` persistent worker threads, `5s` warmup + `15s` measured window, `3` fresh-process repeats per backend with alternating execution order (`native -> candidate` / `candidate -> native`).
- **Accuracy & Parity Gate**: Separate fresh-process `10,000`-query scan per variant verifying all `50,000` exact L2 distances against raw vectors and requiring **100% identical ordered Top-5 rows** between native and managed (`9/9` pairs equal, `97.802%` tie-aware recall).
- **TiKV Parity**: Fresh owned Docker PD + TiKV cluster per repeat; runtime logs verified `2,000,000` distributed per-VID `TiKVVersionMap` entries (`1,000,000` per layer, zero local cache) on both native and managed runs.

## Results (Median of 3 Fresh-Process Repeats)

| Backend | Native QPS (`62deacc6`) | Native Range | Managed QPS | Managed Range | Delta | Native p99 (ms) | Managed p99 (ms) | Equal Top-5 Pairs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **RocksDB*** | 2,334.4 | 2,298.5–2,359.1 | **4,680.2** | 4,667.9–4,717.1 | **+100.5%** | 12.88 | **4.86** | 3/3 (50k/50k) |
| **FILEIO** | 1,932.5 | 1,766.1–1,967.9 | **2,184.5** | 2,074.9–2,210.0 | **+13.0%** | 12.96 | **13.48** | 3/3 (50k/50k) |
| **TiKV** | 833.5 | 831.7–869.8 | **1,253.2** | 1,155.7–1,917.7 | **+50.4%** | 27.99 | **18.52** | 3/3 (50k/50k) |

*\*RocksDB native private DB stores postings in uncached `O_DIRECT` `.blob` files, whereas shared RocksDB stores merge operands in SST blocks served by the `3 GiB` RocksDB block cache.*
