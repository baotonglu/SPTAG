# Verified SIFT10M TiKV rerun results

Complete: **True**; verified processes: **12/12**.
Only successful, independently verified production-path processes are included.

| Setting | Measured rounds | Median QPS | Range | Recall@5 |
| --- | ---: | ---: | ---: | ---: |
| tikv-direct-1 | 6/6 | 595.3 | 587.4-607.6 | 94.958% |
| tikv-managed-1 | 6/6 | 595.5 | 582.9-608.3 | 94.958% |
| tikv-direct-32 | 6/6 | 834.1 | 751.4-928.1 | 98.790% |
| tikv-managed-32 | 6/6 | 889.8 | 849.4-939.4 | 98.790% |

Verified: 480,000 query rows / 2,400,000 answer rows.
Per-RPC timeout semantics differ from the old broken whole-batch timeout.
See README.md for protocol, bounds and comparability limitations.
