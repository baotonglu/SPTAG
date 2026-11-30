# Original/native SPANN: full10K, frozen1M, two layers

Verified9 independent main-baseline processes,18 measured passes;360,000 query statuses/latencies and1,800,000 ordered answer rows including excluded warmups.

| Native backend/policy | Median QPS | p95 ms | Recall@5 | Historical shared direct1 QPS | Shared managed1 QPS |
|---|---:|---:|---:|---:|---:|
| fileio | 1850.4 | 12.059 | 97.802% | 2066.0 | 1816.7 |
| rocksdb | 2206.9 | 11.234 | 97.802% | 2465.8 | 2279.9 |
| tikv-distributed | 705.6 | 26.825 | 97.802% | 682.1 | 709.9 |

Medians use six measured10K passes/row. RocksDB, FILEIO and **intended distributed-map TiKV** have exact VID/order/distance-bit parity with all matching shared single1M paths. `tikv` is a preserved **local-map diagnostic**, not a comparable-capacity baseline: original `IVersionMap::BatchGetVersions` bounds IDs by live-entry Count(), incorrectly excluding valid high global IDs in the sparse upper-layer local map. Its200-query smoke recall is50.6%; full10K fatally produced fewer than five valid results and was not retried. No search fix or weakened truth was applied; partial raw evidence and failure accounting are preserved. Distributed-map TiKV is the meaningful original native row, but has remote version-map work absent from shared/local-map paths.

## Source and protocol

Exact pretenant commit `539f6a60711c490d72902176cb0aad608bcb60e4`, descendant of native TiKV optimization `95bcb20f48f7864072f9443ec91027875382b722` (16 independent connections/8CQ preserved). `source-original.tar.gz`, `compatibility-complete.patch`, `configs/source-choice.json`, build logs/commands, dependency source, and compressed native binary preserve provenance. Compatibility only: existing baseline RocksDB null-merge/missing-key/buffer/CAS fixes, duplicate io_uring symbol removal, header order/path correction. Original TiKVIO, FileIO and both version-map implementations are unmodified. No current shared adapter is linked, and production/current dirty worktree code and Release binaries were not reset or overwritten.

Checkpoint16 only, no ANN rebuild: identical240,479 postings/1,204,667,982bytes, graph, head-ID and local-version files match latest shared loaded files. Distributed map is an exact logical conversion of frozen live/deleted IDs, with2M per-VID entries and count-key readback before/after timing. Original source publication SHA256s and native data-file hashes remain unchanged.

Full original10K queries (SHA256 `eca755831fc9a8004e14886df48b81109a8ed3bfc6b632509c93c0460a30d552`), UInt8 SIFT128D squaredL2, two posting layers, TopK5/C16/MaxCheck4096, `SearchStats=null`. Each process: excluded10K warmup → measured10K → excluded10K warmup → measured10K. Three backend-interleaved repeats, checked CPUs0–15/nice10/OMP8/OPENBLAS1. RocksDB default3GiB block cache+OS, no blobcache; native FILEIO defaultO_DIRECT/no app cache. All runtime data on NVMe; caches warm, no drops/tuning.

## Limitations and accounting

Fresh isolated pinned PD/TiKV cluster uses the same8CPU/12GiB quota/3GiB cache as historical shared, but avoids that cluster's accumulated namespaces. **Historical comparison is not paired**, not a capacity or pure dispatch/manager-overhead claim. Region splitting can occur during queries even after the bounded readiness gate; per-process topology and memory ranges are disclosed in `server-accounting.json`, not excluded to choose results. Quotas/config were not tuned. There is no native32tenant claim. Native TiKV local-map row has lower recall and must not be used as an overhead/speed ratio.

All search statuses and native warning/error logs fatal; no harness retries or main-baseline query failures. One fatal local-map diagnostic is excluded (9/10 total query processes completed); earlier configure/compile/signature and parity investigation failures are disclosed in `failure-accounting.json`, with logs retained. Every main pass has raw answers, per-query latencies, batch CPU/RSS/I/O; server CPU/memory/regions/background-I/O evidence and bounded stability gates are retained. The client pass-start marker accounts for4KiB of per-batch write accounting, not index writes. Query maintenance is disabled; native FILEIO's ordinary close checkpoints identical mapping bytes. Only newly owned helpers were stopped; ports verified closed, data retained.

## Reproduce / verify

```sh
python3 evaluation/2026-11-12-native-spann-10k/analyze.py
cd evaluation/2026-11-12-native-spann-10k
sha256sum -c artifacts.sha256
```

Full rebuild/execution steps and external fixture paths: `method.json`, `configs/campaign.json`, `build.py`, `cluster.py`, `prepare.py`, `run.py`, `verify.py`. Use new task-owned paths/ports for reruns; never target existing source DBs. Offline analysis is self-contained with exact truth and copied shared reference answers/results.

10M was not executed here. Harness/converters and isolated-cluster scripts are retained for the parent's next stage. Native uses32-bit VIDs and layer-key encoding `MaxID*layer+postingID` (`MaxID=1e9` here); two layers fit signed32bit, but future layouts must validate key overflow and frozen DataCapacity. Native FILEIO's reserved logical file size is11GiB for this1M fixture; physical/logical storage accounting is retained for planning, not a10M sizing guarantee.
