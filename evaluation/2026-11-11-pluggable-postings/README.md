# Matched pluggable-posting benchmarks — 2026-11-11

## Results

**Direct = the new shared posting adapter without TenantIndexManager.Search. It is not the original
private/native backend. In particular, shared FILEIO is a different format/path from native FILEIO.**
All cases contain 1M total SIFT vectors; 32-tenant cases have 31,250 vectors/tenant and different frozen
head graphs/search work. Do not interpret 1 vs 32 as pure manager overhead.
Direct/managed compares end-to-end entrypoints on a shared frozen graph, not pure dispatch overhead:
SearchStats, result preallocation, and startup/recovery state differ. Managed exceeding direct here
does not establish negative manager overhead or a dispatch optimization.

Each cell is the median of 6 measured 200-query rounds (3 processes, 2 rounds/process).
The range shows all 6 measured QPS rounds; p95 is the median of per-batch p95 values, not a pooled p95.

| Backend | API path | Tenants | Median QPS | QPS range | p95 ms | Recall@5 |
|---|---|---:|---:|---:|---:|---:|
| rocksdb | direct | 1 | 2082.6 | 2048.9–2127.7 | 13.337 | 97.70% |
| rocksdb | managed | 1 | 2059.0 | 1962.7–2136.2 | 13.003 | 97.70% |
| fileio | direct | 1 | 1799.3 | 1628.8–1918.9 | 13.389 | 97.70% |
| fileio | managed | 1 | 1830.4 | 1808.5–1919.0 | 11.688 | 97.70% |
| tikv | direct | 1 | 859.9 | 799.0–872.2 | 24.766 | 97.70% |
| tikv | managed | 1 | 909.7 | 823.5–927.3 | 22.851 | 97.70% |
| rocksdb | direct | 32 | 5572.4 | 5406.3–5770.8 | 9.116 | 99.80% |
| rocksdb | managed | 32 | 6222.6 | 5880.3–6546.0 | 4.628 | 99.80% |
| fileio | direct | 32 | 1956.2 | 1788.6–2057.0 | 12.851 | 99.80% |
| fileio | managed | 32 | 2129.7 | 2115.7–2177.9 | 8.589 | 99.80% |
| tikv | direct | 32 | 1537.8 | 1410.7–1693.0 | 16.022 | 99.80% |
| tikv | managed | 32 | 1671.8 | 1428.7–1859.9 | 16.075 | 99.80% |

Complete rounds and client CPU/I/O/RSS: [results.json](results.json), [summary.csv](summary.csv).
Client process I/O is **not TiKV server I/O**. [resource-accounting.json](resource-accounting.json)
contains separately sampled PD/TiKV cgroup CPU, throttling, I/O, memory around each entire command,
**including restore/load/teardown**, not query-batch-only service cost.

## Matched method and correctness

- Byte-identical historical first 200 SIFT queries (SHA256 `2caf396d4e73c19b7552937fadf72beda841c4f58a1f12d2f4660435501f6676`), UInt8/128D/L2,
  TopK 5, C16. Every process runs primer200→measured200→primer200→measured200.
- Historical ascending atomic query dispatch and timer: create/join all 16 threads **inside** each
  batch timer; no persistent workers, barrier, time window, random requests or extra prefill.
  Query q goes to tenant q%tenant_count. All tenant indexes stay resident.
- Client affinity CPUs 0–15, nice 10, OMP 8, OPENBLAS 1. No global cache clearing, host tuning or unrelated
  process termination. RocksDB 3GiB block cache plus OS cache; FILEIO O_DIRECT/batched Linux AIO without
  application data cache; actual TiKV server 3GiB block cache plus allowed OS cache.
  These are not equal total-memory budgets or a storage-only microbenchmark.
- Direct uses the historical SearchStats argument and preallocated QueryResults. Managed uses its
  ordinary public API, including query allocation/copy and result allocation inside the timed call.
- Offline conversion copied recovery plus only each **published checkpoint** onto dedicated NVMe.
  It did not copy stale working DB state, rebuild ANN graphs, or mutate original fixtures. Each clone
  gets a new 32-byte node identity and consistent format-3/backend metadata. Imported postings were
  read back byte-for-byte before checkpointing.
- 1-tenant fixture: 240,479 postings, 1,204,667,982 logical bytes.
  32-tenant fixture: 242,207 postings, 1,176,701,274 logical bytes.
  Per-posting manifests are identical across all 3 backends within each fixture.
- Verified **28,800 query rows/144,000 answer rows**
  including primers: every API status success; exact IDs/ranks/float-distance bits match across
  all passes, backend adapters, direct/managed paths and repetitions within each tenant count.
  Actual loaded graph/ID-map hashes match, raw latencies recompute every quantile and historical
  float QPS, and recall recomputes from saved exact per-tenant truth using historical ID-or-distance ties.
  Original source file SHA256 values match before/after.
- Parent correctness evidence: [validation/result.json](validation/result.json) and independent live
  multi-region/ASan TiKV evidence [validation/tikv/README.md](validation/tikv/README.md).

## Cluster and reproducibility

Real local PD `127.0.0.1:34991`, TiKV `127.0.0.1:31361`; endpoint, full image digest/version, launch arguments,
mounts, actual cgroup quotas, status/config/regions and metrics are captured before/after:
[cluster-before](raw/cluster-before/cluster.json),[cluster-after](raw/cluster-after/cluster.json),
[TiKV config](configs/tikv.toml). TiKV cap 8 CPUs/12GiB; server block cache 3GiB.
PD cap 2 CPUs/2GiB. Neither container has dedicated pinned cores.
Region count changed 18→361 as fresh isolated
working generations were restored. Cgroup snapshots report no OOM kills.
TiKV nevertheless reached its memory limit: `memory.events:max` increased by 26,173,
ending memory current was 11.32GiB and lifetime peak was
12.00GiB. Fresh-generation ingest, region growth, memory reclaim
and LSM background work can affect these short query batches; this is not a settled fixed-size TiKV
dataset measurement. Limits were not raised and no memory-pressure run was silently discarded.

```sh
# Offline: no original DBs, cluster, or benchmark binary required (Python3+NumPy).
python3 evaluation/2026-11-11-pluggable-postings/analyze.py
(cd evaluation/2026-11-11-pluggable-postings && sha256sum -c artifacts.sha256)
```

Rerunning requires the external frozen fixtures, matching built binary and live isolated cluster.
In a fresh report directory, run `run.py prepare --binary /path/to/postingbackendperf --work-root
/datadisk/sptag-backends-bdc176fc/NEW_DEDICATED_NAME`,then execute
`run.py execute --correctness-build-ready` **only after correctness/build approval**. Existing data/evidence
paths are intentionally not overwritten. Original fixture identifiers are in [configs/source-files.json](configs/source-files.json);
binary/source hashes in [configs/identity.json](configs/identity.json); preserved harness and compile/link
commands in [configs/](configs/); all commands, environment, exit codes
and process accounting in [raw/commands.json](raw/commands.json). The harness source is `Test/posting_backend_perf.cpp`.
Full per-query answers/latencies and batch CPU/I/O are gzip CSVs under [raw/](raw/).

Limitations: shared nonexclusive host; short batches expose scheduling noise; caches are intentionally allowed;
single/32 graphs and direct/managed instrumentation/startup differ; read-only all-resident queries do not measure sustained serving capacity, update
throughput, eviction, remote network deployment, or original private/native performance.
An initial driver startup failed before any conversion/timing because its raw output directory was absent;
the preserved startup-error log is excluded from all measurements. A later cloned TiKV setup correctly
refused to reuse a work namespace before any timed queries. The runner was corrected to sync-write/readback
a fresh 32-byte node identity in every subsequent offline clone using [renew_identity.py](renew_identity.py).
The unchanged-binary campaign resumed in its planned order; failed logs and command records are preserved,
and no failed setup or partial query run contributes to results. Existing successful first-repetition
nodes already had unique identities. This was fixture-preparation correction, not a backend code change.

After acceptance, the parent stopped only the two containers with ownership label
`sptag.run=bdc176fc-backends`; both exited with code 0, without OOM kills.
See [service-shutdown.log](validation/service-shutdown.log). Dedicated data directories and
container configuration remain available; the temporary services are not left consuming resources.
To reuse this exact local test fixture, start `sptag-bdc176fc-pd`, wait for
`http://127.0.0.1:34991/health`, then start `sptag-bdc176fc-tikv` and verify store readiness.
These names/endpoints are specific to this experiment, not general deployment defaults.
