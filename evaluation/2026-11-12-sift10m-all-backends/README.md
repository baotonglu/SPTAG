# SIFT10M 15-setting campaign — incomplete

**11/15 settings complete; 33/45 query processes and 66/90 measured
full10K rounds verified.** Query processes were attempted for
15/15 settings. Missing/failed settings have **no
certified QPS or recall**. This is not a successful ALL15 result.

| Setting | Status / verified rounds | Median QPS | Range | Recall@5 | p99 ms |
|---|---|---:|---:|---:|---:|
| native-rocksdb-1 | complete 6/6 | 1939.1 | 1931.1–2090.9 | 94.958% | 14.19 |
| native-fileio-1 | complete 6/6 | 1769.9 | 1717.5–1775.7 | 94.958% | 14.80 |
| native-tikv-1 | complete 6/6 | 440.8 | 387.0–448.4 | 94.958% | 45.28 |
| rocksdb-direct-1 | complete 6/6 | 1775.1 | 1718.1–1812.7 | 94.958% | 14.91 |
| rocksdb-managed-1 | complete 6/6 | 1739.2 | 1727.8–1795.1 | 94.958% | 15.42 |
| fileio-direct-1 | complete 6/6 | 1870.9 | 1836.5–1910.1 | 94.958% | 15.30 |
| fileio-managed-1 | complete 6/6 | 1868.1 | 1828.0–1935.1 | 94.958% | 13.59 |
| tikv-direct-1 | **failed 0/6** | N/A | N/A | N/A | N/A |
| tikv-managed-1 | **failed 0/6** | N/A | N/A | N/A | N/A |
| rocksdb-direct-32 | complete 6/6 | 2858.1 | 2819.2–2895.5 | 98.790% | 11.91 |
| rocksdb-managed-32 | complete 6/6 | 3089.6 | 3043.9–3116.8 | 98.790% | 6.65 |
| fileio-direct-32 | complete 6/6 | 2236.4 | 2164.9–2249.7 | 98.790% | 9.10 |
| fileio-managed-32 | complete 6/6 | 2239.3 | 2177.6–2250.7 | 98.790% | 9.11 |
| tikv-direct-32 | **failed 0/6** | N/A | N/A | N/A | N/A |
| tikv-managed-32 | **failed 0/6** | N/A | N/A | N/A | N/A |

## Fatal attempts and fixed limits

- `r0-tikv-direct-1`: fatal warmup, process exit 1, SPTAG statuses [32]; regions 252→252, 0 observed post-go topology changes; TiKV memory at go 11.722 GiB, last 11.999 GiB, memory.max events +6595, OOM kills +0.
- `r0-tikv-direct-32`: fatal warmup, process exit 1, SPTAG statuses [32]; regions 248→248, 0 observed post-go topology changes; TiKV memory at go 11.825 GiB, last 11.999 GiB, memory.max events +5861, OOM kills +0.
- `r0-tikv-managed-1`: fatal warmup, process exit 1, SPTAG statuses [32]; regions 252→252, 0 observed post-go topology changes; TiKV memory at go 11.706 GiB, last 11.998 GiB, memory.max events +6289, OOM kills +0.
- `r0-tikv-managed-32`: fatal warmup, process exit 1, SPTAG statuses [32]; regions 247→247, 0 observed post-go topology changes; TiKV memory at go 11.827 GiB, last 11.999 GiB, memory.max events +5837, OOM kills +0.

Failures are retained, not averaged away or silently rerun. Independent untried
managed/direct settings were attempted separately after a layout-stage failure;
`raw/independent-setting-decisions.json` records actual execution/skips.
Remaining originally planned repetitions were each attempted at most once;
no failed process label was rerun and no extra process beyond the planned45
was substituted for a failed one.
After a fatal profile failure, its remaining planned repetitions are explicitly
blocked rather than repeatedly restoring the same failing configuration.
The shared TiKV client retains its original four attempts and configured50ms
MultiGet budget. No production client fix, deadline/retry change, extra priming
pass or increased memory budget was used to obtain results. Reclaim pressure is
an observation, not proof of the precise transport failure cause. See
`validation/failed-query-evidence.json`, `failure-accounting.json`, raw client
logs, server request/error counters and region-epoch samples.
The original native TiKV setting completed under the same server cap; shared
client failures do not establish that the server cannot hold the10M fixture.

The original harness checks status before serializing that query: its failed
passes can retain only a successful CSV prefix, **not all worker statuses/answers**.
For remaining planned processes, isolated error-evidence drivers serialize all
existing status/result buffers after the timed interval, before fatal validation.
Attempted/buffer-slot flags distinguish unattempted queries or missing results;
raw failed/default buffers are not valid answers. Timed worker source and core
libraries are unchanged, verified in `configs/error-evidence-variants.json`.
No production client change. All incomplete/failed rows are excluded from metrics.
Full input queries, retained original failed outputs and all available raw
CSV/log/resource evidence remain available; no failed answers were fabricated.

## Protocol and verified scope

- Real first10M SIFT UInt8/128D, squared-L2, TopK5, C16, TWO posting layers,
 4/4/4, MaxCheck4096, SearchInternalResultNum64.32 contiguous312500-vector
 partitions total10M, not10M per tenant; query tenant=q%32. Current managed
 defaults, **not** historical10M/MaxCheck8192 full11-09 reproduction.
- Three processes × two measured passes per complete setting, each measured
 pass immediately preceded by a separate excluded full10K warmup. Stats null
 for all query APIs; direct preallocation outside timing vs manager
 allocation/copy inside. End-to-end in-process APIs, not pure manager overhead
 or network-service latency.1vs32 changes search work, not a scaling claim.
- **1,320,000 query rows / 6,600,000
 answer rows** fully checked in completed processes, including warmups:
 exact ordered VID/rank/float-distance bits match within each layout across
 passes/repetitions/paths/backends. Native1/shared1 parity applies to completed
 processes only. Actual vector distances, membership, loaded graphs and BOTH
 local version layers checked. Failed settings have no corresponding parity claim.
- Full assigned-query exhaustive AVX2 integer truth for both layouts plus
 independent NumPy fullscans. Recall uses distance-multiset intersection for
 ties; strict VID recall and every individual measured round are retained in
 `results.json`/`summary.csv`.
- One frozen graph/posting set per layout, no backend-specific ANN rebuilding.
 Complete available import/readback manifests must match exactly; unavailable
 verification is explicitly marked. Native is actual archived pre-tenant
 539f6a60 code, not the shared adapter. Native TiKV uses intended
 DistributedVersionMap=true and16connections/8CQ, adding remote version work
 versus shared local maps. Import/post-query dense version verification is
 reported separately, never assumed from a query failure. No defective native
 local-map diagnostic was repeated.
- Excluded native preparation readback used one original RocksDBIO after a
 competing-reader/writer helper race;  Original native query binary retained unchanged. Native
 FILEIO's identical sparse-mapping rewrite allocated an extra4KiB outside
 timing, while logical sizes/content hashes remained equal. Both recoveries
 and original failures are retained under `validation/`.
- Shared24vCPU/216GiB host; client CPUs0–15, absolute nice10, OMP8/BLAS1 live
 checked. RocksDB3GiB cache+OS cache; FILEIO O_DIRECT/no app data cache.
 TiKV8CPU/12GiB hardcap/3GiB cache; PD2CPU/2GiB,replica1. No host tuning,
 cacheflush or unrelated service changes. Client perbatch CPU/RSS/I/O and
 server cgroup resources are separate;5s sampling is not exact perpass device I/O.
 A late-added owned-client `/proc` observer covers remaining managed attempts,
 including failed cases without batch CSVs; HWM/CPU/I/O counters and coverage
 gaps are explicit in `validation/failed-query-evidence.json`. Initial failed
 direct attempts have no completed client resource batch, not invented zeros.
- TiKV recovery/compaction/flush/pending/immutable metrics and region topology
 stable for12×5s and at least90s after load before full warmup. Fresh dedicated
 stores prevent cumulative namespaces. Known failed generations receive only
 ownership-checked scoped retirement plus repeated empty readback; see
 `validation/failed-generation-retirement.json`. Portable immutable images
 retained. Reopened cleanup/readback lifecycles have separate resource/RPC
 epochs, not reset counters presented as query totals.
- All 7 exact owned cluster cases stopped and ports closed,
 verified before publication. Shared-host short full10K results are not
 production capacity.

## Reproduction / evidence

`build.py`, `prepare.py`, `run.py` retain the original strict protocol.
`resume_independent.py <finished-controller-pid>` tries untried independent
settings and completes repetitions only while the profile remains successful;
failed profiles are blocked, never rerun. `recover_evidence.py` preserves failed markers;
 `cleanup_failed.py` only retires registered unused scopes / verifies native
 data. `analyze.py` remains strict by default and rejects incomplete campaigns;
 `analyze.py --allow-incomplete` explicitly verifies successful processes only.
`publish_incomplete.py` publishes this incomplete outcome.

Use fresh roots/names/ports for independent reruns; never overwrite existing
raw evidence. `artifacts.sha256` covers retained scripts, sources, configs,
inputs/manifests, raw records and offline analysis (live `campaign.log`,
pycache and build-scratch excluded). Large fixtures, original failed outputs,
real inputs and partitions remain at `/datadisk/sptag-backends-bdc176fc/sift10m-all-20261112`. No old campaign fixtures deleted.
