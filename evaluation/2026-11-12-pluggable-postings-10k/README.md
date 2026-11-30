# Full10K pluggable-posting benchmark — 2026-11-12

## Results

C16, TopK5, original full10K queries; each process runs **warmup10K → measured10K →
warmup10K → measured10K**. Warmups are excluded from aggregates. Three complete successful processes per setting,
six measured rounds; medians and ranges below. p95 is median of six per-round p95s, not pooled.
Raw CSV phase `primer` denotes the full10K warmup; its separately recorded forensic timings are
never included in any measured-pass timer or aggregate.
These throughput medians are conditional on complete successful processes; fatal attempted processes
and their partial measurements are retained and disclosed below, not silently counted as success.

| Backend | API path | Tenants | Median QPS | QPS range | p95 ms | Recall@5 |
|---|---|---:|---:|---:|---:|---:|
| rocksdb | direct | 1 | 2465.8 | 2330.5–2506.4 | 10.306 | 97.80% |
| rocksdb | managed | 1 | 2279.9 | 2251.4–2340.6 | 11.169 | 97.80% |
| fileio | direct | 1 | 2066.0 | 1880.8–2083.0 | 10.234 | 97.80% |
| fileio | managed | 1 | 1816.7 | 1318.2–2037.2 | 12.660 | 97.80% |
| tikv | direct | 1 | 682.1 | 629.6–729.9 | 29.153 | 97.80% |
| tikv | managed | 1 | 709.9 | 649.3–742.4 | 28.493 | 97.80% |
| rocksdb | direct | 32 | 6990.3 | 6958.8–7027.5 | 2.623 | 99.79% |
| rocksdb | managed | 32 | 6675.4 | 6579.8–6734.4 | 2.764 | 99.79% |
| fileio | direct | 32 | 2010.9 | 1991.5–2311.3 | 9.273 | 99.79% |
| fileio | managed | 32 | 2230.0 | 2067.7–2259.0 | 8.210 | 99.79% |
| tikv | direct | 32 | 1739.0 | 1663.7–1777.8 | 11.999 | 99.79% |
| tikv | managed | 32 | 1889.0 | 1788.3–1935.9 | 10.530 | 99.79% |

Complete rounds, p99, CPU, RSS and client I/O: [results.json](results.json), [summary.csv](summary.csv).
results.json also separates round1/round2 median QPS. Full10K cache warming does not establish a
steady backend state: TiKV's query-load region splitting can continue between/within measured rounds,
so round-order differences and the full six-round range matter, not just the headline median.
Table recall uses the historical ID-or-exact-distance tie convention; strict ID-only recall is also
retained for every round/setting in results.json (`strict_id_recall_at5`).

## Comparability and frozen inputs

Direct means the **new shared posting adapter without TenantIndexManager.Search**, NOT the original
private/native backend. Shared FILEIO uses its new O_DIRECT/batched Linux-AIO format; TiKV uses the
existing unoptimized managed RawKV adapter, without connection optimizations.
Both direct and managed call SearchIndex with **null internal SearchStats**. Direct QueryResults are
preallocated outside each timer; managed public API query/result allocation and copying stay inside
each timed query. Restore/load/startup paths also differ; these are end-to-end entrypoint measurements,
**not pure dispatch or manager overhead**. Thread creation/join is inside each pass timer.
Actual excluded clone/identity, in-process restore/load, stability wait and warmup durations are
separately retained in [lifecycle-summary.json](lifecycle-summary.json); QPS excludes all these startup
and warmup phases. Managed fixture cloning is a separate command, while direct materialization is
inside process startup, so cold-start costs are not a pure matched overhead control either.
Manager open restores/replays/saves heads then unloads them; ordinary first-request resident
activation happens inside the **excluded first10K warmup**. Direct heads are already resident before
the gate. All tenant indexes are resident by the first measured pass and stay resident thereafter.

Original published checkpoint16 (1m-1-equal) and checkpoint82 (1m-32-equal), 1M total vectors,
UInt8/128D/squared-L2, were not rebuilt. 32 tenants each contain31,250 vectors with different head graphs
from the single-tenant layout, so 1vs32 is NOT overhead isolation. Original 4/4/4 search budgets and
MaxCheck remain untouched; actual loaded indexloader.ini and graph checksums are retained per job.
Previously verified backend checkpoint images are reused, **not mutable prior work generations**.
All6 frozen fixture directory SHA256 maps and source originals are checked before/after. The old
campaign is untouched. Managed clones receive a fresh random32-byte node identity via sync write and
readback BEFORE manager open; direct TiKV receives a fresh identity. The persisted backend prefix is
retained for metadata compatibility, but new identities prevent all old namespace collisions.
Identical logical posting manifests are retained across backends for each layout.

Original per-tenant truth NPZs were verified to contain **only200 rows**, so exhaustive exact truth was
computed against frozen tenant vector files for all matching10K query/tenant assignments. Saved truth
has shape(10000,5) per layout and matches original exact distances for matching assigned first200
query IDs. Calculation and tie
convention: [prepare10k.py](prepare10k.py), [inputs/truth-generation.json](inputs/truth-generation.json).
Query SHA256: `eca755831fc9a8004e14886df48b81109a8ed3bfc6b632509c93c0460a30d552`.
Query q maps to tenant q%tenant_count, ascending atomic dispatch, all indexes resident.

## Restore separation and resources

All work and backend storage is on /datadisk NVMe. CPUs0–15, nice10, OMP8, OPENBLAS1; no cache drops,
host tuning, ANN rebuild or budget changes. RocksDB3GiB block cache + default OS cache; FILEIO direct
I/O has no application data cache; TiKV block cache3GiB + OS cache. Not equal total-memory budgets.
TiKV cap8CPUs/12GiB, PD2CPUs/2GiB, same owned container data/config as prior campaign.
These are quotas, not dedicated cores; server containers are not cpuset-pinned.

Full backend checkpoint restore and manager recovery complete **before** the harness writes
restore-ready (managed resident activation is deferred to the excluded warmup, as above).
The driver requires
zero running compactions/flushes/pending-compaction bytes/immutable memtables, server cgroup write
rate<8MiB/s and unchanged **full PD region-ID/epoch topology** for consecutive5s intervals:
TiKV12 intervals plus minimum90s after restore; other backends4 intervals. It then releases
measurement-go. Only then do the four query
passes run. Complete excluded10K warming precedes EACH measured10K pass. Stability is a bounded
observational criterion, not proof of no later background work or cold/warm-cache equivalence.

Region count: 661→1030.
**1M means active vectors in each serving process, not total persisted TiKV database contents.**
Prior-campaign, excluded-attempt and completed-process namespaces are all retained; each safe fresh
identity restores another posting copy. The final campaign therefore starts after the initial
attempt's region/data growth, and cumulative database/region/cache footprint is not held at1M.
Actual store used-size and region evolution are retained in every server sample/cluster snapshot.
TiKV memory.events deltas: `{"high": 0, "low": 0, "max": 51670, "oom": 0, "oom_group_kill": 0, "oom_kill": 0, "sock_throttled": 0}`.
Ending memory 11.86GiB; lifetime peak
12.00GiB. Any memory-limit hits, reclaim, region growth,
background compaction or throttling remain part of the honest observations; no pressured runs were
silently discarded and limits were not raised. **12/12 TiKV processes** had observed
whole-process memory-limit events and/or measured-phase samples at≥95% of the12GiB cap; these
memory-pressured results are retained, not presented as an unconstrained TiKV comparison.
Detailed [memory-pressure.json](memory-pressure.json) includes each job's observations.
Server samples every5s retain actual regions, memory/events, throttling, I/O and selected TiKV metrics
through restore, stability wait and every query pass. Phase timestamps and stability gates are in each
raw job directory; complete TiKV metrics/PD state are retained after every restore and campaign ends.
[resource-accounting.json](resource-accounting.json) covers whole commands INCLUDING restore/teardown,
NOT query-only server cost. Client process I/O is NOT server/device I/O.5s samples may straddle phases.

## Correctness, tests and reproducibility

Verified 1,440,000 query rows and 7,200,000 ordered
answer rows including warmups: every status success, exact VID/rank/distance bits identical across
all four passes, three backends, both API paths and three repetitions **within each layout**.
Offline validation recomputes all batch metrics, float arithmetic/percentiles and recall from exported
answers/truth, verifies actual loaded graph parity and posting manifests, and checks all artifacts.
No failed/partial job contributes: 3 failed benchmark/setup command(s) in commands.json.
Final query-process outcomes: **36 complete / 3 fatal failed attempts**
(plus the separately preserved interrupted priority-guard warmup).
TiKV specifically: **12 complete / 3 fatal failed attempts**.
See [failure-accounting.json](failure-accounting.json), not just the successful throughput table.
The stronger idle gate cannot prevent **query-load-driven** TiKV auto-splitting. A subsequent
r0-tikv-direct-1 attempt passed the full90s+/unchanged-topology gate and its complete first10K warmup,
but then failed fatally in the first measured pass as TiKV's load-based split controller changed
regions687→692→700. This separate failure and partial raw outputs are retained under raw/failed-*,
with server evidence in raw/failure-r0-tikv-direct-1/. No failed public-API status was ignored or
retried by the harness inside a timed query/pass; the adapter's existing four batch attempts remain
unchanged and included in query latency. Any failed whole process is restarted from an immutable fixture with a fresh identity;
all command attempts remain in resource-accounting.json/commands.json. Thus these are **conditional
successful-run throughput**, not an error-free availability or settled fixed-region capacity claim.
Complete successful processes have every query/answer exported. In a failed pass, ordered CSV export
stops at the first failing status (or before export on a worker exception); only available partial
rows/prior complete passes survive. These failure counts describe processes, not per-query availability.
The same fatal retry-exhaustion/DiskIOFail also occurred in r2-tikv-direct-1's first measured pass,
after its complete first10K warmup; its separate server/error/partial-output evidence is retained too.
It also occurred in r2-tikv-direct-32's first excluded warmup, after a topology-stable gate;
no measured pass started in that attempt. Its partial output and server split/error evidence are
retained under raw/failed-r2-tikv-direct-32-* and raw/failure-r2-tikv-direct-32/.
One resume launcher used unsupported `taskset -c0-15` syntax and failed before starting the driver
or any benchmark process (campaign-resume-3.log); the corrected launcher uses `taskset -c 0-15`.
An **entire initial attempt** (12 completed processes/24 measured rounds plus one fatal warmup)
is preserved in [initial-attempt/](initial-attempt/), including all successful answers/latencies,
partial failed output, command records, memory pressure and server metrics. Its compaction-only20s
gate missed delayed post-import region splitting; r1-tikv-managed-32's first warmup returned fatal
DiskIOFail(32), with `RawBatchGet exhausted batch retries/deadline`. Containers remained Up, no OOM.
Region growth was also observed during initial successful measured passes. Therefore **all12 initial
processes, regardless of backend, speed or memory pressure, were uniformly excluded** and the complete
36-process campaign restarted in a new work root under the stronger topology-aware settling protocol.
This is not selective removal of slow/pressured results. Initial pressure/error evidence and data
remain intact. No adapter code, retry/deadline/search budget, resource limit or connection optimization
was changed. Final memory-pressured successful runs remain in the table.
The restart's first process was also interrupted during its initial incomplete warmup, before any
measured pass, when runtime inspection caught inherited nice10 plus relative nice+10 compounding to19.
The driver now targets absolute nice10 and asserts actual nice/CPU affinity before every query gate;
all interrupted logs/output remain under raw/failed-* and raw/interrupted-priority-guard.json.
Focused harness input/error/statistics tests and real FILEIO/TiKV manager-isolation regressions passed
(logs in validation/). An initial live-test selector matched no cases; corrected selector passed both
cases, before timing. A Python syntax typo was caught/fixed before cluster start/timing.
Original63-case prior integration suite is not rerun wholesale for this harness-only change.
After all36 timed processes completed, the first offline verifier was deliberately stopped:
it repeatedly decompressed whole truth NPZ arrays inside each per-query recall iteration.
Only offline analysis was changed to cache those same arrays; benchmark binary/protocol stayed frozen.
The original verifier and interruption evidence are retained in validation/analyze-before-npz-cache.py
and validation/offline-cache-fix.json. The corrected verifier checks all36 complete raw traces.
Initial NumPy/reference-BLAS exhaustive truth preparation was stopped after about14min with no
completed layout and before any benchmark timing. It was replaced by the saved exhaustive AVX2
integer/OpenMP8 truth helper (no ANN approximation); independent random/extreme/tie cases matched
NumPy exactly, and matching assigned first200 frozen truth distances matched for every tenant.
See validation/truth-*.

```sh
# Offline, no external fixtures/binary/cluster required; Python3 + NumPy.
python3 evaluation/2026-11-12-pluggable-postings-10k/analyze.py
(cd evaluation/2026-11-12-pluggable-postings-10k && sha256sum -c artifacts.sha256)
```

Actual binary SHA, harness/source snapshot and compile/link commands: configs/. Client/server
environment, quotas/images/configs, executed commands and errors: raw/. Raw per-query latencies and
ordered VID/distance bits: raw/r*/{queries,answers,batches}.csv.gz. External runtime DBs are retained
under /datadisk/sptag-backends-bdc176fc/full10k-20261112-settled. Source and frozen immutability evidence is in raw/*unchanged.json.
Owned-container shutdown evidence is raw/cluster-stop.json; data is retained.
Rerun preparation in a NEW report/work directory using prepare10k.py (external frozen inputs required),
start verified owned cluster with cluster_control.py start, then run.py execute --correctness-build-ready.
Never reuse old results/output paths. Existing run.py prepare is legacy200-only; do not use it.

Limitations: shared nonexclusive host; caches intentionally allowed; fixed1M, two independently frozen
layouts, all-resident read-only query throughput, local TiKV network. Not sustained production capacity,
updates/eviction, remote TiKV, original native backend performance, or pure manager overhead.
