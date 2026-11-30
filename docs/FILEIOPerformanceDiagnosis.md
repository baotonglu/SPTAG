# FILEIO performance diagnosis supplement

Status: supplemental measurements completed; **the precise cause of the
previous -8.5% difference is not closed**. No production implementation or
original formal-result artifact was changed.

## What read_bytes means

`/proc/PID/io:read_bytes` counts storage-layer read bytes attributed to that
process. Zero during a measured interval does not mean zero I/O over the
process lifetime: loading/warmup, writes and network traffic are different
quantities. Reads served by application/OS caches need not increase it.

In the original resident single-tenant matrix, RocksDB added zero read bytes
over 2,048 measured operations; FILEIO added approximately 1.96 GB. The latter
uses `O_DIRECT`. The head budget is not an equal total-memory budget:
RocksDB additionally has a 3-GiB backend cache.

## Thread scaling: three fresh-process repeats

Same frozen native/current binaries, SIFT1M, 10,000-query input, five-second
warmup, 15-second measured window, same NVMe device, default file layouts.
Values below are medians, not the previously reported first-repeat values.

| FILEIO path | Workers | QPS | p99 ms | Process CPU cores | Device read IOPS | Device read await ms |
|---|---:|---:|---:|---:|---:|---:|
| Native | 16 | 1,939.1 | 13.31 | 9.47 | 249,996 | 0.66 |
| Native | 32 | 2,201.8 | 21.83 | 13.98 | 283,587 | 1.42 |
| Current | 16 | 1,846.3 | 20.09 | 6.55 | 235,846 | 1.88 |
| Current | 32 | 1,793.3 | 54.30 | 9.04 | 228,979 | 5.33 |

Native gained 13.5%, not 100%. Current did not gain consistently: its
32-worker repeats were 2,213.9 / 1,793.3 / 1,784.7 QPS. The first-repeat
improvement was not representative of the median.

Device busy time was near 100% in all groups, but this alone does not establish
an NVMe saturation ceiling. Native still gained with more workers. Current
showed a much deeper queue and longer waits. Device counters are shared-host
aggregates; process counters and output timing delimit the corresponding
interval with approximately 50-ms sampling resolution.

Both paths read approximately **0.963-0.965 MB per completed query**.
There is no evidence here of a large byte-volume amplification. Current
consumed less process CPU per completed query, so these results do not support
the simple claim that extra manager CPU work explains the deficit.

The original formal medians were native/current 1,941.5 / 1,775.9 QPS
(-8.5%). This supplemental 16-worker comparison was 1,939.1 / 1,846.3
(-4.8%). Neither replaces the other; the magnitude is not a fixed constant.

## Isolated hypotheses: no production changes

All variants below were separate session-only executables using the same core
archive. Original release files and binaries stayed unchanged.

### Smaller submission batch

Native batches pages; current batches postings. A current-only diagnostic
changed its maximum batch from 128 to 32 without changing its layout.

| Diagnostic | Workers | QPS | p99 ms | Device await ms |
|---|---:|---:|---:|---:|
| Batch32 | 16 | 1,804.3 | 20.92 | 0.83 |
| Batch32 | 32 | 1,899.1 | 41.36 | 2.48 |

Smaller batches reduced queue/wait metrics and improved the 32-worker tail,
but did not recover native 16-worker throughput. **Batch size is not a
confirmed complete explanation of the regression.**

### Completion harvesting

Current requests at least one completion per `io_getevents` call. Native asks
for the submitted wave's remaining completions. A diagnostic changed only
current's harvesting minimum.

An initial run appeared close to native, but an interleaved original/variant
A/B did not confirm a stable gain:

| Interleaved 16-worker group | Median QPS | Repeat QPS |
|---|---:|---|
| Current original | 2,001.3 | 2,001.3 / 2,165.7 / 1,834.9 |
| Completion variant | 1,908.9 | 1,908.9 / 1,189.2 / 1,935.9 |

Paired changes were -4.6%, -45.1%, +5.5%. The preliminary positive result
must **not** be presented as a verified cause or a fix.

Each diagnostic variant also passed a 32-worker, 10,000-query correctness
scan: all 50,000 ordered answer rows matched native, and distances matched
the input vectors. This establishes those tested answers, not production
lifecycle safety of either experimental change.

### Same-backend direct/managed control

The initial driver was invalid: the direct adapter places its working postings
under its output directory, which the first attempt located on the system disk.
Those timeout attempts were retained and their known children stopped. The
corrected control placed **both input roots and actual output/working postings
on NVMe**.

The corrected control completed three fresh-process repeats for each mode.
Each process ran four 10,000-query passes, with two measured passes. All
**1,200,000 returned answer rows** matched the exact native reference.

| Same current FILEIO backend/layout | Median of per-process measured-pass means | Measured-pass QPS |
|---|---:|---|
| Managed | 1,685.1 | 2,205.6 / 1,269.1; 1,166.2 / 2,204.0; 2,163.0 / 1,053.6 |
| Direct, bypassing manager/residency setup | 2,206.3 | 2,207.2 / 2,205.5; 2,207.2 / 2,194.0; 2,207.7 / 2,207.3 |

Both modes read exactly **964,678 bytes/query** in every measured pass.
Managed measured CPU was approximately 34-36 seconds per 10,000 queries,
versus approximately 33-34 seconds for direct. Read volume and CPU therefore
do not explain the much larger wall-time variance.

This is stronger evidence that **the native/current physical-layout difference
alone is not a complete explanation**. Something associated with the managed
path or its residency/workspace/allocation setup affects behavior.
Direct and managed do not have identical allocation/workspace setup, so this
does not isolate the cost of the manager lookup or read epoch alone.

The original native/current driver keeps workers alive across its warmup and
measurement. This four-pass control creates fresh workers for each pass; its
percentages must not replace the original -8.5% measurement.

Hardware CPU profiling was unavailable under the current perf-event permissions;
no shared-host permission or kernel setting was changed.

## Why native/current have different version maps and layouts

Native TiKV in the compared configuration stores per-VID version/deletion
metadata remotely. Managed `SetPostingStore` explicitly selects a local
version map. The current design has one SPANN node owner; head/version state
is checkpointed and recovered with the node recovery log and a fresh posting
generation. This is a single-owner recovery choice, not a mathematical
requirement of multi-tenancy and not a claim of multi-node failover support.

Native FILEIO maps a posting to 4-KiB block addresses with a reusable block
pool. Current FILEIO maps `{tenant,index,posting}` to an aligned offset/length,
appends replacements and publishes new immutable generations. Old readers
retain their old file until their I/O drains. This was chosen for shared
namespaces and explicit checkpoint/reader lifetime guarantees.

**Multi-tenancy does not inherently require replacing the native layout.**
Per-tenant native files or a differently engineered shared native allocator
are alternatives, with their own lifecycle/recovery work. The current layout
is an implementation tradeoff and part of the performance difference being
investigated.

The large RocksDB/TiKV current/native deltas are also not isolated manager
gains: RocksDB SST/blob/cache behavior differs; TiKV removes remote version-map
checks from its managed read path.

## Pressure writes, in plain terms

Some half-budget configurations can serve queries but **accept no inserts**.
An insert first reserves space for possible head growth. If even that
reservation exceeds the configured budget, it returns `CapacityExceeded`
before allocating a VID or writing a recovery record.

This is an explicit rejection, not an acknowledged write lost later and not
an operation waiting forever. It protects the budget but provides no write
progress for those configurations.

## Conclusion

The scaling limitation and I/O-wait differences are measured. Large read-byte
amplification is not supported. The two tested single-parameter hypotheses
did not establish a stable complete cause of -8.5%.

The corrected same-layout control found managed-specific variance that is
absent from its direct path. Managed workspace/allocation setup and access
protection must be separated before selecting a fix. Neither "only the layout"
nor "the manager definitely has negligible overhead" is supported.
The current implementation should not be changed on the strength of the
rejected preliminary hypotheses.

Original formal results remain in
[MultiTenantReleaseValidation.md](MultiTenantReleaseValidation.md).
Compact supplemental measurements are in
[`evaluation/2026-11-19-fileio-diagnosis`](../evaluation/2026-11-19-fileio-diagnosis).
Full supplemental logs, per-request timings, device/process samples and
diagnostic source/binaries are retained in the task's local
`fileio-diagnosis-20261119` evidence directory.

### Same resident index: where the slow pass spent its time (2026-11-20)

On `c59000c4`, a diagnostic process held one tenant resident and alternated the
public API and raw `SearchIndex` on that very object. Sixteen persistent workers
each repeated the same 625 queries in the same order. No writers or eviction
ran. A second process used an independently restored direct instance. Every
search returned success and every worker's ordered VID/distance digest matched
across all 16 passes (digest check, not an independent recall calculation).

| Path and pass | Approx. QPS | Worker wall ms/query | Inside `SearchIndex` | AIO completion stage |
|---|---:|---:|---:|---:|
| Public API, pass 2 | 2,139 | 7.436 | 7.434 | 5.518 |
| Same object, raw, pass 3 | 2,139 | 7.422 | 7.421 | 5.488 |
| Public API, pass 7 | 1,292 | 12.290 | 12.287 | 10.397 |
| Independent direct, pass 3 | 2,204 | 7.219 | 7.218 | 5.391 |
| Independent direct, pass 4 | 1,443 | 10.984 | 10.983 | 9.188 |

These are elapsed-time means, not p99s; the timers nest. The completion stage
includes `io_getevents` and processing the returned events. Between public API
passes 2 and 7, submission stayed around 0.46 ms/query and AIO pool acquisition
around 0.0005 ms. Runnable scheduler delay fell from 0.0155 to 0.0126 ms.
Almost the entire 4.85 ms increase occurred in the completion stage, **not in
tenant routing**. The slow direct pass shows that the manager is not necessary
for this symptom. The experiment does not distinguish device service time,
kernel queueing, completion delivery or interference on the shared machine;
nor is the direct adapter the pinned native FILEIO implementation. No production
change or native p99 improvement is claimed from these measurements.

All passes, including cold/slow ones: [worker-level stage timings](../evaluation/2026-11-20-fileio-stages/).

**Uninstrumented release check (`c59000c4`).** With 16 persistent workers,
5 seconds of warmup and a 15-second measurement, the three paired FILEIO runs
gave native **1,954 / 1,953 / 1,949 QPS** and managed **1,852 / 1,919 / 1,889
QPS**. Median QPS was 3.3% lower; the median of the three run-level p99s
increased from **13.08 to 20.15 ms**. All three full 10K accuracy scans matched
their native ordered answers. Thus the tail regression is visible without the
diagnostic timers; isolating the completion wait above is not a fix.
