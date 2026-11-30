# TiKV failure repair and frozen SIFT10M retest

## Status

The client repair passes the existing **63 tests / 8,878 assertions**, including
actual TiKV checkpoint, concurrent merge, cross-region scan and process-crash
recovery cases. Seven focused fake-PD/TiKV regressions pass **144 assertions**,
also under ASan. See `combined-live-final.log`, `regression-final.log`,
`asan-final.log`, and `ctest-final.log`.

**All four production-path SIFT10M profiles are now complete:** 12 independent
processes, 24 measured rounds, **480,000 successful query rows and 2,400,000
exactly verified answer rows**, including excluded warmups. The strict offline
verifier passes, and before/after frozen-input SHA256 hashes match.
The authoritative status is `validation/summary.json`; the generated per-profile
medians and ranges are in [results.md](results.md).
Read-only diagnostic probes are never included in these totals.
All newly owned benchmark containers and temporary server data were retired;
the four dedicated ports have no listeners.
The [original failed campaign](../2026-11-12-sift10m-all-backends/README.md)
and its raw evidence/checksums are not rewritten.

## Completed SIFT10M comparison

QPS below is the median of six measured full10K rounds per setting.
RocksDB, FILEIO and native TiKV numbers are the previously verified results
from the original report; only the four shared TiKV cells are new repaired-client
runs. This is a combined historical comparison, not a simultaneous paired run
or a single unchanged-binary campaign.

| Path / tenants | RocksDB QPS | FILEIO QPS | TiKV QPS | Recall@5 |
| --- | ---: | ---: | ---: | ---: |
| Original native / 1 | 1939.1 | 1769.9 | 440.8 | 94.958% |
| Shared direct / 1 | 1775.1 | 1870.9 | 595.3 | 94.958% |
| Shared managed / 1 | 1739.2 | 1868.1 | 595.5 | 94.958% |
| Shared direct / 32 | 2858.1 | 2236.4 | 834.1 | 98.790% |
| Shared managed / 32 | 3089.6 | 2239.3 | 889.8 | 98.790% |

Together, the original 11 successful settings and these four repaired settings
cover all 15 requested settings: 45 successful processes, 90 measured rounds,
1,800,000 query rows and 9,000,000 answer rows. Original failed attempts remain
excluded and preserved. The 1-tenant and 32-tenant layouts have different search
work and recall; their throughput difference is not a scaling or overhead
measurement. Native TiKV also performs distributed version-map work, unlike
the shared local-map path; its QPS difference is not a pure tenancy benefit.

## Confirmed failure mechanism

The original native `TiKVIO` applies SPANN's configured 50ms timeout to **each
RPC**, and performs routing and fallback/retries outside that individual RPC
window. The new managed adapter incorrectly converted the same argument into
one **50ms deadline for the entire batch**, including route discovery, queued
region waves and all retries. Its first retry additionally slept 25ms.
Consequently, a recoverable region error or a single slow RPC could consume
the whole operation budget before a useful retry was submitted.

An unchanged-budget reproduction using the preserved real 10M image produced
**74 failed batches**: 16 had region errors and exhausted routing/retry time
without a recorded TiKV data-RPC transport error; 58 had gRPC `DEADLINE_EXCEEDED` and completed only
one attempt. See `unchanged-budget-v2/failure-analysis.json`.
PD lookup failures are not included in that data-RPC transport counter.
This was a retained diagnostic cluster, not a new performance baseline:
its region/data history differs from the original fresh-cluster campaign.
These 74 failures must not be presented as a classification of the original
634 failures, whose old logs did not contain these diagnostics.
An initial controller health-response parsing failure, before starting any
restore/query client, is retained separately under `unchanged-budget`.

The deterministic regressions independently reproduce retry starvation,
unnecessary route eviction on read timeouts, and a batch that fails although
each of its two RPC waves individually meets the configured timeout.
See `regression-before.log` and `regression-wave-budget-before.log`.

## Repair and limits

- Restore native-compatible **per-RPC** timeout semantics for `MultiGet`.
  Keep a separate **10-second hard batch cap**, at most four rounds, and
  at most 16 client-side in-flight RPCs per batch. Deadlines are set when a
  region RPC is submitted, not while it waits for an earlier wave.
- Use 1/2/4ms read retry pauses, rather than consuming 25ms before the
  first retry. Scalar mutation retry/uncertain-outcome fencing is unchanged.
- Do not discard a valid route merely because a read timed out, was
  cancelled, or was resource-limited. Region errors and other transport
  failures still refresh routing/store metadata.
- Reuse immutable, thread-safe PD stubs and store-address discovery.
  Use 16 round-robin store channels with independent local subchannel pools;
  fake-server peer observations verify real connection separation, not just
  the number of stub objects.
- Preserve request-owned RPC buffers and cancellation/CQ draining on every
  return/exception path. The CQ is still per batch; persistent CQ/pump
  optimization has **not** been implemented.

**The configured timeout remains 50ms, but a whole batch/query can now exceed
50ms.** This is an intentional compatibility correction, not a claim that the
previous strict whole-batch 50ms contract is still satisfied.
Successful throughput includes retry time. Native TiKV still differs by having
unbounded fallback retries and distributed version-map work; no result is a
pure manager-overhead or hard-50ms-SLO measurement.

Memory pressure may amplify tail latency, but an OOM/reclaim explanation alone
does not explain or repair the verified client deadline mismatch.
No ANN rebuild, truth change, memory increase, silent error suppression, or
larger configured SPANN latency limit is used.

## Actual 10M validation

`RetainedReadProbe.cpp` is an explicitly read-only diagnosis shim over the
preserved diagnostic import. It uses the unchanged benchmark worker loop but
bypasses generation restore/claim. Its results can check query-client behavior;
they **cannot** certify manager recovery or replace the four production-path
profiles. `strict-pool-probe` and `per-rpc-probe` are excluded from certified
results irrespective of whether they pass.

The strict whole-batch timeout probe still failed **58 batches** despite
the routing/connection improvements. The per-RPC repair probe completed
**40,000 queries with zero failed statuses and 200,000 answers exactly matching
the original ordered IDs/distance bits**, across both warmups and both measured
passes. See `probe-validation.json`. These are query-client checks only;
their throughput is not published as a certified four-profile result.

`rerun.py` uses the real production backend and Manager/direct paths, with
the previous frozen `frozen-tikv-1` and `frozen-tikv-32` inputs. Each profile has
three independent processes; every process executes an excluded full10K warmup,
10K measured queries, another excluded full10K warmup, and 10K measured queries.
The four profiles are direct/managed x 1/32 tenants, total10M, C16/TopK5,
two layers, 4/4/4 and MaxCheck4096. SearchStats remain null.

Each process gets a new exclusively task-owned PD/TiKV cluster with the same
pinned images, TiKV8CPU/12GiB/3GiB cache and PD2CPU/2GiB settings.
The original stability gate requires 12 consecutive quiet five-second
intervals, stable region epochs, low background writes and at least 90 seconds
after restore. Every actual failure is retained; an unchanged failed profile
is not automatically retried to fill the repetition target.

`verify.py` checks all statuses, all ordered IDs/distance bits, exact vector
distances and exhaustive truth, loaded graph/map hashes against the original
local-backend results, timing arithmetic, runtime CPU/environment and completed
physical retirement. It rejects an incomplete final result.
The completed verification covers **480,000 query rows / 2,400,000 answer rows**.

After archiving each successful process, stop and remove only its newly owned
containers and temporary PD/TiKV directories. This physical retirement is
recorded explicitly; it is not misrepresented as a logical `RemoveWork` test.
The regression suite separately covers logical namespace isolation/recovery.
Portable frozen inputs and original failed-cluster data are retained.

Commands are host-specific experiment records, not production deployment tools:

```bash
python3 evaluation/2026-11-12-tikv-repair/rerun.py
python3 evaluation/2026-11-12-tikv-repair/verify.py
```

The script requires an unused rerun root/case names and checks ownership before
stopping/removing anything. It must not be used to overwrite an existing run.

The first production direct/1 process passed all four passes and independent
verification. The initial controller then stopped **before creating the next
cluster**, because a dedicated port was not yet re-bindable; no TiKV query
process failed. Its log is retained as `campaign-controller.log`.
Creation now waits up to 90 seconds for all four dedicated ports without
stopping foreign listeners. `rerun.py --resume` verifies unchanged inputs,
binary/source/query hashes and all completed records, skips those completed
processes, and continues only unattempted cases. It refuses to repeat a failed
query profile or overwrite the original configuration/parity records.
The resumed controller completed all remaining 11 processes successfully;
`campaign-resume-1.log` retains its progress and final strict verification.

`artifact-sha256.json` seals the completed report artifacts, excluding itself
and transient Python bytecode caches.
