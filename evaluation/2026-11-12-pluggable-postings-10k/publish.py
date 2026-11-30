#!/usr/bin/env python3
"""Publish verified full-query results, pressure evidence and checksums."""
import csv
import gzip
import json
from pathlib import Path
import statistics
import subprocess
import sys

from run import HERE, digest, save


def counters(text):
    return {key: int(value) for key, value in (line.split() for line in text.splitlines())}


def io_counters(text):
    result = {}
    for line in text.splitlines():
        for item in line.split()[1:]:
            key, value = item.split("=")
            result[key] = result.get(key, 0) + int(value)
    return result


def main():
    manifest = HERE / "artifacts.sha256"
    if manifest.exists():
        manifest.unlink()
    config = json.loads((HERE / "configs/campaign.json").read_text())
    identity = json.loads((HERE / "configs/identity.json").read_text())
    assert digest(Path(config["binary"])) == identity["binary_sha256"]
    assert digest(HERE / "configs/posting_backend_perf.cpp") == identity["harness_sha256"]
    results = json.loads((HERE / "results.json").read_text())
    commands = json.loads((HERE / "raw/commands.json").read_text())
    resources = []
    for command in commands:
        for name, before in command["cluster_before"]["containers"].items():
            after = command["cluster_after"]["containers"][name]
            old_cpu, new_cpu = counters(before["cpu.stat"]), counters(after["cpu.stat"])
            old_io, new_io = io_counters(before["io.stat"]), io_counters(after["io.stat"])
            if name.endswith("tikv"):
                assert before["cpu.max"] == after["cpu.max"] == "800000 100000"
                assert before["memory.max"] == after["memory.max"] == str(12 << 30)
            resources.append({
                "command": command["label"], "container": name,
                "scope": "whole client process INCLUDING restore/load/teardown;NOT query-batch-only",
                "cpu_seconds": (new_cpu["usage_usec"] - old_cpu["usage_usec"]) / 1e6,
                "throttled_seconds": (new_cpu.get("throttled_usec", 0) - old_cpu.get("throttled_usec", 0)) / 1e6,
                "read_bytes": new_io.get("rbytes", 0) - old_io.get("rbytes", 0),
                "write_bytes": new_io.get("wbytes", 0) - old_io.get("wbytes", 0),
                "memory_current_after_bytes": int(after["memory.current"]),
                "memory_peak_lifetime_bytes": int(after["memory.peak"]),
            })
    save(HERE / "resource-accounting.json", resources)
    fields = ["backend", "mode", "tenants", "median_qps", "min_qps", "max_qps", "median_mean_ms",
              "median_p95_ms", "median_p99_ms", "recall_at5", "median_client_cpu_seconds_per10000",
              "median_client_read_bytes_per10000", "max_client_rss_kib"]
    table = []
    with (HERE / "summary.csv").open("w") as stream:
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        for setting in config["settings"]:
            value = results["settings"][setting["name"]]
            writer.writerow(dict(
                backend=setting["backend"], mode=setting["mode"], tenants=setting["tenants"],
                **{field: value[field] for field in fields[3:10]},
                median_client_cpu_seconds_per10000=statistics.median(r["cpu_seconds"] for r in value["rounds"]),
                median_client_read_bytes_per10000=statistics.median(r["process_read_bytes"] for r in value["rounds"]),
                max_client_rss_kib=max(r["maxrss_kib"] for r in value["rounds"])))
            table.append(f"| {setting['backend']} | {setting['mode']} | {setting['tenants']} | "
                         f"{value['median_qps']:.1f} | {value['min_qps']:.1f}–{value['max_qps']:.1f} | "
                         f"{value['median_p95_ms']:.3f} | {100 * value['recall_at5']:.2f}% |")
    before = json.loads((HERE / "raw/cluster-before/cluster.json").read_text())
    after = json.loads((HERE / "raw/cluster-after/cluster.json").read_text())
    old = before["resources"]["containers"]["sptag-bdc176fc-tikv"]
    new = after["resources"]["containers"]["sptag-bdc176fc-tikv"]
    pressure = {key: counters(new["memory.events"])[key] - counters(old["memory.events"])[key]
                for key in counters(new["memory.events"])}
    per_job = []
    lifecycle = []
    for job in json.loads((HERE / "raw/jobs.json").read_text()):
        directory = HERE / "raw" / job["label"]
        phases = json.loads((directory / "phase-times.json").read_text())
        command = next(row for row in commands if row["label"] == job["label"] and not row["returncode"])
        setup = {}
        for prefix in ("clone-", "identity-"):
            matches = [row for row in commands if row["label"] == prefix + job["label"] and
                       not row["returncode"] and row["start_unix"] < command["start_unix"]]
            setup[prefix[:-1] + "_driver_seconds"] = matches[-1]["elapsed_seconds"] if matches else 0
        with gzip.open(directory / "batches.csv.gz", "rt") as stream:
            batch_rows = list(csv.DictReader(stream))
        lifecycle.append(dict(
            job=job["label"], **setup,
            in_process_restore_load_seconds=phases["restore-ready"] - command["start_unix"],
            excluded_stability_wait_seconds=phases["measurement-go"] - phases["restore-ready"],
            excluded_full_warmup_seconds=sum(int(row["elapsed_us"]) / 1e6 for row in batch_rows if row["phase"] == "primer"),
            measured_seconds=sum(int(row["elapsed_us"]) / 1e6 for row in batch_rows if row["phase"] == "measured"),
            whole_driver_command_seconds=command["elapsed_seconds"],
            scope="Driver wall includes up to5s process-exit polling delay; managed clone/identity are separate commands. "
                  "Direct copy/materialization is inside restore/load. Not cold-start equivalence or pure manager overhead."))
        samples = [json.loads(line) for line in (directory / "server-samples.jsonl").read_text().splitlines()]
        observed = [sample for sample in samples if any(
            phases[f"pass-{p}-start"] <= sample["time"] <= phases[f"pass-{p}-done"] for p in (1, 3))]
        containers = [sample["resources"]["containers"]["sptag-bdc176fc-tikv"] for sample in samples]
        measured_containers = [sample["resources"]["containers"]["sptag-bdc176fc-tikv"] for sample in observed]
        per_job.append({
            "job": job["label"], "backend": job["backend"],
            "whole_job_memory_max_event_delta": counters(containers[-1]["memory.events"])["max"] -
                                                counters(containers[0]["memory.events"])["max"],
            "measured_phase_samples": len(observed),
            "measured_samples_at_least95pct_cap": sum(int(row["memory.current"]) >= 0.95 * (12 << 30)
                                                     for row in measured_containers),
            "max_observed_measured_current_bytes": max((int(row["memory.current"]) for row in measured_containers), default=None),
            "whole_job_max_current_bytes": max(int(row["memory.current"]) for row in containers),
            "whole_job_max_background_metric_sum": max(row["background_total"] for row in samples),
            "scope": "5s observations; samples may miss short phases. Event delta includes restore/wait/query/teardown."})
    save(HERE / "memory-pressure.json", {
        "event_deltas": pressure, "ending_current_bytes": int(new["memory.current"]),
        "lifetime_peak_bytes": int(new["memory.peak"]),
        "regions_before": before["pd"]["regions"]["count"], "regions_after": after["pd"]["regions"]["count"],
        "jobs": per_job})
    save(HERE / "lifecycle-summary.json", lifecycle)
    pressured_tikv = sum(row["backend"] == "tikv" and
                         (row["whole_job_memory_max_event_delta"] > 0 or row["measured_samples_at_least95pct_cap"] > 0)
                         for row in per_job)
    errors = [command for command in commands if command["returncode"]]
    planned = {f"r{rep}-{name}" for rep, order in enumerate(config["orders"]) for name in order}
    failed_processes = [command for command in errors if command["label"] in planned]
    backend_outcomes = {}
    for backend in config["backends"]:
        failed = sum(f"-{backend}-" in row["label"] for row in failed_processes)
        backend_outcomes[backend] = {"complete_processes": 12, "fatal_failed_processes": failed,
                                     "observed_process_completion_fraction": 12 / (12 + failed)}
    save(HERE / "failure-accounting.json", {
        "successful_final_query_processes": 36,
        "failed_final_query_processes": len(failed_processes),
        "all_failed_final_commands": errors,
        "query_process_success_fraction": 36 / (36 + len(failed_processes)),
        "by_backend": backend_outcomes,
        "initial_attempt_excluded_complete_processes": 12,
        "initial_attempt_failed_query_processes": 1,
        "interrupted_nice_guard_warmups": 1,
        "interpretation": "Final medians require complete successful4-pass processes and are conditional throughput. "
                          "Failed process partial output, memory pressure and server metrics remain available; "
                          "not an error-free serving-capacity/availability claim."})
    (HERE / "README.md").write_text(f"""# Full10K pluggable-posting benchmark — 2026-11-12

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
{chr(10).join(table)}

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
Query SHA256: `{config['query_sha256']}`.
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

Region count: {before['pd']['regions']['count']}→{after['pd']['regions']['count']}.
**1M means active vectors in each serving process, not total persisted TiKV database contents.**
Prior-campaign, excluded-attempt and completed-process namespaces are all retained; each safe fresh
identity restores another posting copy. The final campaign therefore starts after the initial
attempt's region/data growth, and cumulative database/region/cache footprint is not held at1M.
Actual store used-size and region evolution are retained in every server sample/cluster snapshot.
TiKV memory.events deltas: `{json.dumps(pressure, sort_keys=True)}`.
Ending memory {int(new['memory.current']) / (1 << 30):.2f}GiB; lifetime peak
{int(new['memory.peak']) / (1 << 30):.2f}GiB. Any memory-limit hits, reclaim, region growth,
background compaction or throttling remain part of the honest observations; no pressured runs were
silently discarded and limits were not raised. **{pressured_tikv}/12 TiKV processes** had observed
whole-process memory-limit events and/or measured-phase samples at≥95% of the12GiB cap; these
memory-pressured results are retained, not presented as an unconstrained TiKV comparison.
Detailed [memory-pressure.json](memory-pressure.json) includes each job's observations.
Server samples every5s retain actual regions, memory/events, throttling, I/O and selected TiKV metrics
through restore, stability wait and every query pass. Phase timestamps and stability gates are in each
raw job directory; complete TiKV metrics/PD state are retained after every restore and campaign ends.
[resource-accounting.json](resource-accounting.json) covers whole commands INCLUDING restore/teardown,
NOT query-only server cost. Client process I/O is NOT server/device I/O.5s samples may straddle phases.

## Correctness, tests and reproducibility

Verified {results['verified_query_rows']:,} query rows and {results['verified_answer_rows']:,} ordered
answer rows including warmups: every status success, exact VID/rank/distance bits identical across
all four passes, three backends, both API paths and three repetitions **within each layout**.
Offline validation recomputes all batch metrics, float arithmetic/percentiles and recall from exported
answers/truth, verifies actual loaded graph parity and posting manifests, and checks all artifacts.
No failed/partial job contributes: {len(errors)} failed benchmark/setup command(s) in commands.json.
Final query-process outcomes: **36 complete / {len(failed_processes)} fatal failed attempts**
(plus the separately preserved interrupted priority-guard warmup).
TiKV specifically: **12 complete / {backend_outcomes['tikv']['fatal_failed_processes']} fatal failed attempts**.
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
ordered VID/distance bits: raw/r*/{{queries,answers,batches}}.csv.gz. External runtime DBs are retained
under {config['work_root']}. Source and frozen immutability evidence is in raw/*unchanged.json.
Owned-container shutdown evidence is raw/cluster-stop.json; data is retained.
Rerun preparation in a NEW report/work directory using prepare10k.py (external frozen inputs required),
start verified owned cluster with cluster_control.py start, then run.py execute --correctness-build-ready.
Never reuse old results/output paths. Existing run.py prepare is legacy200-only; do not use it.

Limitations: shared nonexclusive host; caches intentionally allowed; fixed1M, two independently frozen
layouts, all-resident read-only query throughput, local TiKV network. Not sustained production capacity,
updates/eviction, remote TiKV, original native backend performance, or pure manager overhead.
""")
    manifest.write_text("".join(f"{digest(path)}  {path.relative_to(HERE)}\n"
                                for path in sorted(HERE.rglob("*"))
                                if path.is_file() and path != manifest and "__pycache__" not in path.parts))
    subprocess.run([sys.executable, HERE / "analyze.py"], check=True)


if __name__ == "__main__":
    main()
