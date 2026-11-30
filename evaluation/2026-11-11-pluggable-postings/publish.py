#!/usr/bin/env python3
"""Publish verified tables, bounded cluster accounting, and a complete artifact manifest."""

import csv
import gzip
import hashlib
import json
from pathlib import Path
import statistics
import subprocess
import sys
import shutil

HERE = Path(__file__).resolve().parent


def digest(path):
    result = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(8 << 20), b""):
            result.update(block)
    return result.hexdigest()


def counters(text):
    return {key: int(value) for key, value in (line.split() for line in text.splitlines())}


def io_counters(text):
    total = {}
    for line in text.splitlines():
        for item in line.split()[1:]:
            key, value = item.split("=")
            total[key] = total.get(key, 0) + int(value)
    return total


def main():
    # A previous manifest necessarily predates this publication step.
    manifest = HERE / "artifacts.sha256"
    if manifest.exists():
        manifest.unlink()
    subprocess.run([sys.executable, HERE / "analyze.py"], check=True)
    results = json.loads((HERE / "results.json").read_text())
    config = json.loads((HERE / "configs/campaign.json").read_text())
    identity = json.loads((HERE / "configs/identity.json").read_text())
    harness = HERE.parent.parent / "Test/posting_backend_perf.cpp"
    assert digest(harness) == identity["harness_sha256"], "Harness changed after campaign start"
    assert digest(Path(config["binary"])) == identity["binary_sha256"], "Binary changed during campaign"
    shutil.copyfile(harness, HERE / "configs/posting_backend_perf.cpp")
    build = Path("/home/baotonglu/.copilot/session-state/bdc176fc-dad0-4047-b20e-44617f35d16f/files/backend-integration-build")
    build_commands = subprocess.check_output(
        ["ninja", "-C", str(build), "-t", "commands", "postingbackendperf"], text=True)
    selected = [line for line in build_commands.splitlines() if "posting_backend_perf" in line]
    assert len(selected) == 2, "Expected harness compile/link command"
    (HERE / "configs/build-commands.txt").write_text("\n".join(selected) + "\n")
    commands = json.loads((HERE / "raw/commands.json").read_text())
    planned = [f"r{repetition}-{name}" for repetition, order in enumerate(config["orders"]) for name in order]
    measured_commands = [row for row in commands if row["label"] in planned and row["returncode"] == 0]
    assert [row["label"] for row in measured_commands] == planned
    failures = [row for row in commands if row["returncode"]]
    assert len(failures) == 1 and failures[0]["label"] == "r1-tikv-managed-32"
    failure_log = HERE / failures[0]["log"]
    assert "new work namespace already exists; refusing to overwrite" in failure_log.read_text()
    assert "pass=" not in failure_log.read_text(), "Failed setup must not contribute any timed queries"
    assert len(commands) == 74
    assert json.loads((HERE / "raw/source-unchanged.json").read_text())["all_sha256_match"]
    resources = []
    for command in commands:
        for name, before in command["cluster_before"]["containers"].items():
            after = command["cluster_after"]["containers"][name]
            old_cpu, new_cpu = counters(before["cpu.stat"]), counters(after["cpu.stat"])
            old_io, new_io = io_counters(before["io.stat"]), io_counters(after["io.stat"])
            if name.endswith("tikv"):
                assert before["cpu.max"] == after["cpu.max"] == "800000 100000"
                assert before["memory.max"] == after["memory.max"] == str(12 << 30)
            assert counters(after["memory.events"])["oom_kill"] == 0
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
    (HERE / "resource-accounting.json").write_text(json.dumps(resources, indent=2, sort_keys=True) + "\n")
    imports = {}
    for count in (1, 32):
        with gzip.open(HERE / f"inputs/postings-rocksdb-{count}.csv.gz", "rt") as source:
            rows = list(csv.DictReader(source))
        imports[str(count)] = {"postings": len(rows), "logical_bytes": sum(int(row["bytes"]) for row in rows),
                               "tenants": len({row["tenant"] for row in rows})}
    (HERE / "import-summary.json").write_text(json.dumps(imports, indent=2, sort_keys=True) + "\n")
    with (HERE / "summary.csv").open("w", newline="") as target:
        fields = ["backend", "mode", "tenants", "median_qps", "min_qps", "max_qps", "median_mean_ms",
                  "median_p95_ms", "median_p99_ms", "recall_at5", "median_client_cpu_seconds_per200",
                  "median_client_read_bytes_per200", "max_client_rss_kib"]
        writer = csv.DictWriter(target, fields)
        writer.writeheader()
        for setting in config["settings"]:
            value = results["settings"][setting["name"]]
            writer.writerow(dict(
                backend=setting["backend"], mode=setting["mode"], tenants=setting["tenants"],
                **{field: value[field] for field in fields[3:10]},
                median_client_cpu_seconds_per200=statistics.median(row["cpu_seconds"] for row in value["rounds"]),
                median_client_read_bytes_per200=statistics.median(row["process_read_bytes"] for row in value["rounds"]),
                max_client_rss_kib=max(row["maxrss_kib"] for row in value["rounds"])))
    table = []
    for count in (1, 32):
        for backend in ("rocksdb", "fileio", "tikv"):
            for mode in ("direct", "managed"):
                row = results["settings"][f"{backend}-{mode}-{count}"]
                table.append(f"| {backend} | {mode} | {count} | {row['median_qps']:.1f} | "
                             f"{row['min_qps']:.1f}–{row['max_qps']:.1f} | {row['median_p95_ms']:.3f} | "
                             f"{100 * row['recall_at5']:.2f}% |")
    before = json.loads((HERE / "raw/cluster-before/cluster.json").read_text())
    after = json.loads((HERE / "raw/cluster-after/cluster.json").read_text())
    tikv_before = before["resources"]["containers"]["sptag-bdc176fc-tikv"]
    tikv_after = after["resources"]["containers"]["sptag-bdc176fc-tikv"]
    memory_hits = counters(tikv_after["memory.events"])["max"] - counters(tikv_before["memory.events"])["max"]
    text = f"""# Matched pluggable-posting benchmarks — 2026-11-11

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
{chr(10).join(table)}

Complete rounds and client CPU/I/O/RSS: [results.json](results.json), [summary.csv](summary.csv).
Client process I/O is **not TiKV server I/O**. [resource-accounting.json](resource-accounting.json)
contains separately sampled PD/TiKV cgroup CPU, throttling, I/O, memory around each entire command,
**including restore/load/teardown**, not query-batch-only service cost.

## Matched method and correctness

- Byte-identical historical first 200 SIFT queries (SHA256 `{config['query_sha256']}`), UInt8/128D/L2,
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
- 1-tenant fixture: {imports['1']['postings']:,} postings, {imports['1']['logical_bytes']:,} logical bytes.
  32-tenant fixture: {imports['32']['postings']:,} postings, {imports['32']['logical_bytes']:,} logical bytes.
  Per-posting manifests are identical across all 3 backends within each fixture.
- Verified **{results['verified_query_rows']:,} query rows/{results['verified_answer_rows']:,} answer rows**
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
Region count changed {before['pd']['regions']['count']}→{after['pd']['regions']['count']} as fresh isolated
working generations were restored. Cgroup snapshots report no OOM kills.
TiKV nevertheless reached its memory limit: `memory.events:max` increased by {memory_hits:,},
ending memory current was {int(tikv_after['memory.current']) / (1 << 30):.2f}GiB and lifetime peak was
{int(tikv_after['memory.peak']) / (1 << 30):.2f}GiB. Fresh-generation ingest, region growth, memory reclaim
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
"""
    (HERE / "README.md").write_text(text)
    manifest.write_text("".join(f"{digest(path)}  {path.relative_to(HERE)}\n"
                                for path in sorted(HERE.rglob("*"))
                                if path.is_file() and path != manifest and "__pycache__" not in path.parts))
    subprocess.run([sys.executable, HERE / "analyze.py"], check=True)
    print("Published full tables,cluster accounting,README and final artifact checksums.")


if __name__ == "__main__":
    main()
