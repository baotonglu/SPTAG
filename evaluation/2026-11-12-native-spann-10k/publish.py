#!/usr/bin/env python3
"""Publish only after complete measurement, offline verification, and owned-cluster stop."""
import gzip
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile

from build import HERE, REPO, COMMIT, save, sha
from cluster import ROOT, NAMES
from prepare import command
from run import compress


def main():
    result = json.loads((HERE / "results.json").read_text())
    assert result["verified_queries"] == 360000 and result["verified_ranked_answers"] == 1800000
    assert json.loads((HERE / "raw/cluster-stopped.json").read_text())["ports_closed"]
    ancestry = subprocess.run(["git", "merge-base", "--is-ancestor",
                                "95bcb20f48f7864072f9443ec91027875382b722", COMMIT], cwd=REPO)
    assert ancestry.returncode == 0
    absent = subprocess.run(["git", "cat-file", "-e", COMMIT + ":AnnService/inc/Core/SPANN/TenantIndexManager.h"],
                            cwd=REPO, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    assert absent.returncode != 0
    original_hashes = {}
    for path in ("AnnService/inc/Core/SPANN/ExtraTiKVController.h",
                 "AnnService/inc/Core/Common/TiKVVersionMap.h",
                 "AnnService/inc/Core/Common/LocalVersionMap.h",
                 "AnnService/inc/Core/SPANN/ExtraFileController.h"):
        expected = subprocess.check_output(["git", "show", f"{COMMIT}:{path}"], cwd=REPO)
        assert expected == (HERE / "source" / path).read_bytes()
        original_hashes[path] = sha(HERE / "source" / path)
    save(HERE / "configs/source-choice.json", {
        "commit": COMMIT, "pretenant": True, "TenantIndexManager_header_absent": True,
        "95bcb20_16channels_8cq_is_ancestor": True,
        "source_choice": "Last retained validated pretenant report revision; descendant of native TiKV transport optimization. "
                         "The later tenant implementation starts after this revision. No current shared-adapter source linked.",
        "unmodified_native_component_hashes": original_hashes,
        "compatibility": "Exactly compatibility-complete.patch: original baseline null-merge/MultiGet buffer/missing-key "
                         "and CAS compatibility fixes; duplicate io_uring symbol removal; header include ordering/path fix. "
                         "No native TiKV/FileIO/LocalVersionMap/TiKVVersionMap/search-logic modifications.",
        "zstd_submodule": subprocess.check_output(["git", "-C", str(REPO / "ThirdParty/zstd"), "rev-parse", "HEAD"], text=True).strip(),
        "build_dependencies": "System RocksDB, zstd, Boost, TBB, gRPC/protobuf; generated kvproto stubs from exact archived commit."
    })
    (HERE / "binary").mkdir(exist_ok=True)
    compress(HERE / "nativebench", HERE / "binary/nativebench.gz")
    (HERE / "binary/ldd.txt").write_text(subprocess.check_output(["ldd", str(HERE / "nativebench")], text=True))
    with tarfile.open(HERE / "zstd-source.tar.gz", "w:gz") as archive:
        archive.add(HERE / "source/ThirdParty/zstd", arcname="ThirdParty/zstd")
    dependencies = ["g++ --version", "cmake --version", "pkg-config --modversion grpc++ protobuf", "uname -a",
                    "findmnt -T " + str(ROOT) + " -o TARGET,SOURCE,FSTYPE,OPTIONS"]
    environment = {}
    for command in dependencies:
        environment[command] = subprocess.check_output(command.split(), text=True, stderr=subprocess.STDOUT)
    save(HERE / "configs/runtime-environment.json", environment)
    save(HERE / "method.json", {
        "fixture": "Frozen original published 1m-1-equal checkpoint16 and recovery; UInt8 SIFT128D squared L2, "
                   "two posting layers, TopK5, C16, MaxCheck4096, posting/search page limits4. No ANN rebuild.",
        "query": "Full original10000 queries, SHA256 eca755831fc9a8004e14886df48b81109a8ed3bfc6b632509c93c0460a30d552",
        "protocol": "Per process exactly warmup10000/measured10000/warmup10000/measured10000. "
                    "Three independent processes per setting interleaved by configs/campaign.json: six measured passes per row. "
                    "Atomic ascending query IDs,16 newly created workers, no barrier/persistent threads; "
                    "timer includes creation/join, integer microseconds /1e6f, QPS=10000/float seconds; "
                    "preallocated QueryResults; all native calls use SearchStats=null.",
        "environment": "CPUs0-15 and absolute nice10 checked live; OMP_NUM_THREADS8/OPENBLAS_NUM_THREADS1 read back "
                       "from /proc/PID/environ. All mutable fixtures/client output/server data on /datadisk NVMe. "
                       "No cache drops, host tuning, or other agent builds during timing.",
        "cache": {"rocksdb": "Native default3GiB block cache, OS page cache allowed, no blobcache; buffered reads",
                  "fileio": "Native default Linux O_DIRECT+native AIO, no application data cache; original packed mapping",
                  "tikv": "Native16 independent connections/8CQ, server3GiB block cache,8CPU/12GiB TiKV quota, "
                          "same pinned image digests and config as shared campaign, dedicated fresh PD/TiKV cluster"},
        "version_policy": {"rocksdb": "Original local in-memory sparse map",
                           "fileio": "Original local in-memory sparse map",
                           "tikv": "Original local map diagnostic; historical sparse-bounds defect reduces recall; not equivalent work",
                           "tikv-distributed": "Original intended distributed TiKVVersionMap, no local version cache. "
                           "Exact frozen maps imported as two dense1M-key domains; actual live versions preserved "
                           "(0xff), absent entries0xfe, global count1M/layer. Every2M version/deletion key plus count "
                           "read back before and after timing. Uses same single posting namespace as diagnostic."},
        "source_safety": "Original source DBs never opened; only files checksummed then recovery/checkpoint16 copied. "
                         "Shared extraction helper opens task-owned clone and converts namespaced postings to original native "
                         "RocksDBIO private keys. Native packer performs original FileIO readback. Native TiKVIO imports/reads "
                         "all posting bytes exactly. All native fixture hashes unchanged by query campaign.",
        "maintenance": "AsyncMergeInSearch=false, multi-chunk postings=false, recovery=false, no updates. "
                       "FileIO's ordinary destructor rewrites its mapping/blockpool checkpoint; hashes verified unchanged. "
                       "Native read APIs and status handling are otherwise untouched.",
        "errors": "All search API statuses fatal, worker exceptions rethrown, output rows validated, all native warning/error "
                  "log levels fatal to runner (including TiKVVersionMap's swallowed RPC warnings); no harness retries. "
                  "Native client's preexisting internal transport retries retained. Build/preparation failures disclosed.",
        "accounting": "Raw ordered VID/rank/float-distance bits and per-query latencies for every warmup/measured pass; "
                      "batch client CPU/RSS and /proc/self/io, server cgroup CPU/memory/I/O/regions/compaction evidence. "
                      "Client process_write_bytes includes a4KiB pass-start evidence marker written before timer; "
                      "not posting maintenance. Server I/O sampled outside batch timestamps every5s.",
        "stability": "Bounded20min restore gate/30min process deadline. All runs require unchanged full region ID/epoch "
                     "topology, no pending/running flush/compaction/immutable memtables, server writes<8MiB/s across "
                     "four5s intervals; TiKV rows require12intervals and at least90s after load.",
        "comparison": "Reference direct1/managed1 are the new shared posting adapters, not original native. "
                      "Historical shared cluster carried many old namespaces/regions and memory pressure; native uses fresh "
                      "cluster under identical quotas. This is not a paired capacity/optimization or pure manager-overhead "
                      "experiment. Intended distributed TiKV does additional remote version-map work; local diagnostic "
                      "has differing effective search/recall. No32tenant-native interpretation.",
        "verify": "python3 evaluation/2026-11-12-native-spann-10k/analyze.py",
        "reproduce": "build.py; cluster.py create/start; prepare.py; verify.py before; run.py; verify.py after; "
                     "analyze.py; cluster.py stop; publish.py. Default fixed paths refuse existing campaign; "
                     "choose fresh task-owned cluster/data/ports and archive-source/build outputs for reruns."
    })
    rows = result["settings"]
    server_ranges = {}
    for job in json.loads((HERE / "raw/jobs.json").read_text()):
        samples = [json.loads(line) for line in (HERE / "raw" / job["label"] / "server-samples.jsonl").read_text().splitlines()]
        memories = [int(s["containers"][NAMES[1]]["memory.current"]) for s in samples]
        server_ranges[job["label"]] = {
            "region_min": min(s["region_count"] for s in samples),
            "region_max": max(s["region_count"] for s in samples),
            "first_topology_sha256": samples[0]["topology_sha256"],
            "last_topology_sha256": samples[-1]["topology_sha256"],
            "max_memory_bytes": max(memories),
            "memory_events_before": samples[0]["containers"][NAMES[1]]["memory.events"],
            "memory_events_after": samples[-1]["containers"][NAMES[1]]["memory.events"],
            "max_background_total": max(s["background_total"] for s in samples),
        }
    save(HERE / "server-accounting.json", server_ranges)
    table = "\n".join(
        f"| {name} | {r['median_qps']:.1f} | {r['median_p95_ms']:.3f} | {100*r['recall_at5']:.3f}% | "
        f"{r['shared_comparison']['direct']['shared_median_qps']:.1f} | {r['shared_comparison']['managed']['shared_median_qps']:.1f} |"
        for name,r in rows.items())
    (HERE / "README.md").write_text(f"""# Original/native SPANN: full10K, frozen1M, two layers

Verified9 independent main-baseline processes,18 measured passes;360,000 query statuses/latencies and1,800,000 ordered answer rows including excluded warmups.

| Native backend/policy | Median QPS | p95 ms | Recall@5 | Historical shared direct1 QPS | Shared managed1 QPS |
|---|---:|---:|---:|---:|---:|
{table}

Medians use six measured10K passes/row. RocksDB, FILEIO and **intended distributed-map TiKV** have exact VID/order/distance-bit parity with all matching shared single1M paths. `tikv` is a preserved **local-map diagnostic**, not a comparable-capacity baseline: original `IVersionMap::BatchGetVersions` bounds IDs by live-entry Count(), incorrectly excluding valid high global IDs in the sparse upper-layer local map. Its200-query smoke recall is50.6%; full10K fatally produced fewer than five valid results and was not retried. No search fix or weakened truth was applied; partial raw evidence and failure accounting are preserved. Distributed-map TiKV is the meaningful original native row, but has remote version-map work absent from shared/local-map paths.

## Source and protocol

Exact pretenant commit `{COMMIT}`, descendant of native TiKV optimization `95bcb20f48f7864072f9443ec91027875382b722` (16 independent connections/8CQ preserved). `source-original.tar.gz`, `compatibility-complete.patch`, `configs/source-choice.json`, build logs/commands, dependency source, and compressed native binary preserve provenance. Compatibility only: existing baseline RocksDB null-merge/missing-key/buffer/CAS fixes, duplicate io_uring symbol removal, header order/path correction. Original TiKVIO, FileIO and both version-map implementations are unmodified. No current shared adapter is linked, and production/current dirty worktree code and Release binaries were not reset or overwritten.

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
""")
    save(HERE / "resource-accounting.json", {
        "cluster_final": json.loads((HERE / "raw/cluster-final.json").read_text()),
        "native_fixture_disk_usage": {
            b: subprocess.check_output(["du", "-s", "--block-size=1", str(ROOT / b)], text=True).strip()
            for b in ("rocksdb","fileio","tikv","tikv-distributed")},
        "fileio_logical_posting_bytes": (ROOT / "fileio/ssdmapping_0_postings").stat().st_size,
        "ten_million_note": "Logical posting bytes roughly12GiB at10x current1M replication, excluding head graph and "
                           "layout expansion. Native FILEIO4096-byte padding plus preallocation, RocksDB/native extraction "
                           "copies and TiKV raft/WAL/server reserve add substantial space. Reserve roughly100GiB+ "
                           "for isolated native10M preparation, more for full15-setting shared campaign; verify actual "
                           "frozen fixture and available NVMe before next stage. No10M source searched/prepared here."
    })
    for name in ("distributed-versions.csv", "postings-rocksdb.csv", "postings-fileio.csv", "postings-tikv.csv"):
        path = HERE / "inputs" / name
        compress(path, path.with_suffix(path.suffix + ".gz"))
    checksums = {}
    for path in sorted(HERE.rglob("*")):
        relative = path.relative_to(HERE)
        if not path.is_file() or relative.parts[0] in ("source","build","build-scratch","__pycache__"):
            continue
        if path.name in ("artifacts.sha256","nativebench","patch-applied"):
            continue
        checksums[str(relative)] = sha(path)
    (HERE / "artifacts.sha256").write_text("".join(f"{h}  {p}\n" for p,h in checksums.items()))
    print(f"Published {len(checksums)} checksummed artifacts")


if __name__ == "__main__":
    main()
