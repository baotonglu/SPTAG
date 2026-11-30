#!/usr/bin/env python3
"""Prepare frozen inputs; execute only after the parent explicitly clears correctness/build readiness."""

import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys
import time
import uuid
from cluster_snapshot import capture, resources

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
SESSION = Path("/home/baotonglu/.copilot/session-state/bdc176fc-dad0-4047-b20e-44617f35d16f/files")
SOURCE = SESSION / "serving-multitenant-20261110"
QUERY_SHA = "2caf396d4e73c19b7552937fadf72beda841c4f58a1f12d2f4660435501f6676"
BACKENDS = ("rocksdb", "fileio", "tikv")


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def digest(path):
    result = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(8 << 20), b""):
            result.update(block)
    return result.hexdigest()


def tree_digest(root):
    return {str(path.relative_to(root)): digest(path)
            for path in sorted(root.rglob("*")) if path.is_file()}


def compress(source, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as incoming, target.open("wb") as file:
        with gzip.GzipFile(filename="", mode="wb", fileobj=file, mtime=0) as outgoing:
            shutil.copyfileobj(incoming, outgoing)


def prepare(args):
    import numpy as np

    config_path = HERE / "configs/campaign.json"
    if config_path.exists():
        raise RuntimeError("Campaign already prepared; do not overwrite evidence")
    inputs = HERE / "inputs"
    inputs.mkdir(parents=True, exist_ok=True)
    query = inputs / "queries-200.u8bin"
    shutil.copyfile(SOURCE / "input/queries-200.u8bin", query)
    assert digest(query) == QUERY_SHA
    source_files = {}
    for count, checkpoint in ((1, 16), (32, 82)):
        shape = f"1m-{count}-equal"
        fixture = SOURCE / "nodes" / shape
        assert (fixture / f"checkpoint-{checkpoint}").is_dir()
        # These checksums identify immutable source files; no DB is ever opened here.
        for directory in ("recovery", f"checkpoint-{checkpoint}"):
            for name, checksum in tree_digest(fixture / directory).items():
                source_files[str(fixture / directory / name)] = checksum
        ids, distances, names = [], [], []
        for q in range(200):
            name = f"tenant-{q % count:03d}"
            path = SOURCE / "fixtures" / shape / f"{name}-truth.npz"
            with np.load(path) as truth:
                ids.append(truth["ids"][q, :5])
                distances.append(truth["distances"][q, :5])
            names.append(name)
            source_files[str(path)] = digest(path)
        np.savez_compressed(inputs / f"truth-{count}.npz", ids=np.asarray(ids),
                            distances=np.asarray(distances), tenants=np.asarray(names))
    save(HERE / "configs/source-files.json", source_files)
    config = {
        "version": 1,
        "run_id": uuid.uuid4().hex,
        "binary": str(Path(args.binary).resolve()),
        "work_root": str(Path(args.work_root).resolve()),
        "pd": args.pd,
        "tikv_address": "127.0.0.1:31361",
        "source": str(SOURCE),
        "query_sha256": QUERY_SHA,
        "query": str(query),
        "backends": list(BACKENDS),
        "tenants": [1, 32],
        "modes": ["direct", "managed"],
        "cpus": sorted(set(range(16)) & os.sched_getaffinity(0)),
        "environment": {"OMP_NUM_THREADS": "8", "OPENBLAS_NUM_THREADS": "1"},
        "nice": 10,
        "cache_bytes": 3 << 30,
        "parent_tikv_limits": {"cpu_max": "800000 100000", "memory_max_bytes": 12 << 30,
                               "server_block_cache_bytes": 3 << 30},
    }
    assert config["cpus"] == list(range(16)), "The matched protocol requires CPUs0-15"
    config["settings"] = [
        {"name": f"{backend}-{mode}-{count}", "backend": backend, "mode": mode, "tenants": count}
        for count in (1, 32) for backend in BACKENDS for mode in ("direct", "managed")
    ]
    base = [setting["name"] for setting in config["settings"]]
    config["orders"] = [base, list(reversed(base)), base[4:] + base[:4]]
    save(config_path, config)
    save(HERE / "method.json", {
        "purpose": "Same frozen published graph/postings; direct backend adapter versus managed 1 or 32 tenants, total1M.",
        "not_native": "Direct means the new shared posting adapter without TenantIndexManager.Search. "
                      "It is NOT original private/native FILEIO or TiKV. New shared FILEIO format differs from native FILEIO.",
        "protocol": {"queries": 200, "input": "first200 original SIFT queries, byte-identical historical input",
                     "top_k": 5, "threads": 16,
                     "passes": ["primer200", "measured200", "primer200", "measured200"],
                     "repetitions": 3, "measured_rounds_per_setting": 6,
                     "scheduling": "atomic ascending query IDs; tenant=query_id%tenant_count; no random requests",
                     "timer": "historical high_resolution_clock; thread creation/join inside timer; "
                              "integer microseconds/1e6f; QPS=200/float_seconds; no barrier or persistent workers",
                     "per_query": "integer microseconds/1000.0f; p50/p95/p99 sorted positions100/190/198",
                     "errors": "All search statuses and result rows checked; exceptions rethrown outside workers"},
        "fixture": {"total_vectors": 1000000, "value_type": "UInt8", "dimension": 128, "metric": "L2",
                    "single": "published checkpoint16 of 1m-1-equal",
                    "multi": "published checkpoint82 of 1m-32-equal;32 disjoint31250-vector partitions",
                    "import": "Copy recovery and published checkpoint only. Never copy mutable work state. "
                              "Offline export namespaced posting KV, import through backend views, "
                              "byte-for-byte Get readback per posting, checkpoint standalone backend image. "
                              "New32-byte identity and consistent format3/backend metadata. No ANN rebuild.",
                    "equivalence": "Identical logical-posting manifest across backends for each tenant count. "
                                   "Single and32 use independently frozen graphs, so single/multi is serving-layout "
                                   "comparison, not manager-overhead isolation. Compare direct/managed within count."},
        "cache": {"rocksdb": "3GiB block cache, OS page cache allowed; no cache disabling",
                  "fileio": "new append-only shared posting adapter;O_DIRECT batched native AIO;no application data cache",
                  "tikv": "new managed RawKV gRPC adapter against real local PD/TiKV cluster; "
                          "server block cache3GiB;server/OS caches allowed;not original native TiKVIO"},
        "storage": "All imported data and runtime DB/output on dedicated /datadisk/sptag-backends-bdc176fc; "
                   "source fixtures only copied/read; no global cache dropping or host tuning.",
        "accounting": "per-batch client CPU/RSS and /proc/self/io sampled outside timed body. "
                      "TiKV process I/O is NOT server/device I/O. Parent cluster limits/config recorded separately. "
                      "Direct uses historical SearchStats argument;manager uses its ordinary SearchIndex path. "
                      "All direct QueryResults preallocated as historical;manager allocation/copy remains inside "
                      "its public API call and timed as part of managed serving.",
        "limitations": ["Shared nonexclusive host;200-query batches expose scheduling noise.",
                        "Equal aggregate vector count does not equal identical search work across1 versus32 graphs.",
                        "Direct/managed instrumentation/preallocation/startup differ;not pure dispatch overhead.",
                        "No claim that shared FILEIO numbers match native FILEIO.",
                        "Current all-resident read-only query comparison;not sustained load or update throughput."],
        "verify": "python3 evaluation/2026-11-11-pluggable-postings/analyze.py",
    })
    print(f"Prepared {config_path}; no backend opened and no timing launched.")


def execute(args):
    if not args.correctness_build_ready:
        raise RuntimeError("Execution requires the parent's explicit correctness/build-ready signal")
    config = json.loads((HERE / "configs/campaign.json").read_text())
    binary = Path(config["binary"])
    assert binary.is_file()
    work = Path(config["work_root"])
    assert work.parent == Path("/datadisk/sptag-backends-bdc176fc")
    work.mkdir(mode=0o700, exist_ok=args.resume)
    (HERE / "raw").mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, **config["environment"])
    records_path = HERE / "raw/commands.json"
    records = json.loads(records_path.read_text()) if args.resume else []

    def command(argv, label):
        logfile = HERE / "raw" / f"{label}.log"
        logfile.parent.mkdir(parents=True, exist_ok=True)
        if logfile.exists():
            assert args.resume
            archived = logfile.with_name(f"{label}.attempt-{len(records)}.log")
            logfile.rename(archived)
            for previous in reversed(records):
                if previous["label"] == label:
                    previous["log"] = str(archived.relative_to(HERE))
                    break
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        start = time.time()
        wrapped = ["nice", "-n", str(config["nice"]), "taskset", "-c",
                   ",".join(map(str, config["cpus"])), *map(str, argv)]
        record = {"label": label, "command": wrapped, "environment": config["environment"],
                  "start_unix": start, "cluster_before": resources(), "log": str(logfile.relative_to(HERE))}
        with logfile.open("xb") as log:
            process = subprocess.run(wrapped, env=env, stdout=log, stderr=subprocess.STDOUT)
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        record.update(returncode=process.returncode, elapsed_seconds=time.time() - start,
                      child_cpu_seconds=after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime,
                      cluster_after=resources())
        records.append(record)
        save(HERE / "raw/commands.json", records)
        if process.returncode:
            raise RuntimeError(f"{label} failed; see {logfile}")

    identity = {"binary_sha256": digest(binary), "harness_sha256": digest(REPO / "Test/posting_backend_perf.cpp"),
                "config": config, "uname": os.uname()._asdict() if hasattr(os.uname(), "_asdict") else list(os.uname())}
    if args.resume:
        previous = json.loads((HERE / "configs/identity.json").read_text())
        assert previous["binary_sha256"] == identity["binary_sha256"]
        assert previous["harness_sha256"] == identity["harness_sha256"]
    else:
        save(HERE / "configs/identity.json", identity)
        with (HERE / "raw/host.txt").open("x") as target:
            subprocess.run(["bash", "-c", "date -u; uname -a; lscpu; free -b; df -B1 /datadisk; "
                            "findmnt /datadisk; ps -eo pid,ni,psr,pcpu,rss,args --sort=-pcpu | head -25"],
                           stdout=target, stderr=subprocess.STDOUT, check=True)
    cluster_config = SESSION / "backend-integration-tikv.toml"
    if cluster_config.exists():
        shutil.copyfile(cluster_config, HERE / "configs/tikv.toml")
    if not args.resume:
        capture(HERE / "raw/cluster-before")
    completed_commands = {record["label"] for record in records if record["returncode"] == 0}
    roots = {}
    for count in config["tenants"]:
        shape = f"1m-{count}-equal"
        for backend in config["backends"]:
            key = f"{backend}-{count}"
            roots[key] = work / ("frozen-" + key)
            prefix = f"sptag/pluggable-{config['run_id']}/{key}/"
            if "import-" + key not in completed_commands:
                command([binary, "convert", Path(config["source"]) / "nodes" / shape, roots[key],
                         backend, config["pd"], prefix], "import-" + key)
            compress(roots[key] / "postings.csv", HERE / "inputs" / f"postings-{key}.csv.gz")
    settings = {setting["name"]: setting for setting in config["settings"]}
    jobs = json.loads((HERE / "raw/jobs.json").read_text()) if args.resume else []
    completed_jobs = {job["label"] for job in jobs}
    for repetition, order in enumerate(config["orders"]):
        for name in order:
            setting = settings[name]
            backend, mode, count = setting["backend"], setting["mode"], setting["tenants"]
            key = f"{backend}-{count}"
            label = f"r{repetition}-{name}"
            if label in completed_jobs:
                continue
            root = roots[key]
            if mode == "managed":
                root = work / ("node-" + label)
                if root.exists():
                    assert args.resume
                    root.rename(root.with_name("failed-" + root.name + "-" + uuid.uuid4().hex[:8]))
                command(["cp", "--reflink=auto", "-a", roots[key], root], "clone-" + label)
                command([sys.executable, HERE / "renew_identity.py", root], "identity-" + label)
            output = work / ("output-" + label)
            if output.exists():
                assert args.resume
                output.rename(output.with_name("failed-" + output.name + "-" + uuid.uuid4().hex[:8]))
            prefix = f"sptag/pluggable-{config['run_id']}/{key}/"
            command([binary, "run", mode, root, config["query"], output, backend, config["pd"], prefix], label)
            for filename in ("batches.csv", "queries.csv", "answers.csv"):
                compress(output / filename, HERE / "raw" / label / (filename + ".gz"))
            # Hash actual loaded graph and ID map outside the timed interval.
            graph_files = {}
            for path in output.rglob("*"):
                if path.is_file() and (path.name in ("tree.bin", "graph.bin", "vectors.bin",
                                                      "SPTAGHeadVectorIDs.bin", "deletes.bin", "indexloader.ini")):
                    graph_files[str(path.relative_to(output))] = digest(path)
            if mode == "managed":
                for path in root.glob("work-*/index-*/**/*"):
                    if path.is_file() and path.name in ("tree.bin", "graph.bin", "vectors.bin",
                                                        "SPTAGHeadVectorIDs.bin", "deletes.bin", "indexloader.ini"):
                        graph_files[str(path.relative_to(root))] = digest(path)
            save(HERE / "raw" / label / "graphs.json", graph_files)
            jobs.append(dict(setting, repetition=repetition, label=label))
            save(HERE / "raw/jobs.json", jobs)
    original = json.loads((HERE / "configs/source-files.json").read_text())
    assert all(digest(Path(path)) == checksum for path, checksum in original.items()), "Source fixture changed"
    save(HERE / "raw/source-unchanged.json", {"verified_files": len(original), "all_sha256_match": True})
    capture(HERE / "raw/cluster-after")
    subprocess.run([sys.executable, HERE / "analyze.py"], check=True, env=env)
    manifest = HERE / "artifacts.sha256"
    manifest.write_text("".join(f"{digest(path)}  {path.relative_to(HERE)}\n"
                                for path in sorted(HERE.rglob("*"))
                                if path.is_file() and path != manifest and "__pycache__" not in path.parts))
    print("Completed and verified; raw data, results and checksum manifest published.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    preparation = commands.add_parser("prepare")
    preparation.add_argument("--binary", default=str(REPO / "Release/postingbackendperf"))
    preparation.add_argument("--work-root", default="/datadisk/sptag-backends-bdc176fc/matched-postings-20261111")
    preparation.add_argument("--pd", default="127.0.0.1:34991")
    execution = commands.add_parser("execute")
    execution.add_argument("--correctness-build-ready", action="store_true")
    execution.add_argument("--resume", action="store_true", help="Resume unchanged binary, preserve all failed attempts")
    args = parser.parse_args()
    (prepare if args.action == "prepare" else execute)(args)


if __name__ == "__main__":
    main()
