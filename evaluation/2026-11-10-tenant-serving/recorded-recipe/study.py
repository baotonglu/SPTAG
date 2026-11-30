#!/usr/bin/env python3
"""Serial, resumable execution of the approved client and multi-tenant study."""

import contextlib
import csv
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import struct
import subprocess
import sys
import time

os.environ["OPENBLAS_NUM_THREADS"] = "1"
os.environ["OMP_NUM_THREADS"] = "8"
import numpy as np

ROOT = Path(__file__).resolve().parent
REPO = Path("/home/baotonglu/SPTAG")
OLD = ROOT.parent / "sift1m-matched-20261110"
sys.path.insert(0, str(REPO / "Test"))
import sift_benchmark as sift

BIN = ROOT / "bin/servingperf"
QUERIES = ROOT / "input/query.public.10K.u8bin"
ACCURACY = ROOT / "input/queries-200.u8bin"
TRACE = ROOT / "input/query-trace.i32"
ENV = dict(os.environ, TENANT_PERF_CONFIG=str(ROOT / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
           TENANT_PERF_RESIDENT_BYTES="0", TENANT_PERF_TRACE=str(TRACE))
CPUS = sorted(os.sched_getaffinity(0))[:16]
os.sched_setaffinity(0, CPUS)
os.nice(10)


def save(path, value):
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, indent=2) + "\n")
    temp.replace(path)


def execute(name, command, timeout=3600, raw=False, trace=True):
    directory = ROOT / "jobs" / name
    directory.mkdir(parents=True, exist_ok=True)
    record_path = directory / "record.json"
    if record_path.exists():
        record = json.loads(record_path.read_text())
        if record.get("exit_code") == 0:
            assert record["command"] == list(map(str, command))
            return directory
        raise RuntimeError(f"Unsuccessful prior job retained: {directory}; use a distinct retry name")
    env = dict(ENV)
    if not trace:
        env.pop("TENANT_PERF_TRACE", None)
    if raw:
        env["TENANT_PERF_RAW"] = str(directory / "requests.csv")
    record = {"name": name, "command": list(map(str, command)), "cpu_affinity": CPUS,
              "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "environment": {k: v for k, v in env.items() if k.startswith("TENANT_") or k in
                              ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS")}}
    save(record_path, record)
    print("START", name, flush=True)
    start = time.monotonic()
    wrapped = ["timeout", "--signal=TERM", "--kill-after=30s", str(timeout) + "s",
               "/usr/bin/time", "-v", "-o", str(directory / "resources.txt"), *map(str, command)]
    with (directory / "stdout.log").open("x") as log:
        result = subprocess.run(wrapped, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
    record.update(exit_code=result.returncode, wall_s=time.monotonic() - start)
    save(record_path, record)
    if result.returncode:
        raise RuntimeError(f"{name} exited {result.returncode}; see {directory}")
    print("DONE ", name, f"{record['wall_s']:.2f}s", flush=True)
    return directory


def result_path(name):
    return ROOT / "jobs" / name / "results.csv"


def stats(pid):
    text = Path(f"/proc/{pid}/stat").read_text()
    fields = text[text.rfind(")") + 2:].split()
    status = Path(f"/proc/{pid}/status").read_text().splitlines()
    return {"cpu_s": (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"),
            **{line.split(":")[0] + "_kib": int(line.split()[1])
               for line in status if line.startswith(("VmRSS:", "VmHWM:"))}}


@contextlib.contextmanager
def server(node, label):
    directory = ROOT / "servers" / label
    directory.mkdir(parents=True, exist_ok=True)
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    config = directory / "server.ini"
    config.write_text(f"[Service]\nListenAddr=127.0.0.1\nListenPort={port}\nThreadNumber=16\n"
                      f"SocketThreadNumber=2\n[MultiTenant]\nRoot={node}\nMaxTenants=128\n"
                      "MaxResidentTenants=1\nCacheBytes=3221225472\nMaxResidentBytes=0\n"
                      "[QueryConfig]\nDefaultMaxResultNumber=5\n")
    command = [str(ROOT / "bin/server"), "-m", "socket", "-c", str(config)]
    record = {"command": command, "config": config.read_text(), "cpu_affinity": CPUS}
    with (directory / "server.log").open("x") as log:
        process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=ENV,
                                   start_new_session=True)
        record["pid"] = process.pid
        save(directory / "record.json", record)
        try:
            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"Server failed: {directory}")
                listeners = [line.split() for line in Path("/proc/net/tcp").read_text().splitlines()[1:]]
                if any(fields[3] == "0A" and int(fields[1].split(":")[1], 16) == port
                       for fields in listeners):
                    break
                time.sleep(.1)
            else:
                raise RuntimeError(f"Server startup timeout: {directory}")
            record["before_client"] = stats(process.pid)
            started = time.monotonic()
            yield f"127.0.0.1:{port}"
            record["after_client"] = stats(process.pid)
            record["client_wall_s"] = time.monotonic() - started
            record["cpu_cores_over_client_wall"] = (
                record["after_client"]["cpu_s"] - record["before_client"]["cpu_s"]) / record["client_wall_s"]
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=90)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            record["exit_code"] = process.returncode
            save(directory / "record.json", record)


def accuracy(name, mode, node, names):
    execute(name, [BIN, "accuracy", mode, node, ACCURACY, result_path(name), len(names), *names])


def query(name, mode, node, names, threads=16, slots=None, mix="uniform", seconds=30, warmup=5, trace=True):
    return execute(name, [BIN, "query", mode, node, QUERIES, result_path(name),
                          slots or len(names), threads, seconds, warmup, mix, *names], raw=True, trace=trace)


def python_call(name, command, endpoint, tenant, threads=16, seconds=30, warmup=5):
    args = [sys.executable, ROOT / "python_client.py", command, endpoint,
            ACCURACY if command == "accuracy" else QUERIES, result_path(name), tenant]
    if command != "accuracy":
        args += [threads, seconds, warmup]
    return execute(name, args, raw=command != "accuracy")


def validate(path, partitions):
    queries = sift.read_vectors(np, ACCURACY)
    grouped = {p["name"]: [[] for _ in range(200)] for p in partitions}
    with path.open() as stream:
        for row in csv.DictReader(stream):
            name, q, rank = row["tenant"], int(row["query"]), int(row["rank"])
            assert name in grouped and 0 <= q < 200
            assert rank == len(grouped[name][q])
            grouped[name][q].append((int(row["id"]), float(row["distance"])))
    output = {}
    for partition in partitions:
        name = partition["name"]
        base = sift.read_vectors(np, Path(partition["vectors"]))
        mapping = np.load(partition["vid_map"]) if "vid_map" in partition else np.arange(len(base))
        expected = np.load(partition["truth"])
        strict = tolerant = 0
        for q, found in enumerate(grouped[name]):
            assert len(found) == 5
            ids = [vid for vid, _ in found]
            assert len(set(ids)) == 5 and all(0 <= vid < len(base) for vid in ids)
            source_ids = [int(mapping[vid]) for vid in ids]
            for source, (_, distance) in zip(source_ids, found):
                delta = base[source].astype(np.int32) - queries[q].astype(np.int32)
                assert distance == int(delta @ delta), (name, q, source, distance)
            strict += len(set(source_ids) & set(expected["ids"][q].tolist()))
            unused = set(range(5))
            for tid, distance in zip(expected["ids"][q], expected["distances"][q]):
                for rank in sorted(unused):
                    rid, rd = found[rank]
                    if mapping[rid] == tid or abs(rd - distance) < 1e-4 * (abs(distance) + 1e-4):
                        unused.remove(rank)
                        tolerant += 1
                        break
        output[name] = {"queries": 200, "results": 1000, "strict_recall": strict / 1000,
                        "tolerant_recall": tolerant / 1000}
    save(path.parent / "verified.json", output)
    return output


def setup():
    if not TRACE.exists():
        trace = np.stack([np.random.default_rng(20261110 + t).permutation(10000).astype("<i4")
                          for t in range(16)])
        with TRACE.open("xb") as stream:
            stream.write(struct.pack("<ii", *trace.shape))
            trace.tofile(stream)
    source = OLD / "tenant-3/node"
    destination = ROOT / "client-node"
    if not destination.exists():
        shutil.copytree(source, destination)
    mapping = np.arange(1000000, dtype=np.int32)
    with (OLD / "tenant-3/results/id-map.csv").open() as stream:
        for row in csv.DictReader(stream):
            mapping[int(row["assigned_id"])] = int(row["input_id"])
    if not (ROOT / "client-vid-map.npy").exists():
        np.save(ROOT / "client-vid-map.npy", mapping)
    save(ROOT / "method.json", {
        "cpu_affinity": CPUS, "warmup_s": 5, "measured_s": 30, "repetitions": 3,
        "queries": 10000, "accuracy_queries_per_tenant": 200, "query_trace_sha256": sift.checksum(TRACE),
        "source_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
        "client_fixture_source": str(source), "client_fixture_ack_mapping": str(OLD / "tenant-3/results/id-map.csv"),
        "builds_per_multi_fixture": 1, "cache_bytes_node_total": 3221225472,
        "server_worker_threads": 16, "server_socket_threads": 2,
        "transport": "Persistent shared C++ AnnClient; Python calls the same AnnClient through SWIG; loopback TCP",
        "resource_budget": "Same 16 allowed logical CPUs for in-process, or client plus server combined; nice 10",
        "excluded": "No writes/checkpoint/manual compaction in measured windows; startup and connection excluded",
        "caveats": ["Closed-loop fixed concurrency, no coordinated-omission correction",
                    "Shared host, warm OS page cache, no fixed ANN build RNG seed",
                    "Server CPU sampled over complete client process wall time, including warmup and timing dump",
                    "Per-tenant first-200 exact recall, not full-10K exact recall",
                    "Repeated serving of fixed fixtures, not three independent graph builds"]})


def smoke():
    if (ROOT / "smoke-passed.json").exists():
        return
    tiny = ROOT / "input/smoke.u8bin"
    if not tiny.exists():
        sift.write_vectors(tiny, sift.read_vectors(np, ROOT / "input/sift-first-4m.u8bin")[:256])
    prefix = "smoke-v2-"
    node = ROOT / "smoke-node-v2"
    execute(prefix + "build", [BIN, "build", "tenant", node, tiny, 256, "only"])
    accuracy(prefix + "accuracy-tenant", "tenant", node, ["only"])
    accuracy(prefix + "accuracy-direct", "direct", node, ["only"])
    query(prefix + "query-tenant", "tenant", node, ["only"], threads=2, seconds=.3, warmup=.1)
    query(prefix + "query-original-no-trace", "tenant", node, ["only"],
          threads=1, seconds=.3, warmup=.1, trace=False)
    with server(node, "smoke-v2") as endpoint:
        accuracy(prefix + "accuracy-client", "client", endpoint, ["only"])
        python_call(prefix + "accuracy-python", "accuracy", endpoint, "only")
        query(prefix + "query-client", "client", endpoint, ["only"], threads=2, seconds=.3, warmup=.1)
        python_call(prefix + "query-python", "query", endpoint, "only", threads=2, seconds=.3, warmup=.1)
    expected = result_path(prefix + "accuracy-tenant").read_bytes()
    for mode in ("direct", "client", "python"):
        assert result_path(prefix + "accuracy-" + mode).read_bytes() == expected
    truth_ids, distances = sift.truth(np, sift.read_vectors(np, tiny), sift.read_vectors(np, ACCURACY))
    np.savez(ROOT / "input/smoke-truth.npz", ids=truth_ids, distances=distances)
    validate(result_path(prefix + "accuracy-tenant"), [{"name": "only", "vectors": str(tiny),
                                                      "truth": str(ROOT / "input/smoke-truth.npz")}])
    save(ROOT / "smoke-passed.json", {"status": "all paths byte-identical; exact distances verified"})
    print("SMOKE PASSED: all three call paths, trace/raw timings and exact results", flush=True)


def build_fixtures(cases):
    for case in cases:
        node = ROOT / "nodes" / case["name"]
        node.parent.mkdir(exist_ok=True)
        execute("build-" + case["name"],
                [BIN, "build-many", node, ROOT / "fixtures" / case["name"] / "manifest.txt"], timeout=14400)
        names = [p["name"] for p in case["partitions"]]
        for mode in ("tenant", "direct"):
            label = "accuracy-" + case["name"] + "-" + mode
            accuracy(label, mode, node, names)
            validate(result_path(label), case["partitions"])
        assert result_path("accuracy-" + case["name"] + "-tenant").read_bytes() == result_path(
            "accuracy-" + case["name"] + "-direct").read_bytes()


def client_study():
    node = ROOT / "client-node"
    partition = [{"name": "only", "vectors": str(OLD / "input/sift-first-1m.u8bin"),
                  "vid_map": str(ROOT / "client-vid-map.npy"), "truth": str(OLD / "input/truth-10.npz")}]
    accuracy("client-accuracy-inproc", "tenant", node, ["only"])
    validate(result_path("client-accuracy-inproc"), partition)
    with server(node, "client-accuracy") as endpoint:
        accuracy("client-accuracy-cpp", "client", endpoint, ["only"])
        python_call("client-accuracy-python", "accuracy", endpoint, "only")
    expected = result_path("client-accuracy-inproc").read_bytes()
    for mode in ("cpp", "python"):
        assert result_path("client-accuracy-" + mode).read_bytes() == expected
        validate(result_path("client-accuracy-" + mode), partition)
    orders = [("inproc", "cpp", "python"), ("python", "inproc", "cpp"), ("cpp", "python", "inproc")]
    for threads in (1, 16):
        for repeat, order in enumerate(orders, 1):
            for mode in order:
                label = f"client-c{threads}-r{repeat}-{mode}"
                if mode == "inproc":
                    query(label, "tenant", node, ["only"], threads=threads)
                else:
                    with server(node, label) as endpoint:
                        if mode == "cpp":
                            query(label, "client", endpoint, ["only"], threads=threads)
                        else:
                            python_call(label, "query", endpoint, "only", threads=threads)


def multi_study(cases):
    for repeat in range(1, 4):
        ordered = cases if repeat != 2 else list(reversed(cases))
        for case in ordered:
            node = ROOT / "nodes" / case["name"]
            names = [p["name"] for p in case["partitions"]]
            mixes = ("uniform", "hot") if case["total"] == 4000000 else ("uniform",)
            for mix in mixes:
                modes = ("direct", "tenant") if repeat % 2 else ("tenant", "direct")
                for mode in modes:
                    label = f"multi-{case['name']}-{mix}-r{repeat}-{mode}"
                    query(label, mode, node, names, mix=mix)
        pressure = [case for case in ordered if case["name"] in ("1m-32-equal", "4m-32-zipf")]
        for case in pressure:
            for mix in ("uniform", "hot"):
                label = f"pressure-{case['name']}-{mix}-r{repeat}-tenant"
                query(label, "tenant", ROOT / "nodes" / case["name"],
                      [p["name"] for p in case["partitions"]], slots=8, mix=mix)


def main():
    cases = json.loads((ROOT / "partitions.json").read_text())["cases"]
    assert len(cases) == 7
    assert (ROOT / "binary-checksums.json").exists()
    setup()
    smoke()
    build_fixtures(cases)
    save(ROOT / "fixtures-ready.json", {"cases": [c["name"] for c in cases]})
    print("ALL FIXTURES VERIFIED; STARTING CONTROLLED SERVING MEASUREMENTS", flush=True)
    client_study()
    multi_study(cases)
    save(ROOT / "measurement-complete.json", {"status": "all approved measurements completed"})
    print("ALL APPROVED MEASUREMENTS COMPLETED", flush=True)


if __name__ == "__main__":
    main()
