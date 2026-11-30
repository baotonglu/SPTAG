#!/usr/bin/env python3
"""Prepare actual first10M SIFT partitions, frozen managed graphs, exhaustive truth."""
import configparser
import hashlib
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import time

import numpy as np

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
ROOT = Path("/datadisk/sptag-backends-bdc176fc/sift10m-all-20261112")
PREVIOUS = REPO / "evaluation/2026-11-12-pluggable-postings-10k"
SOURCE = Path("/home/baotonglu/.copilot/session-state/bdc176fc-dad0-4047-b20e-44617f35d16f/files/serving-multitenant-20261110")
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(HERE / "configs/profile.ini"),
           TENANT_PERF_CACHE_MIB="3072", TENANT_PERF_RESIDENT_BYTES="0",
           TENANT_PERF_MAX_VECTORS="10000000")


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def sha(path):
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for data in iter(lambda: stream.read(8 << 20), b""):
            result.update(data)
    return result.hexdigest()


def native_content(frozen):
    return {(backend, path): (record["sha256"], record["logical_bytes"])
            for backend, files in frozen.items() for path, record in files.items()}


def command(label, argv, timeout=14400):
    path = HERE / "raw/preparation-commands.json"
    records = json.loads(path.read_text()) if path.exists() else []
    if any(r["label"] == label and r["returncode"] == 0 for r in records):
        return
    attempt = sum(r["label"] == label for r in records)
    log = HERE / "raw" / f"{label}-attempt{attempt}.log"
    while log.exists():
        attempt += 1
        log = HERE / "raw" / f"{label}-attempt{attempt}.log"
    wrapped = ["nice", "-n", str(10-os.getpriority(os.PRIO_PROCESS, 0)),
               "taskset", "-c", "0-15", *map(str, argv)]
    record = dict(label=label, argv=wrapped, start=time.time(),
                  environment={k: ENV[k] for k in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS",
                               "TENANT_PERF_CONFIG", "TENANT_PERF_CACHE_MIB", "TENANT_PERF_RESIDENT_BYTES",
                               "TENANT_PERF_MAX_VECTORS")})
    print("START", label, flush=True)
    try:
        with log.open("x") as stream:
            result = subprocess.run(wrapped, env=ENV, stdout=stream, stderr=subprocess.STDOUT, timeout=timeout)
        record["returncode"] = result.returncode
    except Exception as error:
        record.update(returncode=-1, error=repr(error))
    record.update(end=time.time(), log=str(log.relative_to(HERE)))
    records = json.loads(path.read_text()) if path.exists() else []
    records.append(record)
    save(path, records)
    if record["returncode"]:
        raise RuntimeError(f"{label} failed; see {log}")
    print("DONE", label, "seconds", record["end"]-record["start"], flush=True)


def vectors(path):
    with path.open("rb") as stream:
        n, d = struct.unpack("<ii", stream.read(8))
    assert d == 128 and path.stat().st_size == 8+n*d
    return np.memmap(path, dtype=np.uint8, mode="r", offset=8, shape=(n, d))


def main():
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    for path in (ROOT, HERE / "inputs", HERE / "configs", HERE / "raw", HERE / "validation", HERE / "sources"):
        path.mkdir(parents=True, exist_ok=True)
    profile = configparser.ConfigParser()
    profile.optionxform = str
    profile.read(SOURCE / "profile.ini")
    profile["BuildHead"]["MaxCheck"] = "4096"
    profile["BuildSSDIndex"]["MaxCheck"] = "4096"
    profile["Benchmark"]["BaseVectorCount"] = "10000000"
    profile["Benchmark"]["InsertVectorCount"] = "0"
    profile["Benchmark"]["NumQueries"] = "10000"
    with (HERE / "configs/profile.ini").open("w") as stream:
        profile.write(stream, space_around_delimiters=False)
    base = ROOT / "sift-first-10m.u8bin"
    if not base.exists():
        payload = ROOT / "base-10m-payload.download"
        command("download-first10m", [
            "curl", "--fail", "--location", "--retry", "2", "--range", "8-1280000007",
            "--max-filesize", "1280000000", "--limit-rate", "20M", "--max-time", "1800",
            "--dump-header", HERE / "inputs/download-headers.txt", "--output", payload,
            "http://dl.fbaipublicfiles.com/billion-scale-ann-benchmarks/bigann/base.1B.u8bin"], 1900)
        assert payload.stat().st_size == 1280000000
        assert "content-range: bytes 8-1280000007/128000000008" in (HERE / "inputs/download-headers.txt").read_text().lower()
        with base.open("xb") as target, payload.open("rb") as source:
            target.write(struct.pack("<ii", 10000000, 128))
            shutil.copyfileobj(source, target, 8 << 20)
        payload.unlink()
    assert sha(base) == "3f92342f582ebe3aa50751be105791e11894c4caac5b9d3321999457c56b054d"
    save(HERE / "inputs/download-authenticity.json", {
        "https_failure": "origin certificate expired; alternative mirror404 and Azure DNS failure",
        "transport": "HTTP public data only; authenticity enforced by independently preexisting repository SHA256",
        "pinned_sha256": sha(base),
        "pin_source": "evaluation/2026-11-05-sift10m-tikv-pool16-cq8/reproduce.py HASHES",
        "first4m_matches_previous_verified_input": True})
    all_vectors = vectors(base)
    assert np.array_equal(all_vectors[:4000000], vectors(SOURCE / "input/sift-first-4m.u8bin"))
    query = HERE / "inputs/queries-10000.u8bin"
    if not query.exists():
        shutil.copyfile(PREVIOUS / "inputs/queries-10000.u8bin", query)
    assert sha(query) == "eca755831fc9a8004e14886df48b81109a8ed3bfc6b632509c93c0460a30d552"
    inputs = {str(base): sha(base), str(query): sha(query)}
    for count in (1, 32):
        partition = ROOT / f"partitions-{count}"
        partition.mkdir(exist_ok=True)
        manifest = HERE / f"inputs/build-{count}.txt"
        rows = []
        for tenant in range(count):
            name = f"tenant-{tenant:03d}"
            path = base if count == 1 else partition / f"{name}.u8bin"
            n = 10000000 // count
            if not path.exists():
                with path.open("xb") as stream:
                    stream.write(struct.pack("<ii", n, 128))
                    stream.write(all_vectors[tenant*n:(tenant+1)*n].tobytes())
            assert np.array_equal(vectors(path), all_vectors[tenant*n:(tenant+1)*n])
            inputs[str(path)] = sha(path)
            rows.append(f"{name} {path} {n}\n")
        manifest.write_text("".join(rows))
        command(f"build-managed-{count}", [REPO / "Release/tenantperf", "build-many",
                                          ROOT / f"source-{count}", manifest])
    save(HERE / "configs/input-sha256.json", inputs)
    helper = HERE / "validation/truth_exact"
    if not helper.exists():
        shutil.copyfile(PREVIOUS / "truth_exact.cpp", HERE / "sources/truth_exact.cpp")
        command("compile-truth", ["g++", "-O3", "-mavx2", "-fopenmp",
                                 HERE / "sources/truth_exact.cpp", "-o", helper], 120)
    evidence = []
    queries = vectors(query)
    for count in (1, 32):
        truth_path = HERE / f"inputs/truth-{count}.npz"
        if truth_path.exists():
            continue
        ids = np.empty((10000, 5), np.int32)
        distances = np.empty((10000, 5), np.int32)
        for tenant in range(count):
            data = base if count == 1 else ROOT / f"partitions-{count}/tenant-{tenant:03d}.u8bin"
            id_path = ROOT / f"truth-ids-{count}-{tenant}.raw"
            distance_path = ROOT / f"truth-distances-{count}-{tenant}.raw"
            command(f"truth-{count}-{tenant}", [helper, data, query, tenant, count, id_path, distance_path])
            assigned = np.arange(tenant, 10000, count)
            ids[assigned] = np.fromfile(id_path, np.int32).reshape(-1, 5)
            distances[assigned] = np.fromfile(distance_path, np.int32).reshape(-1, 5)
            local = vectors(data)
            for q in (int(assigned[0]), int(assigned[-1])):
                exact = np.empty(len(local), np.int32)
                for start in range(0, len(local), 65536):
                    delta = local[start:start+65536].astype(np.int32) - queries[q].astype(np.int32)
                    exact[start:start+len(delta)] = np.sum(delta * delta, axis=1)
                nearest = np.argpartition(exact, 5)[:5]
                assert np.array_equal(np.sort(exact[nearest]), distances[q])
                assert np.array_equal(exact[ids[q]], distances[q])
                evidence.append(dict(layout=count, tenant=tenant, query=q, exhaustive_numpy_match=True))
        np.savez_compressed(truth_path, ids=ids, distances=distances,
                            tenants=np.asarray([f"tenant-{q % count:03d}" for q in range(10000)]))
        save(HERE / f"validation/truth-{count}-numpy.json", evidence)
    save(HERE / "configs/preparation-complete.json", dict(time=time.time(), vectors=10000000,
         partitions="contiguous first10M;32 x312500; local VID=global VID-partition start",
         native_capacity=dict(MaxID=1000000000, layers=2, signed32_max=2147483647,
                              largest_encoded_id=1000000000+9999999, fits=True)))


if __name__ == "__main__":
    main()
