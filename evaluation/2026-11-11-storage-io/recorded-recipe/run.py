import csv
import hashlib
import json
import os
import shutil
import subprocess
import time
from pathlib import Path

ROOT = Path("/home/baotonglu/SPTAG")
BASE = Path(__file__).resolve().parent
HERE = Path(os.environ.get("IO_STUDY_DIR", BASE))
PRIOR = BASE.parent / "serving-multitenant-20261110"
BUILD = BASE.parent / "sift1m-matched-20261110/current-build"
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(PRIOR / "profile.ini"), TENANT_PERF_CACHE_MIB="3072")
for name in ("TENANT_PERF_TRACE", "TENANT_PERF_RAW"):
    ENV.pop(name, None)


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def run(name, args, bounded=True):
    path = HERE / "commands" / name
    path.mkdir(parents=True, exist_ok=False)
    command = ["nice", "-n", "10", "taskset", "-c", "0-15"] + list(map(str, args)) if bounded else list(map(str, args))
    start = time.perf_counter()
    with (path / "stdout.log").open("xb") as log:
        p = subprocess.run(command, cwd=ROOT, env=ENV, stdout=log, stderr=subprocess.STDOUT)
    record = dict(command=command, elapsed_s=time.perf_counter() - start, returncode=p.returncode,
                  environment={k: ENV[k] for k in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS",
                                                  "TENANT_PERF_CONFIG", "TENANT_PERF_CACHE_MIB")})
    save(path / "record.json", record)
    if p.returncode:
        raise RuntimeError(f"{name} failed: {(path / 'stdout.log').read_text()[-4000:]}")
    print(name, round(record["elapsed_s"], 3), "s", flush=True)


def rows(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    HERE.mkdir(exist_ok=True)
    for folder in ("commands", "raw", "bin", "smoke"):
        (HERE / folder).mkdir(exist_ok=True)
    for name, args in (
        ("topology", ["lscpu", "-e=CPU,SOCKET,CORE,NODE,ONLINE"]),
        ("virtualization", ["lscpu"]),
        ("mount", ["findmnt", "-T", str(PRIOR / "client-node"), "-o", "TARGET,SOURCE,FSTYPE,OPTIONS"]),
        ("devices", ["lsblk", "-o", "NAME,TYPE,SIZE,ROTA,MOUNTPOINTS"]),
        ("source-diff", ["git", "--no-pager", "diff", "--", "Test/tenant_perf.cpp", "Test/CMakeLists.txt"]),
    ):
        run(name, args, bounded=False)
    run("build", ["cmake", "--build", BUILD, "--target", "tenantperf", "storageioperf", "-j2"])
    for name in ("tenantperf", "storageioperf"):
        shutil.copy2(ROOT / "Release" / name, HERE / "bin" / name)
    save(HERE / "binaries.json", {p.name: sha(p) for p in (HERE / "bin").iterdir()})
    storage = HERE / "bin/storageioperf"
    tenant = HERE / "bin/tenantperf"
    run("smoke-prepare-file", [storage, "prepare-file", HERE / "smoke/file.bin", 1048576])
    for mode in ("direct", "buffered"):
        out = HERE / "smoke" / f"file-{mode}.csv"
        run(f"smoke-file-{mode}", [storage, "file", HERE / "smoke/file.bin", out, 4096, 32, 20261111, mode])
        assert len(rows(out)) == 32
    for layout in ("inline", "blob"):
        db = HERE / "smoke" / f"db-{layout}"
        run(f"smoke-prepare-{layout}", [storage, "prepare-db", db, 256, 32, layout])
        for mode in ("hit", "miss-page", "miss-direct"):
            out = HERE / "smoke" / f"{layout}-{mode}.csv"
            run(f"smoke-rocks-{layout}-{mode}", [storage, "rocks", db, out, 256, 32, 32, 20261111, layout, mode])
            data = rows(out)
            assert len(data) == 32
            assert all(int(r["blob_reads"]) == (layout == "blob") for r in data)
            assert all((int(r["block_reads"]) == 0) == (mode == "hit") for r in data)
    for args in (
        [storage, "prepare-file", HERE / "smoke/file.bin", 1048576],
        [storage, "file", HERE / "smoke/file.bin", HERE / "smoke/file-direct.csv", 4096, 1, 1, "direct"],
        [storage, "file", HERE / "smoke/file.bin", HERE / "smoke/invalid.csv", 4000, 1, 1, "direct"],
        [storage, "prepare-db", HERE / "smoke/db-blob", 256, 32, "blob"],
        [tenant, "query-io", "tenant"],
    ):
        p = subprocess.run(list(map(str, args)), env=ENV, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        assert p.returncode == 1, (args, p.returncode)
    run("copy-fixture", ["cp", "-a", "--reflink=auto", PRIOR / "client-node", HERE / "node"])
    queries = PRIOR / "input/query.public.10K.u8bin"
    run("smoke-query-io", [tenant, "query-io", "direct", HERE / "node", queries,
                         HERE / "smoke/spann.csv", 1, "only", 16, .05, 20261111])
    assert len(rows(HERE / "smoke/spann.csv")) == 16
    run("smoke-original-query", [tenant, "query", "tenant", HERE / "node", queries,
                               HERE / "smoke/original.csv", 1, 1, .2, .05, "uniform", "only"])
    save(HERE / "smoke-passed.json", dict(file_rows=64, rocks_rows=192, query_io_rows=16,
                                         instrumentation_result_comparisons=16, expected_rejections=5))
    run("prepare-file", [storage, "prepare-file", HERE / "file.bin", 512 << 20])
    for layout in ("inline", "blob"):
        run(f"prepare-{layout}", [storage, "prepare-db", HERE / f"db-{layout}", 16384, 4096, layout])
    for repeat in range(1, 4):
        for block in (4096, 16384):
            modes = ("direct", "buffered") if repeat != 2 else ("buffered", "direct")
            for mode in modes:
                name = f"file-{block}-{mode}-r{repeat}"
                run(name, [storage, "file", HERE / "file.bin", HERE / "raw" / f"{name}.csv",
                           block, 10000, 20261111, mode])
        modes = ("hit", "miss-page", "miss-direct")
        modes = modes[repeat - 1:] + modes[:repeat - 1]
        for layout in ("inline", "blob"):
            for mode in modes:
                name = f"rocks-{layout}-{mode}-r{repeat}"
                run(name, [storage, "rocks", HERE / f"db-{layout}", HERE / "raw" / f"{name}.csv",
                           16384, 4096, 5000, 20261111, layout, mode])
        name = f"spann-1m-r{repeat}"
        run(name, [tenant, "query-io", "direct", HERE / "node", queries,
                   HERE / "raw" / f"{name}.csv", 1, "only", 10000, 5, 20261111])
    save(HERE / "complete.json", dict(file_requests=120000, rocks_gets=90000, spann_queries=30000,
                                     source_fixture=str(PRIOR / "client-node"), fixture_copy=str(HERE / "node"),
                                     seed=20261111, binaries=json.loads((HERE / "binaries.json").read_text())))


if __name__ == "__main__":
    main()
