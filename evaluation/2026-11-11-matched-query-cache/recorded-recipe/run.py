import configparser
import csv
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).parent
FILES = ROOT.parent
SERVING = FILES / "serving-multitenant-20261110"
PRIOR = FILES / "private-backends-20261111"
NVME = Path("/datadisk/sptag-bdc176fc-matched-query-20261111")
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1")
ENV.pop("SPTAG_BENCH_NO_READ_CACHE", None)
ENV.pop("SPTAG_BENCH_CACHE_AUDIT", None)
os.sched_setaffinity(0, range(16))
os.nice(10)
records = json.loads((ROOT / "records.json").read_text()) if (ROOT / "records.json").exists() else []

def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()

def run(name, command, uncached=False, audit=False):
    command = list(map(str, command))
    for record in records:
        if record["name"] == name:
            assert record["command"] == command and record["exit_code"] == 0
            return
    environment = dict(ENV)
    if uncached:
        environment["SPTAG_BENCH_NO_READ_CACHE"] = "1"
    if audit:
        environment["SPTAG_BENCH_CACHE_AUDIT"] = "1"
    record = {
        "name": name, "command": command, "cpu_affinity": list(range(16)), "nice": 10,
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "environment": {key: value for key, value in environment.items()
                        if key.startswith("SPTAG_BENCH_") or key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS")},
    }
    print("START", name, flush=True)
    start = time.monotonic()
    with (ROOT / (name + ".log")).open("x") as log:
        result = subprocess.run(["/usr/bin/time", "-v", "-o", str(ROOT / (name + ".resources.txt")),
                                 *command], env=environment, stdout=log, stderr=subprocess.STDOUT, timeout=1200)
    record.update(exit_code=result.returncode, elapsed_s=time.monotonic() - start)
    records.append(record)
    (ROOT / "records.json").write_text(json.dumps(records, indent=2) + "\n")
    assert result.returncode == 0, name
    print("DONE", name, round(record["elapsed_s"], 3), flush=True)

assert NVME.is_dir()
assert records or not any(NVME.iterdir())
queries = SERVING / "input/queries-200.u8bin"
assert sha(queries) == "2caf396d4e73c19b7552937fadf72beda841c4f58a1f12d2f4660435501f6676"
run("copy-shared", ["cp", "-a", "--reflink=auto", SERVING / "nodes/1m-1-equal", NVME / "shared"])
run("clone-private", [SERVING / "bin/servingperf", "clone-private", NVME / "shared",
                      NVME / "rocksdb-cached", "tenant-000"])
run("pack-fileio", [PRIOR / "native-v4", "convert-fileio", NVME / "rocksdb-cached", NVME / "fileio",
                    ROOT / "postings.csv"])
assert (ROOT / "postings.csv").read_bytes() == (PRIOR / "postings-v4.csv").read_bytes()
run("copy-uncached", ["cp", "-a", "--reflink=auto", NVME / "rocksdb-cached", NVME / "rocksdb-nocache"])
conditions = ("fileio", "rocksdb-cached", "rocksdb-nocache")
expected = json.loads((PRIOR / "fixture-validation.json").read_text())["identical_graph_and_id_files"]
config_dir = ROOT / "configs"
config_dir.mkdir(exist_ok=True)
for condition in conditions:
    directory = NVME / condition
    assert all(sha(directory / path) == digest for path, digest in expected.items())
    config = configparser.ConfigParser()
    config.optionxform = str
    config.read(directory / "indexloader.ini")
    config["Base"]["IndexDirectory"] = str(directory)
    config["BuildSSDIndex"]["TmpDir"] = str(directory)
    config["BuildSSDIndex"]["UseDirectIO"] = "true" if condition == "rocksdb-nocache" else "false"
    config["BuildSSDIndex"]["Storage"] = "FILEIO" if condition == "fileio" else "ROCKSDBIO"
    with (directory / "indexloader.ini").open("w") as stream:
        config.write(stream, space_around_delimiters=False)
    (config_dir / (condition + ".ini")).write_bytes((directory / "indexloader.ini").read_bytes())

sst_hashes = {}
for condition in ("rocksdb-cached", "rocksdb-nocache"):
    directory = NVME / condition
    sst_hashes[condition] = {
        str(path.relative_to(directory)): sha(path)
        for path in directory.rglob("*") if path.suffix in (".sst", ".blob")
    }
assert sst_hashes["rocksdb-cached"] == sst_hashes["rocksdb-nocache"]
(ROOT / "identities.json").write_text(json.dumps({
    "native_binary_sha256": sha(ROOT / "bench"),
    "original_native_binary_sha256": sha(PRIOR / "native-v4"),
    "original_archive_sha256": sha(FILES / "sift1m-matched-20261110/baseline-source/Release/libSPTAGLibStatic.a"),
    "query_200_sha256": sha(queries),
    "historical_query_200_sha256": "2caf396d4e73c19b7552937fadf72beda841c4f58a1f12d2f4660435501f6676",
    "historical_source_sha256": sha(ROOT / "historical-SPFreshTest.cpp"),
    "historical_timing_header_sha256": sha(ROOT / "historical-timing.h"),
    "graph_and_mapping_hashes": expected,
    "rocksdb_sst_blob_hashes": sst_hashes,
}, indent=2) + "\n")
(ROOT / "mount.txt").write_text(subprocess.check_output(
    ["findmnt", "-T", str(NVME), "-o", "TARGET,SOURCE,FSTYPE,OPTIONS"], text=True))

for condition in ("rocksdb-cached", "rocksdb-nocache"):
    run("audit-" + condition, [ROOT / "bench", NVME / condition, queries, ROOT / ("audit-" + condition)],
        uncached=condition == "rocksdb-nocache", audit=True)
    log = (ROOT / ("audit-" + condition + ".log")).read_text()
    if condition == "rocksdb-nocache":
        assert "no_block_cache=1 block_cache_capacity=0 blob_cache=0 direct_reads=1 statistics=1" in log
        assert "rocksdb.block.cache.hit COUNT : 0" in log
        with (ROOT / ("audit-" + condition) / "batches.csv").open() as stream:
            assert all(int(row["process_read_bytes"]) > 0 for row in csv.DictReader(stream))
    else:
        assert "no_block_cache=0 block_cache_capacity=3221225472 blob_cache=0 direct_reads=0 statistics=1" in log

orders = [
    ("fileio", "rocksdb-cached", "rocksdb-nocache"),
    ("rocksdb-nocache", "rocksdb-cached", "fileio"),
    ("rocksdb-cached", "fileio", "rocksdb-nocache"),
]
for repeat, order in enumerate(orders):
    for condition in order:
        name = f"r{repeat}-{condition}"
        run(name, [ROOT / "bench", NVME / condition, queries, ROOT / name],
            uncached=condition == "rocksdb-nocache")
print("All three settings completed three historical primer/round1/primer/round2 repetitions", flush=True)
