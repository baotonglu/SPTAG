import configparser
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
NVME = Path("/datadisk/sptag-bdc176fc-private-backends-20261111")
NATIVE = PRIOR / "native-v4"
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(SERVING / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
           TENANT_PERF_RESIDENT_BYTES="0", TENANT_PERF_TRACE=str(SERVING / "input/query-trace.i32"))
os.sched_setaffinity(0, range(16))
os.nice(10)
records = []

def run(name, command, raw=False):
    command = list(map(str, command))
    assert not (ROOT / (name + ".log")).exists()
    environment = dict(ENV)
    if raw:
        environment["TENANT_PERF_RAW"] = str(ROOT / (name + ".requests.csv"))
    record = {"name": name, "command": command, "cpu_affinity": list(range(16)), "nice": 10,
              "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "environment": {key: value for key, value in environment.items()
                              if key.startswith("TENANT_") or key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS")}}
    print("START", name, flush=True)
    start = time.monotonic()
    with (ROOT / (name + ".log")).open("x") as log:
        result = subprocess.run(["/usr/bin/time", "-v", "-o", str(ROOT / (name + ".resources.txt")),
                                 *command], env=environment, stdout=log, stderr=subprocess.STDOUT, timeout=1200)
    record.update(exit_code=result.returncode, elapsed_s=time.monotonic() - start)
    records.append(record)
    (ROOT / "records.json").write_text(json.dumps(records, indent=2) + "\n")
    assert result.returncode == 0, name
    print("DONE", name, round(record["elapsed_s"], 2), flush=True)

assert NVME.is_dir() and not any(NVME.iterdir())
run("copy-shared", ["cp", "-a", "--reflink=auto", SERVING / "nodes/1m-1-equal", NVME / "shared"])
run("clone-private", [SERVING / "bin/servingperf", "clone-private", NVME / "shared", NVME / "rocksdb",
                      "tenant-000"])
run("pack-fileio", [NATIVE, "convert-fileio", NVME / "rocksdb", NVME / "fileio", ROOT / "postings.csv"])
run("copy-root-control", ["cp", "-a", "--reflink=auto", NVME / "fileio", ROOT / "fileio-root"])
for directory in (NVME / "fileio", ROOT / "fileio-root"):
    config = configparser.ConfigParser()
    config.optionxform = str
    config.read(directory / "indexloader.ini")
    config["Base"]["IndexDirectory"] = str(directory)
    config["BuildSSDIndex"]["TmpDir"] = str(directory)
    config["BuildSSDIndex"]["Storage"] = "FILEIO"
    with (directory / "indexloader.ini").open("w") as stream:
        config.write(stream, space_around_delimiters=False)
for name, path in (("nvme", NVME), ("system", ROOT)):
    (ROOT / (name + "-mount.txt")).write_text(subprocess.check_output(
        ["findmnt", "-T", str(path), "-o", "TARGET,SOURCE,FSTYPE,OPTIONS"], text=True))

sha = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
expected = json.loads((PRIOR / "fixture-validation.json").read_text())["identical_graph_and_id_files"]
for name, digest in expected.items():
    assert all(sha(directory / name) == digest
               for directory in (NVME / "fileio", NVME / "rocksdb", ROOT / "fileio-root"))
(ROOT / "identities.json").write_text(json.dumps({
    "native_binary_sha256": sha(NATIVE),
    "checker_sha256": sha(PRIOR / "check-native"),
    "graph_and_mapping_hashes": expected,
    "query_trace_sha256": sha(SERVING / "input/query-trace.i32"),
    "query_file_sha256": sha(SERVING / "input/query.public.10K.u8bin"),
    "data_identity": "Same keys/values and bulk packer; ROOT FILEIO is a copy of the exact NVMe FILEIO fixture",
}, indent=2) + "\n")
conditions = {
    "fileio-system": ROOT / "fileio-root",
    "fileio-nvme": NVME / "fileio",
    "rocksdb-nvme": NVME / "rocksdb",
}
for name, directory in conditions.items():
    run("smoke-" + name, [NATIVE, "accuracy", "legacy", directory, SERVING / "input/queries-200.u8bin",
                          ROOT / ("smoke-" + name + ".csv"), "1", "tenant-000"])
    assert (ROOT / ("smoke-" + name + ".csv")).read_bytes() == (PRIOR / "smoke-direct.csv").read_bytes()
orders = [
    ("fileio-system", "fileio-nvme", "rocksdb-nvme"),
    ("rocksdb-nvme", "fileio-nvme", "fileio-system"),
    ("fileio-nvme", "fileio-system", "rocksdb-nvme"),
]
for repeat, order in enumerate(orders):
    for condition in order:
        name = f"r{repeat}-{condition}"
        run(name, [NATIVE, "query", "legacy", conditions[condition], SERVING / "input/query.public.10K.u8bin",
                   ROOT / (name + ".csv"), "1", "16", "10", "5", "uniform", "tenant-000"], raw=True)
for condition, directory in conditions.items():
    run("check-" + condition, [PRIOR / "check-native", "legacy", directory,
                              SERVING / "input/query.public.10K.u8bin", ROOT / ("check-" + condition + ".csv")])
    assert (ROOT / ("check-" + condition + ".csv")).read_bytes() == (PRIOR / "check-direct.csv").read_bytes()
print("All three storage conditions preserve exact C16 IDs/order/float distance bits", flush=True)
