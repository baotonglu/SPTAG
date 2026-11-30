import json
import os
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).parent
SERVING = ROOT.parent / "serving-multitenant-20261110"
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(SERVING / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
           TENANT_PERF_RESIDENT_BYTES="0", TENANT_PERF_TRACE=str(SERVING / "input/query-trace.i32"))
os.sched_setaffinity(0, range(16))
os.nice(10)
assert (ROOT / "identities.json").exists(), "Preparation must pass all backend smoke checks first"
records = []
modes = {
    "rocksdb": (ROOT / "native-v4", "legacy", ROOT / "rocksdb"),
    "fileio": (ROOT / "native-v4", "legacy", ROOT / "fileio-v4"),
    "direct": (SERVING / "bin/servingperf", "direct", ROOT / "shared"),
    "manager": (SERVING / "bin/servingperf", "tenant", ROOT / "shared"),
}

def run(name, backend, accuracy=False):
    binary, mode, directory = modes[backend]
    query = SERVING / "input/query.public.10K.u8bin"
    output = ROOT / (name + ".csv")
    command = [str(binary), "accuracy" if accuracy else "query", mode, str(directory),
               str(query), str(output), "1"]
    command += ["tenant-000"] if accuracy else ["16", "30", "5", "uniform", "tenant-000"]
    env = dict(ENV)
    if not accuracy:
        env["TENANT_PERF_RAW"] = str(ROOT / (name + ".requests.csv"))
    assert not output.exists()
    start = time.monotonic()
    record = {"name": name, "backend": backend, "command": command,
              "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "environment": {key: value for key, value in env.items()
                              if key.startswith("TENANT_") or key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS")},
              "cpu_affinity": list(range(16)), "nice": 10}
    print("START", name, flush=True)
    with (ROOT / (name + ".log")).open("x") as log:
        result = subprocess.run(["/usr/bin/time", "-v", "-o", str(ROOT / (name + ".resources.txt")),
                                 *command], env=env, stdout=log, stderr=subprocess.STDOUT, timeout=1800)
    record.update(exit_code=result.returncode, elapsed_s=time.monotonic() - start)
    records.append(record)
    (ROOT / "records.json").write_text(json.dumps(records, indent=2) + "\n")
    assert result.returncode == 0, name
    print("DONE", name, round(record["elapsed_s"], 2), flush=True)

orders = [
    ("rocksdb", "direct", "fileio", "manager"),
    ("manager", "fileio", "direct", "rocksdb"),
    ("fileio", "rocksdb", "manager", "direct"),
]
for repeat, order in enumerate(orders):
    for backend in order:
        run(f"r{repeat}-{backend}", backend)
for backend in modes:
    run("accuracy-" + backend, backend, accuracy=True)
reference = (ROOT / "accuracy-direct.csv").read_bytes()
assert all((ROOT / ("accuracy-" + backend + ".csv")).read_bytes() == reference for backend in modes)
print("All four backends: 10000 query results match byte-for-byte", flush=True)
