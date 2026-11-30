import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).parent
FILES = ROOT.parent
REPO = Path("/home/baotonglu/SPTAG")
OLD = FILES / "sift1m-matched-20261110"
SERVING = FILES / "serving-multitenant-20261110"
assert len(json.loads((ROOT / "records.json").read_text())) == 16, "Finish timing and accuracy first"
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(SERVING / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
           TENANT_PERF_RESIDENT_BYTES="0", TENANT_PERF_TRACE=str(SERVING / "input/query-trace.i32"))
os.sched_setaffinity(0, range(16))
os.nice(10)
source = ROOT / "current-source"
source.mkdir()
archive = subprocess.Popen(["git", "archive", "HEAD", "AnnService/inc"], cwd=REPO, stdout=subprocess.PIPE)
subprocess.run(["tar", "-x", "-C", str(source)], stdin=archive.stdout, check=True)
archive.stdout.close()
assert archive.wait() == 0
records = []

def run(name, command):
    command = list(map(str, command))
    with (ROOT / (name + ".log")).open("x") as log:
        subprocess.run(command, env=ENV, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=600)
    records.append({"name": name, "command": command, "exit_code": 0})
    (ROOT / "validation-records.json").write_text(json.dumps(records, indent=2) + "\n")
    print(name, "complete", flush=True)

base = ["g++", "-std=c++20", "-O3", "-DNDEBUG", "-fopenmp", "-fno-omit-frame-pointer",
        "-DTBB", "-DROCKSDB", "-DNUMA"]
libraries = ["-lrocksdb", "-lzstd", "-lboost_system", "-lboost_thread", "-lboost_serialization",
             "-lboost_wserialization", "-lboost_regex", "-lboost_filesystem", "-ltbb", "-lnuma",
             "-ldl", "-pthread", "-lrt", "-lm"]
run("compile-check-native", base + ["-I", OLD / "baseline-source/AnnService", ROOT / "check-c16.cpp",
                                   "-o", ROOT / "check-native",
                                   OLD / "baseline-source/Release/libSPTAGLibStatic.a",
                                   OLD / "baseline-source/Release/libDistanceUtils.a"] + libraries)
run("compile-check-shared", base + ["-DTENANT_BENCH_CURRENT", "-I", source / "AnnService",
                                   ROOT / "check-c16.cpp", "-o", ROOT / "check-shared",
                                   FILES / "worker-sizeclass-original.a",
                                   REPO / "Release/libDistanceUtils.a"] + libraries)
for backend, binary, mode, directory in (
    ("rocksdb", ROOT / "check-native", "legacy", ROOT / "rocksdb"),
    ("fileio", ROOT / "check-native", "legacy", ROOT / "fileio-v4"),
    ("direct", ROOT / "check-shared", "direct", ROOT / "shared"),
    ("manager", ROOT / "check-shared", "tenant", ROOT / "shared"),
):
    run("check-" + backend, [binary, mode, directory, SERVING / "input/query.public.10K.u8bin",
                            ROOT / ("check-" + backend + ".csv")])
reference = (ROOT / "check-direct.csv").read_bytes()
assert all((ROOT / ("check-" + backend + ".csv")).read_bytes() == reference
           for backend in ("manager", "rocksdb", "fileio"))
print("All four C16 paths: 8000 query results match byte-for-byte, including distance bits", flush=True)
