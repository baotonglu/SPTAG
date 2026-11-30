import configparser
import hashlib
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).parent
FILES = ROOT.parent
REPO = Path("/home/baotonglu/SPTAG")
OLD = FILES / "sift1m-matched-20261110"
SERVING = FILES / "serving-multitenant-20261110"
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(SERVING / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
           TENANT_PERF_RESIDENT_BYTES="0", TENANT_PERF_TRACE=str(SERVING / "input/query-trace.i32"))
records = json.loads((ROOT / "prepare-records.json").read_text()) if (ROOT / "prepare-records.json").exists() else []

def run(name, command):
    command = [str(value) for value in command]
    for record in records:
        if record["name"] == name:
            assert record["command"] == command
            return
    with (ROOT / (name + ".log")).open("x") as log:
        subprocess.run(["nice", "-n", "10", "taskset", "-c", "0-15"] + command,
                       env=ENV, stdout=log, stderr=subprocess.STDOUT, check=True)
    records.append({"name": name, "command": command})
    (ROOT / "prepare-records.json").write_text(json.dumps(records, indent=2) + "\n")
    print(name, "complete", flush=True)

flags = ["g++", "-std=c++20", "-O3", "-DNDEBUG", "-fopenmp", "-fno-omit-frame-pointer",
         "-DTBB", "-DROCKSDB", "-DNUMA", "-I", OLD / "baseline-source/AnnService",
         ROOT / "native.cpp", "-o", ROOT / "native-v4",
         OLD / "baseline-source/Release/libSPTAGLibStatic.a",
         OLD / "baseline-source/Release/libDistanceUtils.a",
         "-lrocksdb", "-lzstd", "-lboost_system", "-lboost_thread", "-lboost_serialization",
         "-lboost_wserialization", "-lboost_regex", "-lboost_filesystem", "-ltbb", "-lnuma",
         "-ldl", "-pthread", "-lrt", "-lm"]
run("compile-native-v4", flags)
run("clone-shared", ["cp", "-a", "--reflink=auto", SERVING / "nodes/1m-1-equal", ROOT / "shared"])
run("clone-private", [SERVING / "bin/servingperf", "clone-private", ROOT / "shared",
                      ROOT / "rocksdb", "tenant-000"])
run("convert-fileio-v4", [ROOT / "native-v4", "convert-fileio", ROOT / "rocksdb", ROOT / "fileio-v4",
                          ROOT / "postings-v4.csv"])
config = configparser.ConfigParser()
config.optionxform = str
config.read(ROOT / "fileio-v4/indexloader.ini")
config["Base"]["IndexDirectory"] = str(ROOT / "fileio-v4")
config["BuildSSDIndex"]["TmpDir"] = str(ROOT / "fileio-v4")
config["BuildSSDIndex"]["Storage"] = "FILEIO"
with (ROOT / "fileio-v4/indexloader.ini").open("w") as out:
    config.write(out, space_around_delimiters=False)
for backend, binary, mode, root in (
    ("rocksdb", ROOT / "native-v4", "legacy", ROOT / "rocksdb"),
    ("fileio", ROOT / "native-v4", "legacy", ROOT / "fileio-v4"),
    ("direct", SERVING / "bin/servingperf", "direct", ROOT / "shared"),
    ("manager", SERVING / "bin/servingperf", "tenant", ROOT / "shared"),
):
    run("smoke-" + backend, [binary, "accuracy", mode, root, SERVING / "input/queries-200.u8bin",
                            ROOT / ("smoke-" + backend + ".csv"), "1", "tenant-000"])
reference = (ROOT / "smoke-direct.csv").read_bytes()
assert all((ROOT / ("smoke-" + name + ".csv")).read_bytes() == reference
           for name in ("manager", "rocksdb", "fileio"))
sha = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
(ROOT / "identities.json").write_text(json.dumps({
    "native": sha(ROOT / "native-v4"),
    "native_archive": sha(OLD / "baseline-source/Release/libSPTAGLibStatic.a"),
    "shared_binary": sha(SERVING / "bin/servingperf"),
    "queries": sha(SERVING / "input/query.public.10K.u8bin"),
    "trace": sha(SERVING / "input/query-trace.i32"),
    "profile": sha(SERVING / "profile.ini"),
}, indent=2) + "\n")
print("All four 200-query smoke results match byte-for-byte", flush=True)
