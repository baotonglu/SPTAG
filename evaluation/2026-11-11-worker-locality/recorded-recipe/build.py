import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

HERE = Path(__file__).resolve().parent
REPO = Path("/home/baotonglu/SPTAG")
flags = ["g++", "-std=c++20", "-O3", "-DNDEBUG", "-fopenmp", "-fno-omit-frame-pointer",
         "-DTBB", "-DROCKSDB", "-DNUMA", "-I", str(REPO / "AnnService"), "-I", str(REPO / "Wrappers")]
libs = ["-L", str(REPO / "Release"), "-lSPTAGLibStatic", "-lDistanceUtils", "-lrocksdb", "-lzstd",
        "-lboost_system", "-lboost_thread", "-lboost_serialization", "-lboost_wserialization",
        "-lboost_regex", "-lboost_filesystem", "-ltbb", "-lnuma", "-ldl", "-pthread", "-lrt", "-lm"]
if os.environ.get("DIAG_CORE_ARCHIVE"):
    libs[2] = os.environ["DIAG_CORE_ARCHIVE"]
prefix = os.environ.get("DIAG_BIN_PREFIX", "")
sockets = [p for p in sorted((REPO / "AnnService/src/Socket").glob("*.cpp")) if p.name != "Connection.cpp"]
sockets += [HERE / "source/Connection.cpp"]
services = [p for p in sorted((REPO / "AnnService/src/Server").glob("*.cpp")) if p.name != "SearchService.cpp"]
commands = {
    "server": [*flags, HERE / "source/SearchService.cpp", *services, *sockets, "-o", HERE / f"bin/{prefix}server", *libs],
    "driver": [*flags, "-DTENANT_BENCH_CURRENT", "-DTENANT_BENCH_CLIENT",
               Path(os.environ.get("DIAG_DRIVER_SOURCE",HERE / "source/tenant_perf.cpp")),
               HERE / "source/ClientInterface.cpp", *sockets, "-o", HERE / f"bin/{prefix}driver", *libs],
}
for name, args in commands.items():
    if os.environ.get("DIAG_ONLY_DRIVER") and name != "driver":
        continue
    command = ["nice", "-n", "10", "taskset", "-c", "0-3", *map(str, args)]
    started = time.monotonic()
    with (HERE / f"build-{prefix}{name}.log").open("w") as log:
        result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT)
    (HERE / f"build-{prefix}{name}.json").write_text(json.dumps(dict(command=command, returncode=result.returncode,
         seconds=time.monotonic()-started), indent=2) + "\n")
    if result.returncode:
        raise RuntimeError(name)
    print(prefix + name, round(time.monotonic()-started, 1),
          hashlib.sha256((HERE/"bin"/(prefix+name)).read_bytes()).hexdigest(), flush=True)
