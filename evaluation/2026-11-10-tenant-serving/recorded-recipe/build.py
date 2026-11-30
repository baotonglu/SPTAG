#!/usr/bin/env python3
"""Build experiment executables against the same core archive and dynamic libraries."""

import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sysconfig

ROOT = Path(__file__).resolve().parent
REPO = Path("/home/baotonglu/SPTAG")
ANN = REPO / "AnnService"
WRAP = REPO / "Wrappers"
FLAGS = ["g++", "-std=c++20", "-O3", "-DNDEBUG", "-fopenmp", "-fno-omit-frame-pointer",
         "-DTBB", "-DROCKSDB", "-DNUMA", "-I", str(ANN), "-I", str(WRAP)]
LIBS = ["-L", str(REPO / "Release"), "-lSPTAGLibStatic", "-lDistanceUtils", "-lrocksdb", "-lzstd",
        "-lboost_system", "-lboost_thread", "-lboost_serialization", "-lboost_wserialization",
        "-lboost_regex", "-lboost_filesystem", "-ltbb", "-lnuma", "-ldl", "-pthread", "-lrt", "-lm"]


def build(name, flags, sources, libraries=()):
    command = [*FLAGS, *flags, *map(str, sources), "-o", str(ROOT / name), *LIBS, *libraries]
    (ROOT / (Path(name).name + "-compile.json")).write_text(json.dumps(command, indent=2) + "\n")
    print("building", name, flush=True)
    subprocess.run(command, check=True, timeout=600)


def main():
    (ROOT / "bin").mkdir(exist_ok=True)
    (ROOT / "python").mkdir(exist_ok=True)
    sockets = sorted((ANN / "src/Socket").glob("*.cpp"))
    build("bin/server", [], [*sorted((ANN / "src/Server").glob("*.cpp")), *sockets])
    build("bin/servingperf", ["-DTENANT_BENCH_CURRENT", "-DTENANT_BENCH_CLIENT"],
          [REPO / "Test/tenant_perf.cpp", WRAP / "src/ClientInterface.cpp", *sockets])
    subprocess.run(["swig", "-python", "-c++", "-I" + str(WRAP / "inc"), "-outdir", str(ROOT / "python"),
                    "-o", str(ROOT / "python/ClientInterface_wrap.cpp"), str(WRAP / "inc/PythonClient.i")], check=True)
    build("python/_SPTAGClient.so", ["-shared", "-fPIC", "-I", sysconfig.get_path("include")],
          [ROOT / "python/ClientInterface_wrap.cpp", WRAP / "src/ClientInterface.cpp", *sockets],
          ["-lpython" + sysconfig.get_python_version()])
    shutil.copy2(REPO / "Test/tenant_perf.cpp", ROOT / "tenant_perf-serving.cpp")
    checksums = {}
    for path in [ROOT / "bin/server", ROOT / "bin/servingperf", ROOT / "python/_SPTAGClient.so",
                 REPO / "Release/libSPTAGLibStatic.a", REPO / "Release/libDistanceUtils.a",
                 ROOT / "tenant_perf-serving.cpp"]:
        with path.open("rb") as stream:
            checksums[str(path)] = hashlib.file_digest(stream, "sha256").hexdigest()
    (ROOT / "binary-checksums.json").write_text(json.dumps(checksums, indent=2) + "\n")
    subprocess.run(["ldd", str(ROOT / "bin/server"), str(ROOT / "bin/servingperf"),
                    str(ROOT / "python/_SPTAGClient.so")], check=True)
    print("All serving executables and Python client built", flush=True)


if __name__ == "__main__":
    main()
