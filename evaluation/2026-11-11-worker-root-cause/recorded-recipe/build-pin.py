import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

HERE=Path(__file__).resolve().parent
OLD=HERE.parent/"worker-cause-20261111"
REPO=Path("/home/baotonglu/SPTAG")
flags=["g++","-std=c++20","-O3","-DNDEBUG","-fopenmp","-fno-omit-frame-pointer","-DTBB","-DROCKSDB","-DNUMA",
       "-I",str(REPO/"AnnService"),"-I",str(REPO/"Wrappers")]
sockets=[p for p in sorted((REPO/"AnnService/src/Socket").glob("*.cpp")) if p.name!="Connection.cpp"]
sockets.append(HERE/"source/Connection.cpp")
libs=["-L",str(REPO/"Release"),os.environ.get("ROOT_CORE_ARCHIVE",str(OLD/"libcore-stage.a")),"-lDistanceUtils","-lrocksdb","-lzstd",
      "-lboost_system","-lboost_thread","-lboost_serialization","-lboost_wserialization","-lboost_regex",
      "-lboost_filesystem","-ltbb","-lnuma","-ldl","-pthread","-lrt","-lm"]
binary=os.environ.get("ROOT_BIN","pin-driver")
command=["nice","-n","10","taskset","-c","0-3",*flags,str(HERE/"source/serial_driver.cpp"),
         str(HERE/"source/ClientInterface.cpp"),*map(str,sockets),"-o",str(HERE/"bin"/binary),*libs,
         "-DTENANT_BENCH_CURRENT","-DTENANT_BENCH_CLIENT"]
started=time.monotonic()
with (HERE/f"build-{binary}.log").open("w") as log:
    result=subprocess.run(command,stdout=log,stderr=subprocess.STDOUT)
(HERE/f"build-{binary}.json").write_text(json.dumps(dict(command=command,returncode=result.returncode,
    seconds=time.monotonic()-started),indent=2)+"\n")
if result.returncode:
    raise RuntimeError("Pinning driver build failed")
print(binary,hashlib.sha256((HERE/"bin"/binary).read_bytes()).hexdigest(),flush=True)
