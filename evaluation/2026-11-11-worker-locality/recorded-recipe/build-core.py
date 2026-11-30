import json
import os
from pathlib import Path
import shutil
import subprocess
import time

HERE = Path(__file__).resolve().parent
REPO = Path("/home/baotonglu/SPTAG")
flags = ["g++", "-std=gnu++20", "-O3", "-DNDEBUG", "-fopenmp", "-fno-omit-frame-pointer", "-fPIC",
         "-DTBB", "-DROCKSDB", "-DNUMA", "-I", str(HERE / "overlay"), "-I", str(HERE / "source"),
         "-I", str(REPO / "AnnService"), "-I", str(REPO / "AnnService/inc/Core/SPANN"),
         "-I", str(REPO / "ThirdParty/zstd/lib")]
objects = []
for name in ("SPANNIndex", "BKTIndex"):
    obj = HERE / f"{name}.cpp.o"
    command = ["nice", "-n", "10", "taskset", "-c", "0-3", *flags, "-c",
               str(HERE / f"source/{name}.cpp"), "-o", str(obj)]
    started = time.monotonic()
    with (HERE / f"build-{name}.log").open("w") as log:
        result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT)
    (HERE / f"build-{name}.json").write_text(json.dumps(dict(command=command, returncode=result.returncode,
         seconds=time.monotonic()-started), indent=2) + "\n")
    if result.returncode:
        raise RuntimeError(name)
    objects.append(obj)
archive = HERE / "libcore-stage.a"
shutil.copy2(REPO / "Release/libSPTAGLibStatic.a", archive)
subprocess.run(["ar", "r", str(archive), *map(str, objects)], check=True)
subprocess.run(["python3", str(HERE / "build.py")], check=True,
               env=dict(os.environ, DIAG_CORE_ARCHIVE=str(archive), DIAG_BIN_PREFIX="stage-"))
