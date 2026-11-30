import json
import os
from pathlib import Path
import shutil
import subprocess
import time

HERE=Path(__file__).resolve().parent
REPO=Path("/home/baotonglu/SPTAG")
flags=["g++","-std=gnu++20","-O3","-DNDEBUG","-fopenmp","-fno-omit-frame-pointer","-fPIC",
       "-include",str(HERE/"overlay/inc/Core/Common/WorkSpace.h"),
       "-DTBB","-DROCKSDB","-DNUMA","-I",str(HERE/"overlay"),"-I",str(HERE/"source"),
       "-I",str(REPO/"AnnService"),"-I",str(REPO/"AnnService/inc/Core/SPANN"),
       "-I",str(REPO/"AnnService/inc/Core/Common"),
       "-I",str(REPO/"ThirdParty/zstd/lib")]
objects=[]
for name in ("SPANNIndex","BKTIndex"):
    obj=HERE/f"{name}.cpp.o"
    command=["nice","-n","10","taskset","-c","0-3",*flags,"-c",str(HERE/f"source/{name}.cpp"),"-o",str(obj)]
    started=time.monotonic()
    with (HERE/f"build-{name}.log").open("w") as log:
        p=subprocess.run(command,stdout=log,stderr=subprocess.STDOUT)
    (HERE/f"build-{name}.json").write_text(json.dumps(dict(command=command,returncode=p.returncode,
         seconds=time.monotonic()-started),indent=2)+"\n")
    if p.returncode:
        raise RuntimeError(name)
    objects.append(obj)
archive=HERE/"libcore-rotation.a"
shutil.copy2(REPO/"Release/libSPTAGLibStatic.a",archive)
subprocess.run(["ar","r",str(archive),*map(str,objects)],check=True)
subprocess.run(["python3",str(HERE/"build-pin.py")],check=True,
               env=dict(os.environ,ROOT_CORE_ARCHIVE=str(archive),ROOT_BIN="rotation-driver"))
