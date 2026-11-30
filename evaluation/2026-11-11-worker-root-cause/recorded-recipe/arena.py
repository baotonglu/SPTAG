import importlib.util
import json
from pathlib import Path
import shutil
import subprocess

HERE=Path(__file__).resolve().parent
OLD=HERE.parent/"worker-cause-20261111"
spec=importlib.util.spec_from_file_location("controls",OLD/"controls.py")
controls=importlib.util.module_from_spec(spec)
spec.loader.exec_module(controls)
controls.HERE=HERE
controls.BIN_PREFIX="arena-"


def main():
    if not (HERE/"node").exists():
        subprocess.run(["cp","-a","--reflink=auto",str(OLD/"node"),str(HERE/"node")],check=True)
    shutil.copy2(OLD/"bin/serial-driver",HERE/"bin/arena-driver")
    cases=[("base1",1,{}),("base16",16,{}),
           ("arena1-16",16,{"MALLOC_ARENA_MAX":"1"}),
           ("tcache0-16",16,{"GLIBC_TUNABLES":"glibc.malloc.tcache_count=0"})]
    original=dict(controls.ENV)
    controls.save(HERE/"arena-method.json",dict(cases=cases,repetitions=3,warmup_s=5,measurement_s=8,
        binary="Byte-identical prior serial-driver; no new search instrumentation. No TCP."))
    for repeat in range(1,4):
        order=cases[repeat-1:]+cases[:repeat-1]
        for label,workers,env in order:
            controls.ENV=dict(original,DIAG_SERIAL_WORKERS=str(workers),DIAG_WORKSPACE_POOL="",**env)
            controls.ENV.pop("DIAG_SEARCH_CPU",None)
            controls.query(f"arena-{label}-r{repeat}",HERE/"node","0-15","tenant")
    controls.save(HERE/"arena-complete.json",dict(windows=len(cases)*3))


if __name__=="__main__":
    main()
