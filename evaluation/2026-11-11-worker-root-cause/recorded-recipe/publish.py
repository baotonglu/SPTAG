import gzip
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

HERE=Path(__file__).resolve().parent
REPO=Path("/home/baotonglu/SPTAG")
DEST=REPO/"evaluation/2026-11-11-worker-root-cause"


def copy(source,target):
    target.parent.mkdir(parents=True,exist_ok=True)
    if source.suffix==".csv":
        Path(str(target)+".gz").write_bytes(gzip.compress(source.read_bytes(),mtime=0))
    else:
        shutil.copy2(source,target)


def main():
    assert not DEST.exists(),"Refuse to replace an existing report"
    for campaign,count in (("arena",12),("pin",12),("rotation",18)):
        assert json.loads((HERE/f"{campaign}-complete.json").read_text())["windows"]==count
    results=json.loads((HERE/"results.json").read_text())
    assert results["successful_windows"]==42
    DEST.mkdir()
    copy(HERE/"results.json",DEST/"results.json")
    for campaign in ("arena","pin","rotation"):
        method=json.loads((HERE/f"{campaign}-method.json").read_text())
        for suffix in ("method.json","complete.json","log"):
            copy(HERE/f"{campaign}-{suffix}" if suffix!="log" else HERE/f"{campaign}.log",
                 DEST/(f"{campaign}-{suffix}" if suffix!="log" else f"{campaign}.log"))
        for case in method["cases"]:
            for repeat in range(1,4):
                name=f"{campaign}-{case[0]}-r{repeat}"
                for path in (HERE/"jobs"/name).iterdir():
                    if path.is_file():
                        copy(path,DEST/"jobs"/name/path.name)
    for name in ("arena.py","pin.py","rotation.py","analyze.py","build-pin.py","build-rotation.py","publish.py"):
        copy(HERE/name,DEST/"recorded-recipe"/name)
    copy(HERE.parent/"worker-cause-20261111/controls.py",DEST/"recorded-recipe/controls-prior.py")
    for name in ("serial_driver.cpp","rpc_profile.h","ClientInterface.cpp","Connection.cpp","SPANNIndex.cpp","BKTIndex.cpp","rotation_factory.h"):
        copy(HERE/"source"/name,DEST/"recorded-recipe/source"/name)
    shutil.copytree(HERE/"overlay",DEST/"recorded-recipe/overlay")
    for path in HERE.glob("build-*.json"):
        copy(path,DEST/"build"/path.name)
    for path in HERE.glob("build-*.log"):
        copy(path,DEST/"build"/path.name)
    copy(HERE.parent/"serving-multitenant-20261110/input/query-trace.i32",DEST/"query-trace.i32")
    provenance=dict(source_commit=subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),
        original_core_archive_sha256=hashlib.sha256((REPO/"Release/libSPTAGLibStatic.a").read_bytes()).hexdigest(),
        prior_instrumented_core_archive_sha256=hashlib.sha256((HERE.parent/"worker-cause-20261111/libcore-stage.a").read_bytes()).hexdigest(),
        rotation_archive_sha256=hashlib.sha256((HERE/"libcore-rotation.a").read_bytes()).hexdigest(),
        binaries={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (HERE/"bin").iterdir()},
        production_changes=False,
        cpu2_guest_l3_bytes=Path("/sys/devices/system/cpu/cpu2/cache/index3/size").read_text().strip(),
        cpu2_guest_l3_shared_cpus=Path("/sys/devices/system/cpu/cpu2/cache/index3/shared_cpu_list").read_text().strip(),
        perf_event_paranoid=Path("/proc/sys/kernel/perf_event_paranoid").read_text().strip(),
        limitations=["Shared virtual machine, three serving repeats on one fixed graph, not independent index builds.",
            "Guest CPU affinity does not imply exclusive host physical cores.",
            "Allocator and unique-core pinning controls reuse the identical prior instrumented core. Rotation controls use an isolated core copy with storage identity instrumentation and C1-only factory overrides.",
            "Hash-storage sharing and rotation controls run on one search thread pinned to CPU2. They are diagnostic interventions, not a concurrency-safe production optimization.",
            "Hash results cover five result IDs and distance bit patterns, not a new independent ground-truth recall evaluation.",
            "Cache working-set interventions and observed array capacities are not hardware cache-miss counter measurements.",
            "A local Valgrind package was downloaded without changing system packages but was not used for the reported measurements."])
    (DEST/"provenance.json").write_text(json.dumps(provenance,indent=2)+"\n")
    files=sorted(p for p in DEST.rglob("*") if p.is_file())
    (DEST/"artifacts.sha256").write_text("".join(
        f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.relative_to(DEST)}\n" for p in files))
    print("Published",len(files)+1,"files",sum(p.stat().st_size for p in DEST.rglob("*") if p.is_file()),"bytes")


if __name__=="__main__":
    main()
