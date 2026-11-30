import csv
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

HERE=Path(__file__).resolve().parent
REPO=Path("/home/baotonglu/SPTAG")
DEST=REPO/"evaluation/2026-11-11-worker-locality"


def save(path,data):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(data,indent=2)+"\n")


def copy(source,target):
    target.parent.mkdir(parents=True,exist_ok=True)
    if source.suffix==".csv":
        Path(str(target)+".gz").write_bytes(gzip.compress(source.read_bytes(),mtime=0))
    else:
        shutil.copy2(source,target)


def main():
    assert not DEST.exists(),"Refuse to replace an existing publication"
    assert json.loads((HERE/"complete.json").read_text())["windows"]==24
    assert json.loads((HERE/"stage-complete-v2.json").read_text())["windows"]==27
    assert json.loads((HERE/"serial-complete.json").read_text())["windows"]==9
    DEST.mkdir()
    for name in ("method.json","stage-method-v2.json","serial-method.json","complete.json",
                 "stage-complete-v2.json","serial-complete.json","affinity-results.json",
                 "stage-results.json","serial-results.json"):
        copy(HERE/name,DEST/name)
    names=[]
    for label,_,_ in json.loads((HERE/"method.json").read_text())["cases"]:
        names.extend(f"{label}-r{repeat}-v2" for repeat in range(1,4))
    for label,_,_,_ in json.loads((HERE/"stage-method-v2.json").read_text())["cases"]:
        names.extend(f"stage2-{label}-r{repeat}" for repeat in range(1,4))
    for label,_,_,_ in json.loads((HERE/"serial-method.json").read_text())["cases"]:
        names.extend(f"{label}-r{repeat}" for repeat in range(1,4))
    for name in names:
        for directory in ("jobs","servers"):
            source=HERE/directory/name
            if source.exists():
                for path in source.iterdir():
                    if path.is_file():
                        copy(path,DEST/directory/name/path.name)
    for name in ("controls.py","stages.py","serial.py","build.py","build-core.py",
                 "analyze-controls.py","analyze-stages.py","publish.py"):
        copy(HERE/name,DEST/"recorded-recipe"/name)
    shutil.copytree(HERE/"source",DEST/"recorded-recipe/source")
    shutil.copytree(HERE/"overlay",DEST/"recorded-recipe/overlay")
    for path in HERE.glob("build-*.json"):
        copy(path,DEST/"build"/path.name)
    for path in HERE.glob("build-*.log"):
        copy(path,DEST/"build"/path.name)
    copy(HERE.parent/"serving-multitenant-20261110/input/query-trace.i32",DEST/"query-trace.i32")
    production={
        "SPANNIndex.cpp":REPO/"AnnService/src/Core/SPANN/SPANNIndex.cpp",
        "BKTIndex.cpp":REPO/"AnnService/src/Core/BKT/BKTIndex.cpp",
        "Connection.cpp":REPO/"AnnService/src/Socket/Connection.cpp",
        "ExtraDynamicSearcher.h":REPO/"AnnService/inc/Core/SPANN/ExtraDynamicSearcher.h"}
    for name,path in production.items():
        diagnostic=HERE/("overlay/inc/Core/SPANN" if name.endswith(".h") else "source")/name
        difference=subprocess.run(["git","--no-pager","diff","--no-index",str(path),str(diagnostic)],capture_output=True)
        assert difference.returncode in (0,1)
        (DEST/"recorded-recipe"/f"{name}.patch").write_bytes(difference.stdout)
    excluded=[
        dict(name="rpc1-cpu2-r1",reason="Original Connection::Stop endpoint debug logging threw during disconnect. No successful complete profile. Excluded; v2 binaries remove only two unsafe endpoint debug log calls in copied Connection.cpp."),
        dict(name="stage-v1",reason="Pilot workspace-factory selection in LoadConfig was overwritten by managed posting-store injection. Runtime pointer validation detected 16 workspaces rather than 1. Pilot stopped; all pilot windows excluded. v2 applies selection in LoadIndexData and verifies actual factory RTTI and pointer identities in every successful window.")]
    for name in ("controls.log","stages.log","stage-method.json"):
        if (HERE/name).exists():
            copy(HERE/name,DEST/"excluded"/name)
    for directory in ("jobs","servers"):
        source=HERE/directory/"rpc1-cpu2-r1"
        if source.exists():
            for path in source.iterdir():
                if path.is_file():
                    copy(path,DEST/"excluded"/directory/source.name/path.name)
    save(DEST/"excluded/attempts.json",excluded)
    binaries={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (HERE/"bin").iterdir()}
    save(DEST/"provenance.json",dict(source_commit=subprocess.check_output(
        ["git","rev-parse","HEAD"],cwd=REPO,text=True).strip(),
        original_core_archive_sha256=hashlib.sha256((REPO/"Release/libSPTAGLibStatic.a").read_bytes()).hexdigest(),
        instrumented_core_archive_sha256=hashlib.sha256((HERE/"libcore-stage.a").read_bytes()).hexdigest(),
        binary_sha256=binaries,production_changes=False,
        production_source_sha256={str(p.relative_to(REPO)):hashlib.sha256(p.read_bytes()).hexdigest() for p in production.values()},
        original_core_linkage="system dynamic RocksDB 8.9.1, original section22 archive unchanged",
        sampled_cpu_topology=subprocess.check_output(["lscpu","-e=CPU,CORE,SOCKET,NODE,CACHE"],text=True),
        perf_event_paranoid=Path("/proc/sys/kernel/perf_event_paranoid").read_text().strip()))
    affinity=json.loads((HERE/"affinity-results.json").read_text())
    stages=json.loads((HERE/"stage-results.json").read_text())
    serial=json.loads((HERE/"serial-results.json").read_text())
    prefix=min(stages["matched_prefix"],serial["matched_prefix"])
    reference=None
    for name in names:
        if not (name.startswith("stage2-") or name.startswith("serial")):
            continue
        rows=sorted((r for r in csv.DictReader((HERE/"jobs"/name/"profile.csv").open())
                     if r["kind"]=="D" and r["phase"]=="1"),key=lambda r:int(r["t0"]))[:prefix]
        hashes=[(r["query"],r["resource"]) for r in rows]
        if reference is None:
            reference=hashes
        assert hashes==reference
    summary=dict(successful_windows=60,
        affinity=dict(windows=24,matched_prefix=affinity["matched_prefix"],groups={
            k:dict(qps=v["median_qps"],means=v["means"]) for k,v in affinity["groups"].items()}),
        stages=dict(windows=27,matched_prefix=stages["matched_prefix"],groups={
            k:dict(qps=v["median_qps"],means=v["means"]) for k,v in stages["groups"].items()}),
        no_tcp=dict(windows=9,matched_prefix=serial["matched_prefix"],groups={
            k:dict(qps=v["median_qps"],means=v["means"]) for k,v in serial["groups"].items()}),
        validation=dict(total_measured_requests=sum(r["validated_requests"] for r in (affinity,stages,serial)),
            raw_requests_and_timestamps_checked=True,matched_queries_and_layer_work_verified=True,
            result_hashes_match_across_rpc_and_no_tcp=True,result_hash_cross_study_prefix=prefix,
            actual_factory_type_and_workspace_identity_verified=True,
            search_only_cpu_affinity_verified=True),
        limitations=["Shared virtual machine, three serving repeats on one fixed graph, no independent rebuilds.",
            "CLOCK_MONOTONIC timing and thread CPU clocks; hardware performance counters unavailable.",
            "The original archive controls, instrumented-core study, and no-TCP study are separate campaigns; do not subtract their individual window QPS as additive causal percentages.",
            "Workspace-pool and CPU-affinity interventions identify execution-environment effects, not exact L1/L2/LLC miss counts, allocator costs, CPU-frequency or VM-host scheduling contributions.",
            "Search-only CPU2 cases exclude CPU2 from startup, socket and caller masks; all search workers are pinned to CPU2. These are diagnostic C1 controls, not proposed C16 defaults.",
            "SharedPoolWorkSpaceFactory is an isolated diagnostic ablation. No production factory, server defaults or scheduling code was changed.",
            "C1 means only one in-flight request throughout, including the 16-worker no-TCP controls.",
            "Result hashes cover five result IDs and distance bit patterns, not a new independent ground-truth recall evaluation."])
    save(DEST/"results.json",summary)
    paths=sorted(p for p in DEST.rglob("*") if p.is_file())
    (DEST/"artifacts.sha256").write_text("".join(
        f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.relative_to(DEST)}\n" for p in paths))
    print("Published",len(paths)+1,"files",sum(p.stat().st_size for p in DEST.rglob("*") if p.is_file()),"bytes")


if __name__=="__main__":
    main()
