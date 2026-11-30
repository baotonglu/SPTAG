import csv
import importlib.util
from pathlib import Path

HERE=Path(__file__).resolve().parent
OLD=HERE.parent/"worker-cause-20261111"
spec=importlib.util.spec_from_file_location("controls",OLD/"controls.py")
controls=importlib.util.module_from_spec(spec)
spec.loader.exec_module(controls)
controls.HERE=HERE
controls.BIN_PREFIX="pin-"


def main():
    cases=[("one-pinned",1,{"DIAG_SEARCH_CPU":"2"}),
           ("sixteen-free",16,{}),
           ("sixteen-pinned",16,{"DIAG_PIN_EACH":"1"}),
           ("sixteen-pinned-pool",16,{"DIAG_PIN_EACH":"1","DIAG_WORKSPACE_POOL":"both"})]
    original=dict(controls.ENV)
    controls.save(HERE/"pin-method.json",dict(cases=cases,repetitions=3,warmup_s=5,measurement_s=8,
        concurrency=1,allowed_cpus="0-15",transport="No TCP. Each pinned worker has a unique CPU, verified with sched_getaffinity and per-query start/end CPU."))
    for repeat in range(1,4):
        order=cases[repeat-1:]+cases[:repeat-1]
        for label,workers,env in order:
            controls.ENV=dict(original,DIAG_SERIAL_WORKERS=str(workers),DIAG_WORKSPACE_POOL="")
            controls.ENV.pop("DIAG_SEARCH_CPU",None)
            controls.ENV.update(env)
            name=f"pin-{label}-r{repeat}"
            controls.query(name,HERE/"node","0-15","tenant")
            rows=list(csv.DictReader((HERE/"jobs"/name/"profile.csv").open()))
            x=[r for r in rows if r["kind"]=="X" and r["phase"]=="1"]
            affinity={r["tid"]:r for r in rows if r["kind"]=="A"}
            by_thread={tid:{r["cpu"] for r in x if r["tid"]==tid} for tid in {r["tid"] for r in x}}
            if "DIAG_PIN_EACH" in env:
                assert len(by_thread)==16
                assert len({next(iter(cpus)) for cpus in by_thread.values()})==16
                assert all(len(cpus)==1 for cpus in by_thread.values())
                for tid,cpus in by_thread.items():
                    cpu=int(next(iter(cpus)))
                    assert int(affinity[tid]["resource"])==cpu
                    assert int(affinity[tid]["t0"])==1<<cpu
                assert all(r["cpu"]==r["end_cpu"] for r in x)
            print(name,"thread CPU counts",{tid:len(cpus) for tid,cpus in by_thread.items()},flush=True)
    controls.save(HERE/"pin-complete.json",dict(windows=len(cases)*3))


if __name__=="__main__":
    main()
