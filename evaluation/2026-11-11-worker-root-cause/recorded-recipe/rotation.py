import csv
import importlib.util
from pathlib import Path

HERE=Path(__file__).resolve().parent
OLD=HERE.parent/"worker-cause-20261111"
spec=importlib.util.spec_from_file_location("controls",OLD/"controls.py")
controls=importlib.util.module_from_spec(spec)
spec.loader.exec_module(controls)
controls.HERE=HERE
controls.BIN_PREFIX="rotation-"


def main():
    cases=[("tls1",0,""),("rotate1",1,""),("rotate16",16,""),
           ("rotate16-shared-hash",16,"both"),("rotate16-shared-head-hash",16,"head"),
           ("rotate16-shared-spann-hash",16,"spann")]
    original=dict(controls.ENV)
    controls.save(HERE/"rotation-method.json",dict(cases=cases,repetitions=3,warmup_s=5,measurement_s=8,
        concurrency=1,search_threads=1,search_cpu=2,transport="No TCP. Exactly the same one search thread runs every query on CPU2; only workspace/storage identity changes.",
        hash_control="Head swaps only OptHashPosVector storage before Reset/after Search. SPANN uses existing Deduper override. Query algorithm and other workspace state stay unchanged. C1/single-tenant-only diagnostic."))
    for repeat in range(1,4):
        order=cases[repeat-1:]+cases[:repeat-1]
        for label,count,share in order:
            controls.ENV=dict(original,DIAG_SERIAL_WORKERS="1",DIAG_WORKSPACE_POOL="",DIAG_SEARCH_CPU="2")
            if count:
                controls.ENV.update(DIAG_ROTATE_KIND="both",DIAG_ROTATE_COUNT=str(count))
            if share:
                controls.ENV["DIAG_SHARE_TABLE"]=share
            name=f"rotation-{label}-r{repeat}"
            controls.query(name,HERE/"node","0-1,3-15","tenant")
            rows=list(csv.DictReader((HERE/"jobs"/name/"profile.csv").open()))
            x=[r for r in rows if r["kind"]=="X" and r["phase"]=="1"]
            assert len({r["tid"] for r in x})==1 and {r["cpu"] for r in x}=={"2"}
            assert all(r["end_cpu"]=="2" for r in x)
            active={r["tid"] for r in x}
            w=[r for r in rows if r["kind"]=="W" and r["tid"] in active and r["phase"]=="1"]
            h=[r for r in rows if r["kind"]=="H" and r["tid"] in active and r["phase"]=="1"]
            t=[r for r in rows if r["kind"]=="T" and r["tid"] in active and r["phase"]=="1"]
            assert len({r["t3"] for r in w})==(count or 1)
            assert len({r["t3"] for r in h})==(count or 1)
            assert all(r["t4"]=="0" for r in w)
            assert len({r["t4"] for r in h})==(1 if share in ("head","both") else count or 1)
            assert len({r["t1"] for r in t})==(1 if share in ("spann","both") else count or 1)
            print(name,"workspace counts",len({r["t3"] for r in w}),len({r["t3"] for r in h}),
                  "hash counts",len({r["t1"] for r in t}),len({r["t4"] for r in h}),
                  "hash bytes",sorted({int(r["t2"]) for r in t}),sorted({int(r["t5"]) for r in h}),flush=True)
    controls.save(HERE/"rotation-complete.json",dict(windows=len(cases)*3))


if __name__=="__main__":
    main()
