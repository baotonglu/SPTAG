import bisect
import csv
import json
import os
from pathlib import Path
import statistics
import struct

from importlib.machinery import SourceFileLoader

HERE=Path(os.environ.get("DIAG_RESULTS_ROOT",Path(__file__).resolve().parent))
controls=SourceFileLoader("analysis_controls",str(Path(__file__).with_name("analyze-controls.py"))).load_module()
load,text=controls.load,controls.text


def main():
    serial=bool(os.environ.get("DIAG_SERIAL_ANALYSIS"))
    method=json.loads((HERE/("serial-method.json" if serial else "stage-method-v2.json")).read_text())
    repeats=int(os.environ.get("STAGE_ANALYZE_REPEATS","3"))
    windows={}
    trace_path=HERE/"query-trace.i32"
    if not trace_path.exists():
        trace_path=HERE.parent/"serving-multitenant-20261110/input/query-trace.i32"
    trace=list(struct.unpack("<160000i",trace_path.read_bytes()[8:]))[:10000]
    for label,workers,cpus,pool in method["cases"]:
        for repeat in range(1,repeats+1):
            name=f"{'' if serial else 'stage2-'}{label}-r{repeat}"
            job=HERE/"jobs"/name
            assert json.loads((job/"record.json").read_text())["returncode"]==0
            p=load(job/"profile.csv")
            driver=sorted((r for r in p if r["kind"]=="D" and r["phase"]==1),key=lambda r:r["t0"])
            assert [r["query"] for r in driver]==trace[:len(driver)]
            raw=list(csv.DictReader(text(job/"requests.csv").splitlines()))
            assert len(raw)==len(driver) and all(r["success"]=="1" for r in raw)
            for r,d in zip(raw,driver):
                assert int(r["query"])==d["query"] and abs(float(r["ms"])-(d["t6"]-d["t0"])/1e6)<1e-7
            clients={(r["worker"],r["query"]):r for r in p if r["kind"]=="C" and r["phase"]==1}
            executors={(r["worker"],r["query"]):r for r in p if r["kind"]=="X" and r["phase"]==1}
            servers={}
            if workers and not serial:
                assert json.loads((HERE/"servers"/name/"record.json").read_text())["returncode"]==0
                p=load(HERE/"servers"/name/"profile.csv")
                servers={r["resource"]:r for r in p if r["kind"]=="S"}
            indexed={}
            for r in p:
                if r["kind"] in ("I","W","L","H"):
                    indexed.setdefault((r["tid"],r["kind"]),[]).append(r)
            for key,rows in indexed.items():
                rows.sort(key=lambda r:r["t0"])
            timestamps={key:[r["t0"] for r in rows] for key,rows in indexed.items()}
            result=[r for r in csv.reader(text(job/"results.csv").splitlines()) if r[:2]==["query","all"]][-1]
            assert int(result[5])==0
            windows[name]=dict(driver=driver,clients=clients,servers=servers,executors=executors,indexed=indexed,timestamps=timestamps,
                qps=float(result[6]),p50=float(result[7]))
    prefix=min(len(w["driver"]) for w in windows.values())
    reference=next(iter(windows.values()))["driver"][:prefix]
    groups={}
    for label,workers,cpus,pool in method["cases"]:
        runs=[]
        for repeat in range(1,repeats+1):
            name=f"{'' if serial else 'stage2-'}{label}-r{repeat}"
            run=windows[name]
            values={}
            fresh=0
            pointers,head_pointers,tids,cpuset=set(),set(),set(),set()
            counts=[]
            for offset,d in enumerate(run["driver"][:prefix]):
                assert d["query"]==reference[offset]["query"] and d["resource"]==reference[offset]["resource"]
                start,end,tid=d["t0"],d["t6"],d["tid"]
                cpu=d["cpu_ns"]
                cpu_id=d["cpu"]
                if workers and not serial:
                    c=run["clients"][(d["worker"],d["query"])]
                    s=run["servers"][c["resource"]]
                    assert c["t2"]<=s["t0"]<=s["t1"]<=s["t2"]<=s["t3"]<=s["t5"]<=c["t3"]<=c["t4"]<=c["t5"]<=c["t6"]
                    start,end,tid=s["t2"],s["t3"],s["tid"]
                    cpu=s["cpu_ns"]
                    cpu_id=s["cpu"]
                if serial:
                    s=run["executors"][(d["worker"],d["query"])]
                    start,end,tid=s["t0"],s["t6"],s["tid"]
                    cpu=s["cpu_ns"]
                    cpu_id=s["cpu"]
                    assert d["t0"]<=start<=end<=d["t6"]

                def inside(kind,left,right):
                    key=tid,kind
                    ts=run["timestamps"][key]
                    rows=run["indexed"][key]
                    return rows[bisect.bisect_left(ts,left):bisect.bisect_left(ts,right)]

                indexes=inside("I",start,end)
                assert len(indexes)==1,(name,offset,len(indexes))
                i=indexes[0]
                assert start<=i["t0"]<=i["t1"]<=i["t2"]<=i["t3"]<=i["t4"]<=end
                workspaces=inside("W",i["t0"],i["t4"])
                layers=inside("L",i["t0"],i["t4"])
                assert len(workspaces)==1 and len(layers)==2
                w=workspaces[0]
                heads=inside("H",i["t0"],i["t4"])
                assert len(heads)==1
                h=heads[0]
                assert w["resource"]==int(pool in ("spann","both"))
                assert h["resource"]==int(pool in ("head","both"))
                head_pointers.add(h["t3"])
                assert w["t0"]<=w["t1"]<=w["t2"]<=w["t6"]
                assert all(l["t0"]<=l["t1"]<=l["t2"] for l in layers)
                assert sorted(l["t4"] for l in layers)==[0,1]
                fresh+=w["t4"]
                pointers.add(w["t3"]); tids.add(tid); cpuset.add(cpu_id)
                counts.append([(l["t4"],l["t5"],l["t6"]) for l in layers])
                query_metrics=dict(total_ms=(d["t6"]-d["t0"])/1e6,search_ms=(end-start)/1e6,
                    search_cpu_ms=cpu/1e6,allocation_ms=(i["t1"]-i["t0"])/1e6,
                    head_ms=(i["t2"]-i["t1"])/1e6,disk_ms=(i["t3"]-i["t2"])/1e6,
                    finalization_ms=(i["t4"]-i["t3"])/1e6,
                    workspace_get_ms=(w["t1"]-w["t0"])/1e6,
                    workspace_init_ms=(w["t2"]-w["t1"])/1e6,
                    setup_ms=w["t5"]/1e6,
                    multiget_ms=sum(l["t1"]-l["t0"] for l in layers)/1e6,
                    posting_loop_ms=sum(l["t2"]-l["t1"] for l in layers)/1e6,
                    reported_comp_ms=sum(l["t3"] for l in layers)/1e6)
                query_metrics["outside_ms"]=query_metrics["total_ms"]-query_metrics["search_ms"]
                for key,value in query_metrics.items():
                    assert value>=0
                    values.setdefault(key,[]).append(value)
            if label.endswith("-cpu2"):
                assert cpuset=={2}
            if pool in ("spann","both"):
                assert len(pointers)==1
            if pool in ("head","both"):
                assert len(head_pointers)==1
            runs.append(dict(name=name,qps=run["qps"],p50_ms=run["p50"],measured_queries=len(run["driver"]),
                matched_prefix=prefix,means={k:statistics.mean(v) for k,v in values.items()},
                fresh_workspaces=fresh,distinct_workspaces=len(pointers),
                distinct_head_workspaces=len(head_pointers),search_threads=len(tids),cpus=sorted(cpuset)))
            if "reference_counts" not in locals():
                reference_counts=counts
            assert counts==reference_counts,(name,"search work differs")
        groups[label]=dict(runs=runs,median_qps=statistics.median(r["qps"] for r in runs),
            means={k:statistics.mean(r["means"][k] for r in runs) for k in runs[0]["means"]})
    report=dict(method=method,matched_prefix=prefix,groups=groups,
        validated_requests=sum(len(w["driver"]) for w in windows.values()),
        validation="All requests successful; raw latency, query trace, RPC joins, index/layer/workspace interval nesting verified. Matched prefixes have identical result ID+distance hashes and identical per-layer scanned-element/logical-page counts.")
    (HERE/os.environ.get("STAGE_OUTPUT","stage-results.json")).write_text(json.dumps(report,indent=2)+"\n")
    for label,g in groups.items():
        print(label,"QPS",g["median_qps"],g["means"],"fresh",[r["fresh_workspaces"] for r in g["runs"]],
            "workspace_count",[r["distinct_workspaces"] for r in g["runs"]])


if __name__=="__main__":
    main()
