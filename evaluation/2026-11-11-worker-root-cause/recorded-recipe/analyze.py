import bisect
import csv
import gzip
import json
import os
from pathlib import Path
import statistics
import struct

HERE=Path(os.environ.get("ROOT_RESULTS",Path(__file__).resolve().parent))


def text(path):
    return path.read_text() if path.exists() else gzip.decompress(Path(str(path)+".gz").read_bytes()).decode()


def load(path):
    return [{k:int(v) if k!="kind" else v for k,v in row.items()}
            for row in csv.DictReader(text(path).splitlines())]


def main():
    campaigns=os.environ.get("ROOT_CAMPAIGNS","arena,pin,rotation").split(",")
    repeats=int(os.environ.get("ROOT_REPEATS","3"))
    methods={c:json.loads((HERE/f"{c}-method.json").read_text()) for c in campaigns}
    trace_path=HERE/"query-trace.i32"
    if not trace_path.exists():
        trace_path=HERE.parent/"serving-multitenant-20261110/input/query-trace.i32"
    trace=list(struct.unpack("<160000i",trace_path.read_bytes()[8:]))[:10000]
    windows={}
    for campaign,method in methods.items():
        for case in method["cases"]:
            label=case[0]
            for repeat in range(1,repeats+1):
                name=f"{campaign}-{label}-r{repeat}"
                job=HERE/"jobs"/name
                assert json.loads((job/"record.json").read_text())["returncode"]==0
                p=load(job/"profile.csv")
                driver=sorted((r for r in p if r["kind"]=="D" and r["phase"]==1),key=lambda r:r["t0"])
                assert [r["query"] for r in driver]==trace[:len(driver)]
                executors={(r["worker"],r["query"]):r for r in p if r["kind"]=="X" and r["phase"]==1}
                assert len(executors)==len(driver)
                raw=list(csv.DictReader(text(job/"requests.csv").splitlines()))
                assert len(raw)==len(driver) and all(r["success"]=="1" for r in raw)
                for r,d in zip(raw,driver):
                    assert int(r["query"])==d["query"] and abs(float(r["ms"])-(d["t6"]-d["t0"])/1e6)<1e-7
                indexed={}
                for row in p:
                    if row["kind"] in ("I","W","H","L","T"):
                        indexed.setdefault((row["tid"],row["kind"]),[]).append(row)
                for rows in indexed.values():
                    rows.sort(key=lambda r:r["t0"])
                timestamps={key:[r["t0"] for r in rows] for key,rows in indexed.items()}
                result=[r for r in csv.reader(text(job/"results.csv").splitlines()) if r[:2]==["query","all"]][-1]
                assert int(result[5])==0
                windows[name]=dict(driver=driver,executors=executors,indexed=indexed,timestamps=timestamps,
                    affinity={r["tid"]:r for r in p if r["kind"]=="A"},
                    qps=float(result[6]),p50_ms=float(result[7]))
    prefix=min(len(w["driver"]) for w in windows.values())
    reference=next(iter(windows.values()))["driver"][:prefix]
    groups={}
    reference_counts=None
    for campaign,method in methods.items():
        for case in method["cases"]:
            label=case[0]
            runs=[]
            for repeat in range(1,repeats+1):
                name=f"{campaign}-{label}-r{repeat}"
                w=windows[name]
                metrics={}
                tids,cpus,pointers,head_pointers,hashes,head_hashes=set(),set(),set(),set(),set(),set()
                head_bytes,span_bytes=set(),set()
                fresh=0
                by_thread={}
                counts=[]
                calibration=[]
                for offset,d in enumerate(w["driver"][:prefix]):
                    assert (d["query"],d["resource"])==(reference[offset]["query"],reference[offset]["resource"])
                    x=w["executors"][(d["worker"],d["query"])]
                    start,end,tid=x["t0"],x["t6"],x["tid"]
                    assert d["t0"]<=start<=end<=d["t6"]

                    def inside(kind,left,right):
                        key=tid,kind
                        rows=w["indexed"].get(key,[])
                        stamps=w["timestamps"].get(key,[])
                        return rows[bisect.bisect_left(stamps,left):bisect.bisect_left(stamps,right)]

                    indexes=inside("I",start,end)
                    assert len(indexes)==1
                    i=indexes[0]
                    assert start<=i["t0"]<=i["t1"]<=i["t2"]<=i["t3"]<=i["t4"]<=end
                    wr=inside("W",i["t0"],i["t4"])
                    hr=inside("H",i["t0"],i["t4"])
                    layers=inside("L",i["t0"],i["t4"])
                    assert len(wr)==len(hr)==1 and len(layers)==2
                    ws,head=wr[0],hr[0]
                    assert sorted(l["t4"] for l in layers)==[0,1]
                    counts.append([(l["t4"],l["t5"],l["t6"]) for l in layers])
                    pointers.add(ws["t3"]);head_pointers.add(head["t3"])
                    tids.add(tid);cpus.add(x["cpu"])
                    by_thread.setdefault(tid,set()).update((x["cpu"],x["end_cpu"]))
                    fresh+=ws["t4"]
                    if campaign=="rotation":
                        tr=inside("T",i["t0"],i["t4"])
                        assert len(tr)==1
                        hashes.add(tr[0]["t1"]);head_hashes.add(head["t4"])
                        span_bytes.add(tr[0]["t2"]);head_bytes.add(head["t5"])
                        count=case[1] or 1
                        share=case[2]
                        assert ws["resource"]==head["resource"]==(2 if case[1] else 0)
                        assert tr[0]["t3"]==int(share in ("spann","both"))
                        assert head["t6"]==int(share in ("head","both"))
                    if x["t1"]:
                        assert x["t1"]<=x["t2"]<=start<=end<=x["t3"]<=x["t4"]
                        calibration.append(((x["t2"]-x["t1"])/1e3,(x["t4"]-x["t3"])/1e3))
                    values=dict(total_ms=(d["t6"]-d["t0"])/1e6,search_ms=(end-start)/1e6,
                        search_cpu_ms=x["cpu_ns"]/1e6,allocation_ms=(i["t1"]-i["t0"])/1e6,
                        head_ms=(i["t2"]-i["t1"])/1e6,head_workspace_rent_ms=(head["t1"]-head["t0"])/1e6,
                        disk_ms=(i["t3"]-i["t2"])/1e6,span_setup_ms=ws["t5"]/1e6,
                        multiget_ms=sum(l["t1"]-l["t0"] for l in layers)/1e6,
                        posting_loop_ms=sum(l["t2"]-l["t1"] for l in layers)/1e6)
                    values["outside_ms"]=values["total_ms"]-values["search_ms"]
                    for key,value in values.items():
                        assert value>=0
                        metrics.setdefault(key,[]).append(value)
                if reference_counts is None:
                    reference_counts=counts
                assert counts==reference_counts,(name,"search work differs")
                assert fresh==0
                if campaign=="pin" and "DIAG_PIN_EACH" in case[2]:
                    assert len(tids)==len(cpus)==16
                    assert all(len(s)==1 for s in by_thread.values())
                    for tid,s in by_thread.items():
                        cpu=next(iter(s))
                        assert w["affinity"][tid]["t0"]==1<<cpu and w["affinity"][tid]["resource"]==cpu
                if campaign=="rotation":
                    assert len(tids)==1 and cpus=={2}
                    assert all(s=={2} for s in by_thread.values())
                    assert len(pointers)==len(head_pointers)==count
                    assert len(hashes)==(1 if share in ("spann","both") else count)
                    assert len(head_hashes)==(1 if share in ("head","both") else count)
                    assert len(head_bytes)==len(span_bytes)==1
                record=dict(name=name,qps=w["qps"],p50_ms=w["p50_ms"],matched_prefix=prefix,
                    measured_queries=len(w["driver"]),means={k:statistics.mean(v) for k,v in metrics.items()},
                    search_threads=len(tids),cpus=sorted(cpus),cpu_sets_per_thread={str(k):sorted(v) for k,v in by_thread.items()},
                    span_workspaces=len(pointers),head_workspaces=len(head_pointers),fresh_workspaces=fresh)
                if campaign=="rotation":
                    record.update(span_hashes=len(hashes),head_hashes=len(head_hashes),
                                  span_hash_bytes=next(iter(span_bytes)),head_hash_bytes=next(iter(head_bytes)))
                if calibration:
                    record["calibration_pre_us"]=statistics.median(c[0] for c in calibration)
                    record["calibration_post_us"]=statistics.median(c[1] for c in calibration)
                runs.append(record)
            groups[f"{campaign}-{label}"]=dict(runs=runs,median_qps=statistics.median(r["qps"] for r in runs),
                means={k:statistics.mean(r["means"][k] for r in runs) for k in runs[0]["means"]})
    report=dict(methods=methods,successful_windows=len(windows),matched_prefix=prefix,
        validated_requests=sum(len(w["driver"]) for w in windows.values()),groups=groups,
        validation=dict(raw_latencies_and_query_trace_verified=True,result_id_and_distance_hashes_equal=True,
            layer_element_and_logical_page_counts_equal=True,stage_nesting_verified=True,
            warm_workspace_recreation_count=0,actual_affinity_and_rotated_workspace_and_hash_identities_verified=True))
    Path(os.environ.get("ROOT_OUTPUT",HERE/"results.json")).write_text(json.dumps(report,indent=2)+"\n")
    for label,g in groups.items():
        print(label,"QPS",g["median_qps"],g["means"],flush=True)


if __name__=="__main__":
    main()
