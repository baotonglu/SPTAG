import csv
import json
import gzip
import os
from pathlib import Path
import statistics
import struct

HERE = Path(os.environ.get("DIAG_RESULTS_ROOT",Path(__file__).resolve().parent))


def text(path):
    return path.read_text() if path.exists() else gzip.decompress(Path(str(path)+".gz").read_bytes()).decode()


def load(path):
    return [{k: int(v) if k != "kind" else v for k, v in r.items()}
            for r in csv.DictReader(text(path).splitlines())]


def main():
    method = json.loads((HERE / "method.json").read_text())
    windows = {}
    trace_path=HERE/"query-trace.i32"
    if not trace_path.exists():
        trace_path=HERE.parent/"serving-multitenant-20261110/input/query-trace.i32"
    trace = list(struct.unpack("<160000i",trace_path.read_bytes()[8:]))[:10000]
    for label, workers, cpus in method["cases"]:
        for repeat in range(1, 4):
            name = f"{label}-r{repeat}-v2"
            job = HERE / "jobs" / name
            assert json.loads((job / "record.json").read_text())["returncode"] == 0
            profile = load(job / "profile.csv")
            driver = sorted((r for r in profile if r["kind"] == "D" and r["phase"] == 1), key=lambda r:r["t0"])
            assert [r["query"] for r in driver] == trace[:len(driver)]
            raw = list(csv.DictReader(text(job / "requests.csv").splitlines()))
            assert len(raw) == len(driver) and all(r["success"] == "1" for r in raw)
            for r, d in zip(raw, driver):
                assert int(r["query"]) == d["query"] and abs(float(r["ms"])-(d["t6"]-d["t0"])/1e6)<1e-7
            clients = {(r["worker"],r["query"]):r for r in profile if r["kind"]=="C" and r["phase"]==1}
            servers = {}
            if workers:
                assert json.loads((HERE/"servers"/name/"record.json").read_text())["returncode"]==0
                servers = {r["resource"]:r for r in load(HERE/"servers"/name/"profile.csv")}
                assert all(c["resource"] in servers for c in clients.values())
            result = [r for r in csv.reader(text(job/"results.csv").splitlines()) if r[:2]==["query","all"]][-1]
            assert int(result[5])==0
            windows[name] = dict(driver=driver,clients=clients,servers=servers,qps=float(result[6]),p50=float(result[7]))
    prefix = min(len(w["driver"]) for w in windows.values())
    groups = {}
    for label, workers, cpus in method["cases"]:
        runs = []
        for repeat in range(1,4):
            name=f"{label}-r{repeat}-v2"
            w=windows[name]
            values = {k:[] for k in ("total_ms","search_ms","search_cpu_ms","outside_ms")}
            tids, cpuset = set(),set()
            changes=0
            previous=None
            migrations=0
            for d in w["driver"][:prefix]:
                total=(d["t6"]-d["t0"])/1e6
                s=d
                search=total
                if workers:
                    c=w["clients"][(d["worker"],d["query"])]
                    s=w["servers"][c["resource"]]
                    assert c["t2"]<=s["t0"]<=s["t1"]<=s["t2"]<=s["t3"]<=s["t5"]<=c["t3"]<=c["t4"]<=c["t5"]<=c["t6"]
                    search=(s["t3"]-s["t2"])/1e6
                tids.add(s["tid"]); cpuset.add(s["cpu"])
                if previous is not None:
                    changes+=int(previous!=s["cpu"])
                previous=s["cpu"]
                migrations+=int(s["cpu"]!=s["end_cpu"])
                for k,v in zip(values,(total,search,s["cpu_ns"]/1e6,total-search)):
                    values[k].append(v)
            allowed = {int(c) for interval in cpus.split(",") for c in (
                range(int(interval.split("-")[0]),int(interval.split("-")[-1])+1))}
            assert cpuset<=allowed
            runs.append(dict(name=name,qps=w["qps"],p50_ms=w["p50"],measured_queries=len(w["driver"]),
                matched_prefix=prefix,means={k:statistics.mean(v) for k,v in values.items()},
                search_threads=len(tids),cpus=sorted(cpuset),between_request_cpu_changes=changes,
                within_request_cpu_changes=migrations))
        groups[label]=dict(runs=runs,median_qps=statistics.median(r["qps"] for r in runs),
            means={k:statistics.mean(r["means"][k] for r in runs) for k in runs[0]["means"]})
    report=dict(method=method,matched_prefix=prefix,groups=groups,
        validated_requests=sum(len(w["driver"]) for w in windows.values()),
        validation="Every request successful; query trace and raw latency checked; RPC stage order and joins checked; allowed CPU sets checked.")
    Path(os.environ.get("DIAG_AFFINITY_OUTPUT",HERE/"affinity-results.json")).write_text(json.dumps(report,indent=2)+"\n")
    for label,g in groups.items():
        print(label,"QPS",g["median_qps"],g["means"],"threads",[r["search_threads"] for r in g["runs"]])


if __name__=="__main__":
    main()
