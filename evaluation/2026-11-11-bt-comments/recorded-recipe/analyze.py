import csv
import gzip
import json
import os
import statistics
from pathlib import Path

import numpy as np

HERE = Path(os.environ.get("RPC_PROFILE_ROOT", Path(__file__).resolve().parent))
PRIOR = HERE.parent / "serving-multitenant-20261110"


def text(path):
    return path.read_text() if path.exists() else gzip.decompress(Path(str(path) + ".gz").read_bytes()).decode()


def load(path):
    rows = list(csv.DictReader(text(path).splitlines()))
    for row in rows:
        for key in row:
            if key != "kind":
                row[key] = int(row[key])
    return rows


def dist(values):
    a = np.array(values)
    assert len(a) and np.isfinite(a).all() and (a >= 0).all()
    return dict(mean=float(a.mean()), p50=float(np.percentile(a, 50)),
                p99=float(np.percentile(a, 99)), max=float(a.max()))


def main():
    complete = json.loads((HERE / "complete.json").read_text())
    groups = ("inproc-c1", "cpp-c1-w16", "cpp-c1-w1", "inproc-c16", "cpp-c16-w16")
    selected_names = json.loads((HERE / "selected-runs.json").read_text())
    all_runs = {}
    trace_path = HERE / "query-trace.i32"
    if not trace_path.exists():
        trace_path = PRIOR / "input/query-trace.i32"
    trace = np.fromfile(trace_path, dtype="<i4", offset=8).reshape(16, 10000)
    for group in groups:
        for repeat in range(1, 4):
            name = f"{group}-r{repeat}"
            actual = selected_names[name]
            directory = HERE / "jobs" / actual
            profile = load(directory / "profile.csv")
            driver = [r for r in profile if r["kind"] == "D" and r["phase"] == 1]
            clients = {r["resource"]: r for r in profile if r["kind"] == "C" and r["phase"] == 1}
            ordered = {}
            for worker in sorted(set(r["worker"] for r in driver)):
                ordered[worker] = sorted((r for r in driver if r["worker"] == worker), key=lambda r: r["t0"])
                assert [r["query"] for r in ordered[worker]] == trace[worker, :len(ordered[worker])].tolist()
            raw = list(csv.DictReader(text(directory / "requests.csv").splitlines()))
            assert len(raw) == len(driver)
            raw_map = {(int(r["thread"]), int(r["query"])): r for r in raw}
            assert len(raw_map) == len(raw)
            for row in driver:
                plain = raw_map[(row["worker"], row["query"])]
                assert plain["success"] == "1"
                assert abs(float(plain["ms"]) - (row["t6"] - row["t0"]) / 1e6) < 1e-7
            server = {}
            if clients:
                server = {r["resource"]: r for r in load(HERE / "servers" / actual / "profile.csv")}
                assert len(clients) == len(driver)
                assert set(clients) <= set(server)
            aggregate = [r for r in csv.reader(text(directory / "results.csv").splitlines()) if r[:2] == ["query", "all"]][-1]
            assert int(aggregate[5]) == 0
            all_runs[name] = dict(ordered=ordered, clients=clients, server=server,
                                 qps=float(aggregate[6]), p50_ms=float(aggregate[7]),
                                 p99_ms=float(aggregate[9]), requests=len(driver))
    prefix = {}
    for tag in ("c1", "c16"):
        prefix[tag] = min(len(rows) for name, run in all_runs.items() if name.split("-")[1] == tag
                          for rows in run["ordered"].values())
    summary = {}
    measured = 0
    for group in groups:
        runs = []
        for repeat in range(1, 4):
            name = f"{group}-r{repeat}"
            run = all_runs[name]
            tag = "c16" if "-c16" in group else "c1"
            selected = [r for rows in run["ordered"].values() for r in rows[:prefix[tag]]]
            metrics = {"driver_ms": [(r["t6"] - r["t0"]) / 1e6 for r in selected],
                       "driver_cpu_ms": [r["cpu_ns"] / 1e6 for r in selected]}
            server_tids, server_cpus = set(), set()
            if run["clients"]:
                by_query = {(r["worker"], r["query"]): r for r in run["clients"].values()}
                stages = {k: [] for k in ("client_encode", "client_packet", "request_transit",
                          "server_queue", "server_decode", "manager_search", "server_response",
                          "response_transit", "client_decode", "client_callback", "client_wakeup",
                          "rpc_total", "manager_cpu")}
                for d in selected:
                    c = by_query[(d["worker"], d["query"])]
                    s = run["server"][c["resource"]]
                    server_tids.add(s["tid"])
                    server_cpus.add(s["cpu"])
                    values = [
                        c["t1"] - c["t0"], c["t2"] - c["t1"],
                        s["t0"] - c["t2"], s["t1"] - s["t0"],
                        s["t2"] - s["t1"], s["t3"] - s["t2"],
                        s["t5"] - s["t3"], c["t3"] - s["t5"],
                        c["t4"] - c["t3"], c["t5"] - c["t4"], c["t6"] - c["t5"],
                    ]
                    assert all(v >= 0 for v in values), (name, c["resource"], values)
                    assert sum(values) == c["t6"] - c["t0"]
                    for key, value in zip(list(stages)[:11], values):
                        stages[key].append(value / 1e6)
                    stages["rpc_total"].append((c["t6"] - c["t0"]) / 1e6)
                    stages["manager_cpu"].append(s["cpu_ns"] / 1e6)
                metrics.update({k + "_ms": v for k, v in stages.items()})
            runs.append(dict(name=name, selected_requests=len(selected), measured_requests=run["requests"],
                             qps=run["qps"], p50_ms=run["p50_ms"], p99_ms=run["p99_ms"],
                             server_threads=len(server_tids), server_cpus=len(server_cpus),
                             paired_prefix_metrics={k: dist(v) for k, v in metrics.items()}))
            measured += run["requests"]
        keys = runs[0]["paired_prefix_metrics"]
        summary[group] = dict(runs=runs, median_qps=statistics.median(r["qps"] for r in runs),
                             median_p50_ms=statistics.median(r["p50_ms"] for r in runs),
                             paired_prefix_mean_ms={k: statistics.mean(r["paired_prefix_metrics"][k]["mean"] for r in runs)
                                                    for k in keys})
    a = summary["inproc-c1"]["paired_prefix_mean_ms"]["driver_ms"]
    b = summary["cpp-c1-w16"]["paired_prefix_mean_ms"]
    c = summary["cpp-c1-w1"]["paired_prefix_mean_ms"]
    report = dict(method=complete, groups=summary, paired_prefix_per_worker=prefix,
                  validation=dict(measured_requests=measured, request_ids_and_stage_order_verified=True,
                                  raw_latency_matches_driver_timestamps=True, stage_sums_exact=True,
                                  matched_query_prefixes_across_paths=True),
                  c1_explanation=dict(inproc_ms=a, rpc_w16_ms=b["driver_ms"],
                       w16_manager_ms=b["manager_search_ms"], w16_manager_cpu_ms=b["manager_cpu_ms"],
                       w16_extra_search_ms=b["manager_search_ms"] - a,
                       w16_outside_search_ms=b["driver_ms"] - b["manager_search_ms"],
                       w1_manager_ms=c["manager_search_ms"], w1_driver_ms=c["driver_ms"]),
                  limitations=["No hardware perf counters: perf_event_paranoid=4 rejected task-clock",
                      "Timing instrumentation and worker-count ablation, not a hardware cache-miss attribution",
                      "Independent current-host follow-up, not a retroactive profile of original windows",
                      "Same fixture and dynamic RocksDB linkage; copied diagnostic sources only, no production changes",
                      "Warmup 5s, measurement 10s; full-window QPS separate from matched-prefix stage means"])
    report["limitations"].append("One C16 server aborted in legacy endpoint logging during shutdown; excluded and retried after disconnect drain")
    report["validation"]["paired_driver_requests"] = sum(
        r["selected_requests"] for group in summary.values() for r in group["runs"])
    report["validation"]["paired_rpc_requests_with_exact_stage_closure"] = sum(
        r["selected_requests"] for name, group in summary.items() if name.startswith("cpp") for r in group["runs"])
    output = Path(os.environ.get("RPC_PROFILE_RESULT", HERE / "results.json"))
    output.write_text(json.dumps(report, indent=2) + "\n")
    print("C1 explanation", report["c1_explanation"])
    print("PREFIX", prefix)
    for group, value in summary.items():
        print(group, "QPS", value["median_qps"], "p50", value["median_p50_ms"],
              "stages", value["paired_prefix_mean_ms"],
              "server threads", [r["server_threads"] for r in value["runs"]])


if __name__ == "__main__":
    main()
