#!/usr/bin/env python3
"""Verify raw serving timings and summarize the completed fixed-fixture study."""

import configparser
import csv
import json
import math
from pathlib import Path
import re
import statistics
import sys

import numpy as np

ROOT = Path(__file__).resolve().parent
REPO = Path("/home/baotonglu/SPTAG")
sys.path.insert(0, str(REPO / "Test"))
import sift_benchmark as sift

QUERY_KEYS = ("threads", "seconds", "completed", "errors", "qps", "p50_ms", "p95_ms", "p99_ms",
              "elapsed_with_drain_s", "cpu_cores", "peak_rss_kib")
CACHE_KEYS = ("hits", "misses", "loads", "evictions", "snapshot_bytes", "last_load_ms", "last_eviction_ms")
CLIENT = re.compile(r"client-c(1|16)-r([123])-(inproc|cpp|python)$")
MULTI = re.compile(r"(multi|pressure)-(.+)-(uniform|hot)-r([123])-(direct|tenant)$")


def parse(path):
    phases = {}
    phase = None
    with path.open() as stream:
        for line in stream:
            if line.startswith("# warmup"):
                phase = "warmup"
                phases[phase] = {"queries": {}, "cache": {}}
            elif line.startswith("# measured"):
                phase = "measured"
                phases[phase] = {"queries": {}, "cache": {}}
            elif line.startswith("query,"):
                row = next(csv.reader([line]))
                assert len(row) == 13 and phase
                phases[phase]["queries"][row[1]] = dict(zip(QUERY_KEYS, map(float, row[2:])))
            elif line.startswith("cache,"):
                row = next(csv.reader([line]))
                phases[phase]["cache"][row[1]] = dict(zip(CACHE_KEYS, map(float, row[2:])))
            elif line.startswith("node,"):
                phases[phase]["node"] = list(map(int, line.strip().split(",")[1:]))
    assert set(phases) == {"warmup", "measured"}
    return phases


def verify_raw(path, phases, trace, expected_seconds=30):
    measured = phases["measured"]["queries"]
    offsets = [0] * len(trace)
    latencies = {name: [] for name in measured}
    counts = {name: 0 for name in measured}
    total = 0
    with path.open() as stream:
        for row in csv.DictReader(stream):
            thread, query = int(row["thread"]), int(row["query"])
            assert 0 <= thread < int(measured["all"]["threads"])
            assert query == trace[thread, offsets[thread] % trace.shape[1]]
            offsets[thread] += 1
            assert int(row["success"]) == 1
            name, ms = row["tenant"], float(row["ms"])
            assert name in latencies and math.isfinite(ms) and ms >= 0
            window = int(row["in_window"])
            assert window in (0, 1)
            for key in ("all", name):
                counts[key] += window
                latencies[key].append(ms)
            total += 1
    for name, reported in measured.items():
        assert reported["errors"] == 0 and reported["seconds"] == expected_seconds
        assert counts[name] == reported["completed"]
        assert math.isclose(reported["qps"], counts[name] / expected_seconds, rel_tol=1e-8)
        values = sorted(latencies[name])
        assert values
        for key, p in (("p50_ms", .5), ("p95_ms", .95), ("p99_ms", .99)):
            actual = values[min(len(values) - 1, int(p * len(values)))]
            assert math.isclose(actual, reported[key], rel_tol=1e-8, abs_tol=1e-6), (path, key)
    assert sum(count for key, count in counts.items() if key != "all") == counts["all"]
    return total


def medians(rows):
    return {key: statistics.median(row[key] for row in rows) for key in QUERY_KEYS}


def summarize(rows):
    assert len(rows) == 3 and {row["repeat"] for row in rows} == {1, 2, 3}
    aggregate = medians([row["metrics"] for row in rows])
    return {"median": aggregate,
            "qps_range": [min(row["metrics"]["qps"] for row in rows), max(row["metrics"]["qps"] for row in rows)],
            "p99_range_ms": [min(row["metrics"]["p99_ms"] for row in rows), max(row["metrics"]["p99_ms"] for row in rows)],
            "runs": [row["name"] for row in rows],
            "per_tenant_medians": {name: medians([row["per_tenant"][name] for row in rows])
                                   for name in rows[0]["per_tenant"]},
            "loads_median": statistics.median(row["cache_delta"]["loads"] for row in rows),
            "evictions_median": statistics.median(row["cache_delta"]["evictions"] for row in rows)}


def settings(cases):
    reports = {}
    for case in cases:
        paths = sorted((ROOT / "nodes" / case["name"]).glob("work-*/index-*/indexloader.ini"))
        assert len(paths) == case["tenants"], (case["name"], len(paths))
        sizes = []
        for path in paths:
            ini = configparser.ConfigParser(interpolation=None, strict=False)
            ini.read(path)
            sizes.append(ini.getint("Base", "VectorSize"))
            assert ini.get("Base", "ValueType") == "UInt8"
            for key, expected in {"Layers": "2", "PostingPageLimit": "4", "SearchPostingPageLimit": "4",
                                  "BufferLength": "4", "MaxCheck": "4096", "SearchInternalResultNum": "64",
                                  "ReplicaCount": "8", "AppendThreadNum": "4", "ReassignThreadNum": "0",
                                  "Update": "true", "AsyncMergeInSearch": "false", "MergeThreshold": "10",
                                  "DisableReassign": "false", "DeletePercentageForRefine": "2.000000"}.items():
                assert ini.get("BuildSSDIndex", key) == expected, (path, key)
            assert ini.get("BuildHead", "DeletePercentageForRefine") == "2.000000"
        assert sorted(sizes) == sorted(p["count"] for p in case["partitions"])
        reports[case["name"]] = {"config_count": len(paths), "allocated_vectors": sum(sizes),
                                 "saved_configs": [str(p) for p in paths]}
    return reports


def enrich(report):
    for threads, modes in report["clients"].items():
        for mode in ("cpp", "python"):
            runs = [row for row in report["runs"] if row["kind"] == "client" and
                    row["threads"] == int(threads) and row["mode"] == mode]
            modes[mode]["server_cpu_cores_over_client_wall_median"] = statistics.median(
                row["server_cpu_cores_over_client_wall"] for row in runs)
            modes[mode]["server_peak_rss_kib_median"] = statistics.median(
                row["server_peak_rss_kib"] for row in runs)
    for case in report["multi_tenant"].values():
        accuracy = case["per_tenant_accuracy"]
        first = accuracy["tenant-000"]["tolerant_recall"]
        case["first_200_nominal_hot70_weighted_recall"] = (
            .7 * first + .3 * statistics.mean(value["tolerant_recall"] for name, value in accuracy.items()
                                             if name != "tenant-000")) if len(accuracy) > 1 else first
        comparisons = {}
        for mix in ("uniform", "hot"):
            direct = case["conditions"].get("multi-" + mix + "-direct")
            tenant = case["conditions"].get("multi-" + mix + "-tenant")
            if direct and tenant:
                comparisons[mix] = {key + "_change_percent":
                                    (tenant["median"][key] / direct["median"][key] - 1) * 100
                                    for key in ("qps", "p99_ms")}
        case["tenant_vs_direct"] = comparisons


def main():
    assert (ROOT / "measurement-complete.json").exists(), "Do not publish incomplete measurements"
    cases = json.loads((ROOT / "partitions.json").read_text())["cases"]
    case_map = {case["name"]: case for case in cases}
    trace = np.fromfile(ROOT / "input/query-trace.i32", dtype="<i4", offset=8).reshape(16, 10000)
    runs = []
    checked_requests = 0
    for directory in sorted((ROOT / "jobs").iterdir()):
        client = CLIENT.fullmatch(directory.name)
        multi = MULTI.fullmatch(directory.name)
        if not (client or multi):
            continue
        record = json.loads((directory / "record.json").read_text())
        assert record["exit_code"] == 0
        phases = parse(directory / "results.csv")
        checked_requests += verify_raw(directory / "requests.csv", phases, trace)
        measured = phases["measured"]
        cache_delta = {key: sum(stats[key] - phases["warmup"]["cache"][name][key]
                                for name, stats in measured["cache"].items())
                       for key in ("hits", "misses", "loads", "evictions")}
        row = {"name": directory.name, "metrics": measured["queries"]["all"],
               "per_tenant": {name: value for name, value in measured["queries"].items() if name != "all"},
               "cache_delta": cache_delta}
        if client:
            row.update(kind="client", threads=int(client[1]), repeat=int(client[2]), mode=client[3])
            if client[3] != "inproc":
                server = json.loads((ROOT / "servers" / directory.name / "record.json").read_text())
                assert server["exit_code"] == 0
                row["server_cpu_cores_over_client_wall"] = server["cpu_cores_over_client_wall"]
                row["server_peak_rss_kib"] = server["after_client"]["VmHWM_kib"]
        else:
            row.update(kind=multi[1], case=multi[2], mix=multi[3], repeat=int(multi[4]), mode=multi[5])
            case = case_map[row["case"]]
            assert len(row["per_tenant"]) == case["tenants"] and row["metrics"]["threads"] == 16
            if row["mode"] == "tenant":
                resident, slots, _, _, _, failed = measured["node"]
                assert failed == 0
                if row["kind"] == "multi":
                    assert resident == slots == case["tenants"]
                    assert cache_delta["loads"] == cache_delta["evictions"] == 0
                else:
                    assert slots == 8 and resident <= 8 and cache_delta["loads"] > 0
        runs.append(row)
        print("verified", directory.name, flush=True)
    assert len(runs) == 90, len(runs)
    clients = {}
    for threads in (1, 16):
        controls = {}
        for mode in ("inproc", "cpp", "python"):
            controls[mode] = summarize([row for row in runs if row["kind"] == "client" and
                                       row["threads"] == threads and row["mode"] == mode])
        base = controls["inproc"]["median"]
        for mode in ("cpp", "python"):
            value = controls[mode]["median"]
            controls[mode]["versus_inproc"] = {
                "qps_change_percent": (value["qps"] / base["qps"] - 1) * 100,
                **{key + "_added": value[key] - base[key] for key in ("p50_ms", "p95_ms", "p99_ms")}}
        clients[str(threads)] = controls
    multi_results = {}
    for case in cases:
        result = {}
        for kind in ("multi", "pressure"):
            for mix in ("uniform", "hot"):
                for mode in ("direct", "tenant"):
                    selected = [row for row in runs if row["kind"] == kind and row.get("case") == case["name"]
                                and row.get("mix") == mix and row["mode"] == mode]
                    if selected:
                        result[f"{kind}-{mix}-{mode}"] = summarize(selected)
        accuracy = json.loads((ROOT / "jobs" / ("accuracy-" + case["name"] + "-tenant") / "verified.json").read_text())
        values = [value["tolerant_recall"] for value in accuracy.values()]
        multi_results[case["name"]] = {"total_vectors": case["total"], "tenants": case["tenants"],
                                      "min_vectors": case["min"], "median_vectors": case["median"],
                                      "max_vectors": case["max"], "coefficient_of_variation": case["coefficient_of_variation"],
                                      "recall_macro": statistics.mean(values), "recall_min_tenant": min(values),
                                      "recall_tenant_000": accuracy["tenant-000"]["tolerant_recall"],
                                      "per_tenant_accuracy": accuracy, "conditions": result}
    checksums = json.loads((ROOT / "binary-checksums.json").read_text())
    for path, digest in checksums.items():
        assert sift.checksum(Path(path)) == digest, f"Binary/source changed during study: {path}"
    report = {"method": json.loads((ROOT / "method.json").read_text()), "clients": clients,
              "multi_tenant": multi_results, "runs": runs,
              "validation": {"measured_windows": len(runs), "verified_timed_requests": checked_requests,
                             "all_measured_errors": 0, "effective_configs": settings(cases),
                             "main_accuracy_exact_result_count": sum(
                                 sum(v["results"] for v in json.loads(p.read_text()).values())
                                 for p in (ROOT / "jobs").glob("*/verified.json"))},
              "binary_checksums": checksums,
              "limitations": ["One graph build per multi fixture; serving repeats only",
                              "Different tenant partitions change search spaces and accuracy",
                              "Loopback client/server overhead, not inter-host network latency",
                              "No concurrent writes, checkpoints, or manual compaction",
                              "LRU pressure does not mean cold OS/disk cache; slots are not an RSS cap",
                              "Fixed 5-second warmup, no proof of cache convergence",
                              "C1 and C16 fixed-concurrency closed-loop tests, no arrival-rate SLA",
                              "Raw legacy TCP readiness probe crashed initial smoke; excluded; passive readiness used"] }
    enrich(report)
    (ROOT / "results.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"clients": {c: {m: v["median"] for m, v in modes.items()}
                                  for c, modes in clients.items()}, "validation": report["validation"]}, indent=2))


if __name__ == "__main__":
    main()
