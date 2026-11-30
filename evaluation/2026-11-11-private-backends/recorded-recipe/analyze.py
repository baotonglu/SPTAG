import csv
import gzip
import hashlib
import io
import json
import math
from pathlib import Path
import statistics
import struct
import sys

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent
MODES = ("rocksdb", "fileio", "direct", "manager")

def read(name):
    for path in (ROOT / name, ROOT / "jobs" / (name + ".gz"), ROOT / "inputs" / (name + ".gz")):
        if path.exists():
            return gzip.decompress(path.read_bytes()) if path.suffix == ".gz" else path.read_bytes()
    serving = ROOT.parent / "serving-multitenant-20261110"
    fallback = {
        "query-trace.i32": serving / "input/query-trace.i32",
        "historical-accuracy.csv": serving / "jobs/accuracy-1m-1-equal-tenant/results.csv",
    }
    return fallback[name].read_bytes()

def rows(name):
    return csv.DictReader(io.StringIO(read(name).decode()))

trace_data = read("query-trace.i32")
assert struct.unpack_from("<ii", trace_data) == (16, 10000)
trace = [struct.unpack_from("<10000i", trace_data, 8 + worker * 40000) for worker in range(16)]
keys = ("threads", "seconds", "completed", "errors", "qps", "p50_ms", "p95_ms", "p99_ms",
        "elapsed_with_drain_s", "cpu_cores", "peak_rss_kib")
modes = {}
raw_queries = 0
for mode in MODES:
    windows = []
    for repeat in range(3):
        name = f"r{repeat}-{mode}"
        phase = None
        phases = {}
        for line in read(name + ".csv").decode().splitlines():
            if line == "# warmup":
                phase = "warmup"
            elif line == "# measured":
                phase = "measured"
            elif line.startswith("query,all,"):
                phases[phase] = dict(zip(keys, map(float, line.split(",")[2:])))
        measured = phases["measured"]
        assert measured["threads"] == 16 and measured["seconds"] == 30 and measured["errors"] == 0
        assert phases["warmup"]["seconds"] == 5 and phases["warmup"]["errors"] == 0
        offsets = [0] * 16
        latencies = []
        completed = 0
        for row in rows(name + ".requests.csv"):
            worker = int(row["thread"])
            assert row["tenant"] == "tenant-000" and row["success"] == "1"
            assert int(row["query"]) == trace[worker][offsets[worker] % 10000]
            offsets[worker] += 1
            latency = float(row["ms"])
            assert math.isfinite(latency) and latency >= 0
            latencies.append(latency)
            assert row["in_window"] in ("0", "1")
            completed += int(row["in_window"])
        assert completed == measured["completed"]
        assert math.isclose(completed / 30, measured["qps"], rel_tol=1e-8)
        latencies.sort()
        for key, quantile in (("p50_ms", .5), ("p95_ms", .95), ("p99_ms", .99)):
            actual = latencies[min(len(latencies) - 1, int(quantile * len(latencies)))]
            assert math.isclose(actual, measured[key], rel_tol=1e-8, abs_tol=1e-6)
        if mode == "manager":
            caches = [line.split(",") for line in read(name + ".csv").decode().splitlines()
                      if line.startswith("cache,tenant-000,")]
            assert len(caches) == 2 and caches[0][4:6] == caches[1][4:6]
        measured["raw_queries_including_drain"] = len(latencies)
        measured["read_timeout_warnings"] = read(name + ".log").decode().count("timeout, continue for next batch")
        raw_queries += len(latencies)
        windows.append(measured)
    modes[mode] = {"windows": windows, "median": {
        key: statistics.median(window[key] for window in windows) for key in windows[0]}}

full = read("accuracy-direct.csv")
for mode in MODES:
    assert read(f"accuracy-{mode}.csv") == full, mode
accuracy = list(rows("accuracy-direct.csv"))
assert len(accuracy) == 50000
assert all(int(row["query"]) == i // 5 and int(row["rank"]) == i % 5
           and int(row["id"]) >= 0 for i, row in enumerate(accuracy))
historical = list(rows("historical-accuracy.csv"))
assert len(historical) == 1000 and accuracy[:1000] == historical
c16 = read("check-direct.csv")
for mode in MODES:
    assert read(f"check-{mode}.csv") == c16, mode
concurrent = list(rows("check-direct.csv"))
assert len(concurrent) == 40000
for i, row in enumerate(concurrent):
    worker, request, rank = i // 2500, (i // 5) % 500, i % 5
    assert (int(row["thread"]), int(row["request"]), int(row["rank"])) == (worker, request, rank)
    query = trace[worker][request]
    assert int(row["query"]) == query and int(row["id"]) == int(accuracy[query * 5 + rank]["id"])
    bits = struct.unpack("<I", struct.pack("<f", float(accuracy[query * 5 + rank]["distance"])))[0]
    assert int(row["distance_bits"]) == bits

postings = list(rows("postings-v4.csv"))
assert len(postings) == len({row["key"] for row in postings}) == 240479
assert sum(int(row["bytes"]) for row in postings) == 1204667982
result = {
    "modes": modes,
    "validation": {
        "verified_timed_request_rows": raw_queries,
        "full_accuracy_queries_per_path": 10000, "full_accuracy_rows_per_path": 50000,
        "concurrent_queries_per_path": 8000, "concurrent_rows_per_path": 40000,
        "four_paths_exact_results_equal": True, "historical_first200_results_equal": True,
        "accuracy_sha256": hashlib.sha256(full).hexdigest(),
        "concurrent_results_sha256": hashlib.sha256(c16).hexdigest(),
        "unique_postings": len(postings), "posting_bytes": 1204667982,
    },
    "interpretation": "Native pre-tenant backends versus historical pre-workspace-optimization shared paths on the same logical index. Overall-path comparisons, not a pure shared/private DB ablation. FILEIO uses native O_DIRECT with CacheSizeGB=0; RocksDB uses buffered reads and a 3GiB block cache. Repacking changes physical storage layout, not graph/posting contents.",
}
print(json.dumps(result, indent=2))
