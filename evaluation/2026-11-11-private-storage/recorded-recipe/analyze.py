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
CONDITIONS = ("fileio-system", "fileio-nvme", "rocksdb-nvme")

def read(name):
    for path in (ROOT / name, ROOT / "jobs" / (name + ".gz"), ROOT / "inputs" / (name + ".gz")):
        if path.exists():
            return gzip.decompress(path.read_bytes()) if path.suffix == ".gz" else path.read_bytes()
    files = ROOT.parent
    fallback = {
        "query-trace.i32": files / "serving-multitenant-20261110/input/query-trace.i32",
        "reference-c16.csv": files / "private-backends-20261111/check-direct.csv",
        "reference-200.csv": files / "private-backends-20261111/smoke-direct.csv",
        "reference-postings.csv": files / "private-backends-20261111/postings-v4.csv",
    }
    return fallback[name].read_bytes()

trace_data = read("query-trace.i32")
assert struct.unpack_from("<ii", trace_data) == (16, 10000)
trace = [struct.unpack_from("<10000i", trace_data, 8 + worker * 40000) for worker in range(16)]
keys = ("threads", "seconds", "completed", "errors", "qps", "p50_ms", "p95_ms", "p99_ms",
        "elapsed_with_drain_s", "cpu_cores", "peak_rss_kib")
groups = {}
raw_count = 0
for condition in CONDITIONS:
    windows = []
    for repeat in range(3):
        name = f"r{repeat}-{condition}"
        phase = None
        phases = {}
        for line in read(name + ".csv").decode().splitlines():
            if line in ("# warmup", "# measured"):
                phase = line[2:]
            elif line.startswith("query,all,"):
                phases[phase] = dict(zip(keys, map(float, line.split(",")[2:])))
        measured = phases["measured"]
        assert measured["threads"] == 16 and measured["seconds"] == 10 and measured["errors"] == 0
        assert phases["warmup"]["seconds"] == 5 and phases["warmup"]["errors"] == 0
        offsets = [0] * 16
        completed = 0
        latencies = []
        for row in csv.DictReader(io.StringIO(read(name + ".requests.csv").decode())):
            worker = int(row["thread"])
            assert row["tenant"] == "tenant-000" and row["success"] == "1"
            assert int(row["query"]) == trace[worker][offsets[worker] % 10000]
            offsets[worker] += 1
            assert row["in_window"] in ("0", "1")
            completed += int(row["in_window"])
            latency = float(row["ms"])
            assert math.isfinite(latency) and latency >= 0
            latencies.append(latency)
        assert completed == measured["completed"]
        assert math.isclose(completed / 10, measured["qps"], rel_tol=1e-8)
        latencies.sort()
        for key, quantile in (("p50_ms", .5), ("p95_ms", .95), ("p99_ms", .99)):
            assert math.isclose(latencies[min(len(latencies) - 1, int(quantile * len(latencies)))],
                                measured[key], rel_tol=1e-8, abs_tol=1e-6)
        measured["raw_queries_including_drain"] = len(latencies)
        measured["timeout_continue_warnings_per_process"] = read(name + ".log").decode().count(
            "timeout, continue for next batch")
        resource = read(name + ".resources.txt").decode()
        inputs = next(int(line.rsplit(":", 1)[1]) for line in resource.splitlines()
                      if line.strip().startswith("File system inputs:"))
        measured["process_input_blocks_512B"] = inputs
        measured["process_device_read_bytes"] = inputs * 512
        measured["scope_of_device_bytes"] = "Entire process including open, prefill and 5s warmup, not just 10s window"
        windows.append(measured)
        raw_count += len(latencies)
    groups[condition] = {"windows": windows, "median": {
        key: statistics.median(window[key] for window in windows)
        for key in windows[0] if isinstance(windows[0][key], (int, float))}}
reference = list(csv.DictReader(io.StringIO(read("reference-c16.csv").decode())))
assert len(reference) == 40000
for i, row in enumerate(reference):
    worker, request, rank = i // 2500, (i // 5) % 500, i % 5
    assert (int(row["thread"]), int(row["request"]), int(row["rank"])) == (worker, request, rank)
    assert int(row["query"]) == trace[worker][request]
for condition in CONDITIONS:
    assert read("check-" + condition + ".csv") == read("reference-c16.csv"), condition
    assert read("smoke-" + condition + ".csv") == read("reference-200.csv"), condition
assert read("postings.csv") == read("reference-postings.csv")
postings = list(csv.DictReader(io.StringIO(read("postings.csv").decode())))
assert len(postings) == len({row["key"] for row in postings}) == 240479
assert sum(int(row["bytes"]) for row in postings) == 1204667982
identities = json.loads((ROOT / "identities.json").read_text())
prior = json.loads((ROOT / "prior-method.json").read_text()) if (ROOT / "prior-method.json").exists() else json.loads(
    (ROOT.parent / "private-backends-20261111/identities.json").read_text())
prior_identity = prior.get("identities", prior)
assert identities["native_binary_sha256"] == prior_identity["native"]
assert identities["query_trace_sha256"] == prior_identity["trace"]
assert identities["query_file_sha256"] == prior_identity["queries"]
assert hashlib.sha256(trace_data).hexdigest() == identities["query_trace_sha256"]
records = json.loads((ROOT / "records.json").read_text())
assert len(records) == 19 and all(record["exit_code"] == 0 for record in records)
system = groups["fileio-system"]["median"]["qps"]
nvme = groups["fileio-nvme"]["median"]["qps"]
result = {
    "conditions": groups,
    "fileio_nvme_vs_system_qps_ratio": nvme / system,
    "validation": {
        "timed_request_rows": raw_count, "all_windows_api_errors": 0,
        "same_native_binary": True, "same_graph_and_trace": True,
        "concurrent_queries_per_condition": 8000, "concurrent_rows_per_condition": 40000,
        "exact_concurrent_id_order_and_float_distance_bits_equal": True,
        "same_200query_results_as_historical_case": True,
        "posting_key_length_hash_manifest_identical_to_prior": True,
        "unique_postings": len(postings), "posting_bytes": 1204667982,
        "reference_c16_sha256": hashlib.sha256(read("reference-c16.csv")).hexdigest(),
    },
    "conclusion": "The system-disk location is a major causal contributor to the prior low FILEIO QPS: changing only FILEIO fixture placement from /dev/sdb1 to /dev/nvme0n1p1 substantially raises throughput. Buffered/cached RocksDB still differs from no-application-cache O_DIRECT FILEIO, so engine speed ordering is not universal.",
}
print(json.dumps(result, indent=2))
