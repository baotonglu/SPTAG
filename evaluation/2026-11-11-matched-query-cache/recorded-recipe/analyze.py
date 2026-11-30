import ast
import csv
import gzip
import hashlib
import io
import json
import math
from pathlib import Path
import re
import statistics
import struct
import sys
import zipfile

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent
CONDITIONS = ("fileio", "rocksdb-cached", "rocksdb-nocache")

def read(name):
    for path in (ROOT / name, ROOT / "jobs" / (name + ".gz"), ROOT / "inputs" / (name + ".gz"),
                 ROOT / "recorded-recipe" / name):
        if path.exists():
            return gzip.decompress(path.read_bytes()) if path.suffix == ".gz" else path.read_bytes()
    files = ROOT.parent
    fallback = {
        "reference-200.csv": files / "private-backends-20261111/smoke-direct.csv",
        "truth-10.npz": files / "sift1m-matched-20261110/input/truth-10.npz",
        "queries-200.u8bin": files / "serving-multitenant-20261110/input/queries-200.u8bin",
    }
    return fallback[name].read_bytes()

def rows(name):
    return list(csv.DictReader(io.StringIO(read(name).decode())))

def f32(value):
    return struct.unpack("<f", struct.pack("<f", value))[0]

def array(blob):
    assert blob[:6] == b"\x93NUMPY"
    if blob[6] == 1:
        length = struct.unpack_from("<H", blob, 8)[0]
        start = 10
    else:
        length = struct.unpack_from("<I", blob, 8)[0]
        start = 12
    header = ast.literal_eval(blob[start:start + length].decode())
    assert not header["fortran_order"] and header["shape"] == (200, 5)
    formats = {"<i8": "q", "<i4": "i", "<f4": "f", "<f8": "d"}
    return struct.unpack("<1000" + formats[header["descr"]], blob[start + length:])

identities = json.loads(read("identities.json"))
query = read("queries-200.u8bin")
assert struct.unpack_from("<ii", query) == (200, 128)
assert hashlib.sha256(query).hexdigest() == identities["query_200_sha256"] == \
    "2caf396d4e73c19b7552937fadf72beda841c4f58a1f12d2f4660435501f6676"
source = read("historical-SPFreshTest.cpp").decode()
assert hashlib.sha256(source.encode()).hexdigest() == identities["historical_source_sha256"]
assert hashlib.sha256(read("historical-timing.h")).hexdigest() == identities["historical_timing_header_sha256"]
start = source.index("    // Benchmark: Query performance with detailed latency stats",
                     source.index("void BenchmarkQueryPerformance("))
body = source[start:source.index("    // Optional: dump", start)]
assert read("historical-timing.h").decode().count(body) == 1
assert identities["rocksdb_sst_blob_hashes"]["rocksdb-cached"] == \
    identities["rocksdb_sst_blob_hashes"]["rocksdb-nocache"]
layout = json.loads(read("post-run-layout.json"))
assert layout["unchanged_after_all_measured_and_audit_runs"]
assert layout["all_three_graph_and_mapping_files_unchanged"]
assert layout["sst_blob_hashes"] == identities["rocksdb_sst_blob_hashes"]
reference = {}
for i, row in enumerate(rows("reference-200.csv")):
    query_id, rank = i // 5, i % 5
    assert (int(row["query"]), int(row["rank"])) == (query_id, rank)
    reference[query_id, rank] = (int(row["id"]), struct.unpack("<I", struct.pack("<f", float(row["distance"])))[0])
assert len(reference) == 1000
with zipfile.ZipFile(io.BytesIO(read("truth-10.npz"))) as truth:
    truth_ids = array(truth.read("ids.npy"))
    truth_distances = array(truth.read("distances.npy"))
matches = 0
for q in range(200):
    for rank in range(5):
        target = q * 5 + rank
        expected_id = truth_ids[target]
        expected_distance = truth_distances[target]
        for candidate in range(5):
            candidate_id, bits = reference[q, candidate]
            distance = struct.unpack("<f", struct.pack("<I", bits))[0]
            if candidate_id == expected_id or abs(distance - expected_distance) < 1e-4 * (abs(expected_distance) + 1e-4):
                matches += 1
                break

def validate(name):
    batches = rows(name + "/batches.csv")
    raw = rows(name + "/queries.csv")
    answers = rows(name + "/answers.csv")
    assert len(batches) == 4 and len(raw) == 800 and len(answers) == 4000
    for i, row in enumerate(answers):
        pass_id, q, rank = i // 1000, (i // 5) % 200, i % 5
        assert (int(row["pass"]), int(row["query"]), int(row["rank"])) == (pass_id, q, rank)
        assert (int(row["id"]), int(row["distance_bits"])) == reference[q, rank]
    for pass_id, batch in enumerate(batches):
        assert int(batch["pass"]) == pass_id and int(batch["round"]) == pass_id // 2 + 1
        assert batch["phase"] == ("measured" if pass_id % 2 else "primer")
        assert int(batch["queries"]) == 200 and int(batch["threads"]) == 16
        elapsed = f32(f32(int(batch["elapsed_us"])) / 1000000)
        assert float(batch["elapsed_s_float"]) == elapsed
        assert float(batch["qps_float"]) == f32(200 / elapsed)
        latencies = []
        mean = 0
        for q, row in enumerate(raw[pass_id * 200:(pass_id + 1) * 200]):
            assert (int(row["pass"]), int(row["query"])) == (pass_id, q)
            latency = float(row["ms"])
            assert math.isfinite(latency) and latency >= 0
            assert latency == f32(round(latency * 1000) / 1000)
            latencies.append(latency)
            mean = f32(mean + latency)
        assert float(batch["mean_ms"]) == f32(mean / 200)
        latencies.sort()
        for field, position in (("p50_ms", 100), ("p95_ms", 190), ("p99_ms", 198)):
            assert float(batch[field]) == latencies[position]
    return [{key: value if key == "phase" else float(value) for key, value in batch.items()}
            for batch in batches]

conditions = {}
for condition in CONDITIONS:
    measured = []
    runs = []
    for repeat in range(3):
        name = f"r{repeat}-{condition}"
        batches = validate(name)
        log = read(name + ".log").decode()
        assert "statistics=1" not in log
        assert log.count("timeout, continue for next batch") == 0
        if condition != "fileio":
            expected = ("no_block_cache=1 block_cache_capacity=0 blob_cache=0 direct_reads=1 statistics=0"
                        if condition == "rocksdb-nocache" else
                        "no_block_cache=0 block_cache_capacity=3221225472 blob_cache=0 direct_reads=0 statistics=0")
            assert "BENCH_CACHE " + expected in log
        current = [batch for batch in batches if batch["phase"] == "measured"]
        assert all((batch["process_read_bytes"] == 0) == (condition == "rocksdb-cached") for batch in current)
        measured.extend(current)
        runs.append({"repeat": repeat, "batches": batches})
    median = {key: statistics.median(batch[key] for batch in measured)
              for key in ("qps_float", "mean_ms", "p50_ms", "p95_ms", "p99_ms", "process_read_bytes", "cpu_seconds")}
    conditions[condition] = {
        "runs": runs, "measured_rounds": 6, "median": median,
        "qps_min": min(batch["qps_float"] for batch in measured),
        "qps_max": max(batch["qps_float"] for batch in measured),
        "round1_qps_median": statistics.median(run["batches"][1]["qps_float"] for run in runs),
        "round2_qps_median": statistics.median(run["batches"][3]["qps_float"] for run in runs),
    }
audits = {}
for condition in ("rocksdb-cached", "rocksdb-nocache"):
    name = "audit-" + condition
    validate(name)
    log = read(name + ".log").decode()
    expected = ("no_block_cache=1 block_cache_capacity=0 blob_cache=0 direct_reads=1 statistics=1"
                if condition == "rocksdb-nocache" else
                "no_block_cache=0 block_cache_capacity=3221225472 blob_cache=0 direct_reads=0 statistics=1")
    assert "BENCH_CACHE " + expected in log
    def counter(key):
        values = re.findall(r"^" + re.escape(key) + r" COUNT : (\d+)$", log, re.M)
        assert len(values) == 1, key
        return int(values[0])
    audits[condition] = {key: counter(key) for key in (
        "rocksdb.block.cache.hit", "rocksdb.block.cache.data.hit", "rocksdb.blobdb.cache.hit",
        "rocksdb.compact.read.bytes", "rocksdb.compact.write.bytes")}
    assert audits[condition]["rocksdb.compact.read.bytes"] == audits[condition]["rocksdb.compact.write.bytes"] == 0
assert audits["rocksdb-cached"]["rocksdb.block.cache.data.hit"] > 0
assert audits["rocksdb-nocache"]["rocksdb.block.cache.hit"] == audits["rocksdb-nocache"]["rocksdb.blobdb.cache.hit"] == 0
postings = rows("postings.csv")
assert len(postings) == len({row["key"] for row in postings}) == 240479
assert sum(int(row["bytes"]) for row in postings) == 1204667982
records = json.loads(read("records.json"))
assert len([record for record in records if record["name"].startswith("r")]) == 9
assert all(record["exit_code"] == 0 for record in records)
fileio = conditions["fileio"]["median"]["qps_float"]
cached = conditions["rocksdb-cached"]["median"]["qps_float"]
nocache = conditions["rocksdb-nocache"]["median"]["qps_float"]
result = {
    "conditions": conditions,
    "separate_cache_audits_not_used_for_qps": audits,
    "validation": {
        "main_processes": 9, "measured_rounds": 18, "primer_rounds": 18,
        "main_query_rows_including_primers": 7200, "main_result_rows": 36000,
        "audit_query_rows": 1600, "audit_result_rows": 8000,
        "all_answer_ids_order_and_float_distance_bits_match_reference": True,
        "recall_at_5_id_or_distance": matches / 1000,
        "query_input_sha256_matches_published_historical_generated_input": True,
        "historical_timed_body_copied_unchanged": True,
        "same_native_binary_all_three_conditions": True,
        "unique_postings": len(postings), "posting_bytes": 1204667982,
    },
    "ratios": {"fileio_over_rocksdb_nocache": fileio / nocache,
               "rocksdb_cached_over_fileio": cached / fileio,
               "rocksdb_cached_over_nocache": cached / nocache},
    "interpretation": "Historical first200 queries and primer/measured1/primer/measured2 protocol, not sustained time-window QPS. Cached RocksDB includes its native 3GiB block cache and the OS page cache; blob cache stays disabled. No-cache RocksDB disables block/blob caches and uses direct reads; head/index metadata and hardware caches are not eliminated. FILEIO uses native no-application-cache O_DIRECT. These are native overall search paths on the same graph/logical postings, not a pure storage engine microbenchmark.",
}
print(json.dumps(result, indent=2))
