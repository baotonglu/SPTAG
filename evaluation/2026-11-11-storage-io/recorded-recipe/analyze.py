import csv
import gzip
import hashlib
import json
import os
from pathlib import Path

import numpy as np

BASE = Path(__file__).resolve().parent
HERE = Path(os.environ.get("IO_STUDY_DIR", BASE / "attempt2"))


def read_bytes(path):
    if path.exists():
        return path.read_bytes()
    return gzip.decompress(Path(str(path) + ".gz").read_bytes())


def load(path):
    rows = list(csv.DictReader(read_bytes(path).decode().splitlines()))
    return {key: np.array([float(row[key]) for row in rows]) for key in rows[0]}


def distribution(values):
    assert len(values) and np.isfinite(values).all() and (values >= 0).all()
    return dict(mean=float(np.mean(values)), p50=float(np.percentile(values, 50)),
                p95=float(np.percentile(values, 95)), p99=float(np.percentile(values, 99)),
                p99_9=float(np.percentile(values, 99.9)),
                min=float(np.min(values)), max=float(np.max(values)))


def summarize(names, expected, latency):
    runs = []
    for name in names:
        path = HERE / "raw" / (name + ".csv")
        data = load(path)
        assert len(data[latency]) == expected, name
        meta = load(Path(str(path) + ".meta.csv"))
        assert meta["requests"][0] == expected
        runs.append(dict(name=name, requests=expected,
                         process_read_bytes=int(meta["process_read_bytes"][0]),
                         latency_exceedance_counts_ms={
                             str(threshold): int((data[latency] > threshold * (1000 if latency == "us" else 1)).sum())
                             for threshold in (1, 10, 100, 1000)},
                         metrics={key: distribution(values) for key, values in data.items()
                                  if key not in ("request", "key_or_offset", "query")}))
    metrics = {}
    for key in runs[0]["metrics"]:
        metrics[key] = {stat: float(np.median([r["metrics"][key][stat] for r in runs]))
                        for stat in ("mean", "p50", "p95", "p99", "p99_9")}
    return dict(runs=runs, median_run_metrics=metrics,
                process_read_bytes_by_run=[r["process_read_bytes"] for r in runs])


def main():
    complete = json.loads((HERE / "complete.json").read_text())
    report = dict(method=dict(
        filesystem="ext4 on /dev/sdb1, actual existing index filesystem; not /datadisk NVMe",
        virtual_machine=True, cpu_affinity=list(range(16)), workers=1, queue_depth=1, nice=10,
        repetitions=3, seed=20261111, file_bytes=512 << 20, file_requests_per_run=10000,
        rocks_value_bytes=16384, rocks_keys=4096, rocks_requests_per_run=5000,
        rocks_cache_bytes=256 << 20, spann_cache_bytes=3 << 30,
        spann_queries_per_run=10000, spann_warmup_seconds=5,
        source_fixture=complete["source_fixture"], fixture_copy=complete["fixture_copy"],
        perf_level="RocksDB kEnableTime, diagnostic instrumentation, not uninstrumented QPS",
        linkage="CMake targets link system librocksdb.a 8.9.1, unlike prior serving-study manual dynamic link",
        file_buffered="Identical random offsets explicitly warmed before timing",
        file_direct="O_DIRECT bypasses guest page cache, not host/controller/cloud caches",
        rocks_hit="fill_cache=true; untimed Get of every key before measurement",
        rocks_miss_page="Fresh block cache + fill_cache=false; every key read untimed to warm OS cache",
        rocks_miss_direct="Fresh block cache + fill_cache=false + use_direct_reads=true",
        rocks_layouts="inline is a no-blob/no-compression control; blob follows production posting options",
        rocks_fixture="Standalone Get corpus, no merge operands; automatic compaction disabled, normal DB::Open",
        sampled_search_results="First 200 timed queries in each shuffled trace compared exactly with ordinary search",
        query_stats="Logical pages are sum of per-posting ceil(value_bytes/4096), not physical IO count",
        timing="Per-request API latency excludes value verification and CSV output; profiled elapsed includes instrumentation"),
        file={}, rocks={}, spann={}, binaries=complete["binaries"],
        limitations=[
            "Shared virtualized host, no exclusive cores or guaranteed physical topology",
            "Guest O_DIRECT does not make the underlying cloud device cold",
            "No global drop_caches; buffered measurements are explicitly OS-cache warm",
            "Linux process read_bytes is guest block-layer byte accounting, not an operation count",
            "RocksDB block/blob read counters are not physical disk-operation counters",
            "A block-cache hit with blob files does not imply the complete value is cached",
            "Standalone RocksDB Get corpus is not the SPANN MultiGet/merge workload",
            "One 1M SIFT fixture, fixed parameters; counts do not generalize to all SPANN indexes",
            "Instrumentation adds overhead; diagnostic latency is not replacement serving QPS",
            "Initial OpenForReadOnly blob smoke returned NotFound; excluded; normal DB::Open passed",
        ])
    for block in (4096, 16384):
        for mode in ("buffered", "direct"):
            names = [f"file-{block}-{mode}-r{r}" for r in range(1, 4)]
            summary = summarize(names, 10000, "us")
            for name in names:
                data = load(HERE / "raw" / (name + ".csv"))
                assert (data["fs_bytes"] == block).all()
                assert (data["key_or_offset"] % block == 0).all()
            if mode == "direct":
                assert summary["process_read_bytes_by_run"] == [block * 10000] * 3
                summary["first_read_us_by_run"] = [
                    float(load(HERE / "raw" / (name + ".csv"))["us"][0]) for name in names]
                summary["excluding_first_read_diagnostic"] = [
                    distribution(load(HERE / "raw" / (name + ".csv"))["us"][1:]) for name in names]
            report["file"][f"{block}-{mode}"] = summary
    for layout in ("inline", "blob"):
        for mode in ("hit", "miss-page", "miss-direct"):
            names = [f"rocks-{layout}-{mode}-r{r}" for r in range(1, 4)]
            summary = summarize(names, 5000, "us")
            for name in names:
                data = load(HERE / "raw" / (name + ".csv"))
                assert (data["blob_reads"] == (layout == "blob")).all(), name
                assert (data["blob_hits"] == 0).all(), name
                assert ((data["block_reads"] == 0) == (mode == "hit")).all(), name
                if mode == "hit":
                    assert (data["block_hits"] >= 1).all(), name
                elif mode == "miss-direct":
                    assert summary["process_read_bytes_by_run"][names.index(name)] > 0, name
            report["rocks"][f"{layout}-{mode}"] = summary
    names = [f"spann-1m-r{r}" for r in range(1, 4)]
    report["spann"]["1m"] = summarize(names, 10000, "ms")
    saved_results = []
    for name in names:
        data = load(HERE / "raw" / (name + ".csv"))
        assert len(set(data["query"])) == 10000
        assert (data["postings"] == data["layer0_postings"] + data["layer1_postings"]).all()
        assert (data["logical_pages"] >= 0).all()
        result = load(HERE / "raw" / (name + ".csv.results.csv"))
        assert len(result["id"]) == 1000
        saved_results.append(read_bytes(HERE / "raw" / (name + ".csv.results.csv")))
    assert all(value == saved_results[0] for value in saved_results)
    report["validation"] = dict(file_requests=120000, rocks_gets=90000, spann_queries=30000,
                                timed_results_compared_with_ordinary_search=3000,
                                query_results_identical_across_repetitions=True,
                                file_payload_endpoints_verified=True, rocks_complete_values_verified=True,
                                cache_state_counter_assertions=True,
                                smoke=json.loads((HERE / "smoke-passed.json").read_text()))
    paths = sorted(set(Path(str(p).removesuffix(".gz")) for p in (HERE / "raw").glob("*.csv*")))
    report["raw_sha256"] = {str(p.relative_to(HERE)): hashlib.sha256(read_bytes(p)).hexdigest() for p in paths}
    output = Path(os.environ.get("IO_STUDY_RESULT", BASE / "results.json"))
    output.write_text(json.dumps(report, indent=2) + "\n")
    for category in ("file", "rocks", "spann"):
        print(category.upper())
        for name, value in report[category].items():
            metrics = value["median_run_metrics"]
            print(name, "latency", metrics["ms" if category == "spann" else "us"],
                  "process_read_bytes", value["process_read_bytes_by_run"])
            if category == "spann":
                print("query IO", {k: v for k, v in metrics.items() if k != "ms"})
    print("VALIDATION", report["validation"])


if __name__ == "__main__":
    main()
