#!/usr/bin/env python3
"""Recheck answer/status archives and summarize unprofiled controlled runs."""
import csv
import gzip
import json
import statistics

import run


def rows(path):
    with gzip.open(path, "rt") as stream:
        return list(csv.DictReader(stream))


def main():
    cases = {}
    loaded_hashes = {}
    captured_path = run.HERE / "loaded-files-parity.json"
    captured = json.loads(captured_path.read_text()) if captured_path.exists() else {}
    expected_files = json.loads((run.OLD / "raw/r0-rocksdb-direct-1/loaded-files.json").read_text())
    with gzip.open(run.OLD / "raw/r0-native-rocksdb-1/answers.csv.gz", "rt") as stream:
        reference = [(r["query"], r["rank"], r["id"], r["distance_bits"])
                     for r in csv.DictReader(stream) if r["pass"] == "0"]
    processes = 0
    for path in sorted((run.HERE / "raw").glob("*/verified.json")):
        report = path.parent
        record = json.loads(path.read_text())
        answers = rows(report / "answers.csv.gz")
        queries = rows(report / "queries.csv.gz")
        assert len(answers) == 200000 and len(queries) == 40000
        assert all(int(r["status"]) == 0 for r in queries)
        assert [(int(r["pass"]), int(r["query"])) for r in queries] == [
            (p, q) for p in range(4) for q in range(10000)]
        for p in range(4):
            subset = answers[p*50000:(p+1)*50000]
            assert all(int(r["pass"]) == p for r in subset)
            assert [(r["query"], r["rank"], r["id"], r["distance_bits"]) for r in subset] == reference
        processes += 1
        native = "native" in report.name
        output = run.WORK / ("output-" + report.name)
        loaded_hashes[report.name] = {}
        if report.name.endswith("-managed"):
            loaded_hashes[report.name]["coverage"] = (
                "Per-process loaded-file hashes not captured; manager work generations were reused. "
                "All statuses/answers verified; direct/native controls have loaded-file hashes.")
        else:
            for name, digest in expected_files.items():
                path = (run.WORK / "native" / name.split("/", 1)[1] if native else output / name)
                if path.exists():
                    actual = run.sha(path)
                else:
                    retirement = json.loads((run.HERE / "temporary-data-retirement.json").read_text())
                    assert retirement["complete"]
                    actual = captured[report.name][name]
                assert actual == digest, (report.name, name)
                loaded_hashes[report.name][name] = actual
        if report.name.startswith("profile-"):
            continue
        batch = rows(report / "batches.csv.gz")
        measured = [r for r in batch if r["phase"] == "measured"]
        assert len(measured) == 2
        for r in measured:
            assert abs(float(r["qps_float"]) - 1e10 / int(r["elapsed_us"])) < 0.001
        prefix = ("ablation-" if report.name.startswith("ab-") else
                  "key-" if report.name.startswith("key-") else "baseline-")
        case = (report.name.split("-", 2)[2] if report.name.startswith(("ab-", "key-"))
                else report.name.split("-", 1)[1])
        group = prefix + case
        memory = [json.loads(line) for line in (report / "memory.jsonl").read_text().splitlines()]
        rss = [int(s["fields"]["VmRSS"].split()[0]) / (1 << 20) for s in memory
               if "VmRSS" in s["fields"] and any(
                   p in s["passes_started"] and p not in s["passes_done"] for p in (1, 3))]
        for r in measured:
            cases.setdefault(group, []).append(dict(
                process=report.name, qps=float(r["qps_float"]), mean_ms=float(r["mean_ms"]),
                cpu_ms_per_query=float(r["cpu_seconds"]) / 10,
                cpu_cores=float(r["cpu_seconds"]) / float(r["elapsed_s_float"]),
                block_read_bytes=int(r["process_read_bytes"]),
                query_rss_gib=statistics.median(rss),
                rss_high_water_gib=int(r["maxrss_kib"]) / (1 << 20)))
    result = dict(verified_processes=processes, verified_queries=processes*40000,
                  verified_answers=processes*200000, cases={})
    for case, values in cases.items():
        result["cases"][case] = dict(rounds=values, median={
            key: statistics.median(v[key] for v in values) for key in values[0] if key != "process"},
            qps_range=[min(v["qps"] for v in values), max(v["qps"] for v in values)])
    result["comparisons"] = {}
    for before, after in (("ablation-original", "ablation-inline"),
                          ("ablation-original", "ablation-blob"),
                          ("key-original", "key-original-cached"),
                          ("key-blob", "key-blob-cached")):
        if before in result["cases"] and after in result["cases"]:
            a, b = (result["cases"][name]["median"] for name in (before, after))
            result["comparisons"][before + " -> " + after] = dict(
                qps_change_percent=100*(b["qps"]/a["qps"]-1),
                cpu_ms_per_query_change=b["cpu_ms_per_query"]-a["cpu_ms_per_query"])
    run.save(run.HERE / "results.json", result)
    run.save(run.HERE / "loaded-files-parity.json", loaded_hashes)
    lines = ["| Case | Rounds | Median QPS | Range | CPU ms/query | Query RSS GiB |",
             "| --- | ---: | ---: | ---: | ---: | ---: |"]
    for case, row in result["cases"].items():
        m = row["median"]
        lines.append(f"| {case} | {len(row['rounds'])} | {m['qps']:.1f} | "
                     f"{row['qps_range'][0]:.1f}-{row['qps_range'][1]:.1f} | "
                     f"{m['cpu_ms_per_query']:.3f} | {m['query_rss_gib']:.3f} |")
    (run.HERE / "results.md").write_text("\n".join(lines) + "\n")
    print(json.dumps({k: v for k, v in result.items() if k != "cases"}))
    print("\n".join(lines))


if __name__ == "__main__":
    main()
