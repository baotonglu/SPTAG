#!/usr/bin/env python3
"""Offline strict recomputation of every exported query, answer, batch and aggregate."""

import csv
import gzip
import hashlib
import json
from pathlib import Path
import statistics
import struct
import sys

import numpy as np

HERE = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(__file__).resolve().parent


def rows(path):
    with gzip.open(path, "rt", newline="") as stream:
        return list(csv.DictReader(stream))


def f32(value):
    return struct.unpack("<f", struct.pack("<f", value))[0]


def close(actual, expected):
    assert abs(float(actual) - expected) <= max(1e-8, abs(expected) * 2e-7), (actual, expected)


def main():
    config = json.loads((HERE / "configs/campaign.json").read_text())
    jobs = json.loads((HERE / "raw/jobs.json").read_text())
    commands = json.loads((HERE / "raw/commands.json").read_text())
    assert len(jobs) == 3 * len(config["settings"])
    expected_jobs = {(rep, name) for rep, order in enumerate(config["orders"]) for name in order}
    assert {(job["repetition"], job["name"]) for job in jobs} == expected_jobs
    expected_labels = [f"r{rep}-{name}" for rep, order in enumerate(config["orders"]) for name in order]
    assert [row["label"] for row in commands if row["label"] in expected_labels and not row["returncode"]] == expected_labels
    if (HERE / "failure-accounting.json").exists():
        failures = json.loads((HERE / "failure-accounting.json").read_text())
        failed = [row for row in commands if row["label"] in expected_labels and row["returncode"]]
        assert failures["successful_final_query_processes"] == 36
        assert failures["failed_final_query_processes"] == len(failed)
        assert failures["query_process_success_fraction"] == 36 / (36 + len(failed))
        assert failures["all_failed_final_commands"] == [row for row in commands if row["returncode"]]
        for backend in config["backends"]:
            number = sum(f"-{backend}-" in row["label"] for row in failed)
            assert failures["by_backend"][backend] == {
                "complete_processes": 12, "fatal_failed_processes": number,
                "observed_process_completion_fraction": 12 / (12 + number)}
    assert json.loads((HERE / "raw/source-unchanged.json").read_text())["all_sha256_match"]
    assert hashlib.sha256((HERE / "inputs/queries-10000.u8bin").read_bytes()).hexdigest() == config["query_sha256"]
    for count in (1, 32):
        baseline = (HERE / f"inputs/postings-rocksdb-{count}.csv.gz").read_bytes()
        assert len(rows(HERE / f"inputs/postings-rocksdb-{count}.csv.gz")) > 10000
        for backend in ("fileio", "tikv"):
            # Deterministic gzip metadata makes equality compare exact posting manifests.
            assert (HERE / f"inputs/postings-{backend}-{count}.csv.gz").read_bytes() == baseline
    references, graph_references, summaries, complete_references = {}, {}, {}, {}
    total_queries = total_answers = 0
    for job in jobs:
        directory = HERE / "raw" / job["label"]
        runtime = json.loads((directory / "client-runtime.json").read_text())
        assert runtime["nice"] == 10 and runtime["cpus"] == list(range(16))
        assert runtime["environment"] == {"OMP_NUM_THREADS": "8", "OPENBLAS_NUM_THREADS": "1"}
        phases = json.loads((directory / "phase-times.json").read_text())
        assert phases["restore-ready"] <= phases["measurement-go"] <= phases["pass-0-start"]
        for p in range(4):
            assert phases[f"pass-{p}-start"] <= phases[f"pass-{p}-done"]
            if p:
                assert phases[f"pass-{p-1}-done"] <= phases[f"pass-{p}-start"]
        gate = json.loads((directory / "stability-gate.json").read_text())
        needed = 12 if job["backend"] == "tikv" else 4
        assert gate["quiet_samples"] >= needed
        if job["backend"] == "tikv":
            assert phases["measurement-go"] - phases["restore-ready"] >= 90
        samples = [json.loads(line) for line in (directory / "server-samples.jsonl").read_text().splitlines()]
        before_gate = [sample for sample in samples if sample["time"] <= phases["measurement-go"]]
        assert len(before_gate) > needed
        last = before_gate[-needed-1:]
        assert len({sample["region_topology_sha256"] for sample in last}) == 1
        for before, after in zip(last, last[1:]):
            assert after["background_total"] == 0
            assert (after["write_bytes"] - before["write_bytes"]) / (after["time"] - before["time"]) < (8 << 20)
        configs = json.loads((directory / "graph-configs.json").read_text())
        assert len(configs) == job["tenants"]
        assert all("Layers=2\n" in value and "MaxCheck=4096\n" in value and
                   "PostingPageLimit=4\n" in value and "SearchPostingPageLimit=4\n" in value
                   for value in configs.values())
        if job["mode"] == "managed":
            matches = [row for row in commands if row["label"] == "identity-" + job["label"] and
                       row["returncode"] == 0]
            assert len(matches) == 1
            renewed = json.loads((HERE / matches[0]["log"]).read_text())
            assert renewed["verified_sync_write_readback"]
            assert renewed["new_identity_hex"] != renewed["old_identity_hex"]
        batches = rows(directory / "batches.csv.gz")
        queries = rows(directory / "queries.csv.gz")
        answers = rows(directory / "answers.csv.gz")
        assert len(batches) == 4 and len(queries) == 40000 and len(answers) == 200000
        assert {(int(row["pass"]), int(row["query"])) for row in queries} == {
            (p, q) for p in range(4) for q in range(10000)}
        assert {(int(row["pass"]), int(row["query"]), int(row["rank"])) for row in answers} == {
            (p, q, k) for p in range(4) for q in range(10000) for k in range(5)}
        count = job["tenants"]
        if (HERE / "validation/complete-loaded-files.json").exists():
            complete = json.loads((directory / "complete-loaded-files.json").read_text())
            assert sum(name.endswith("DeletedIDs.bin_0") for name in complete) == count
            assert sum(name.endswith("DeletedIDs.bin_1") for name in complete) == count
            if count in complete_references:
                assert complete == complete_references[count], job["label"]
            else:
                complete_references[count] = complete
        with np.load(HERE / f"inputs/truth-{count}.npz") as truth:
            truth_ids = truth["ids"]
            truth_distances = truth["distances"]
            expected_names = truth["tenants"].tolist()
        assert truth_ids.shape == truth_distances.shape == (10000, 5)
        assert all(row["tenant"] == expected_names[int(row["query"])] for row in queries + answers)
        assert all(int(row["status"]) == 0 for row in queries)
        graphs = json.loads((directory / "graphs.json").read_text())
        normalized = {}
        for name, checksum in graphs.items():
            path = Path(name)
            # Runtime-loaded index IDs are identical for the same frozen catalog.
            components = list(path.parts)
            if components[0].startswith("work-"):
                components = components[1:]
            if components[-1] != "indexloader.ini":
                normalized["/".join(components)] = checksum
        assert normalized, f"Missing actual graph hashes: {job['label']}"
        if count in graph_references:
            assert normalized == graph_references[count], f"Graph mismatch: {job['label']}"
        else:
            graph_references[count] = normalized
        exact = {}
        for row in answers:
            key = (int(row["pass"]), int(row["query"]), int(row["rank"]))
            value = (int(row["id"]), int(row["distance_bits"]))
            distance = struct.unpack("<f", struct.pack("<I", value[1]))[0]
            assert 0 <= value[0] < 1000000 // count and np.isfinite(distance)
            exact[key] = value
        canonical = {(q, k): exact[0, q, k] for q in range(10000) for k in range(5)}
        assert all(value == canonical[q, k] for (p, q, k), value in exact.items()), job["label"]
        if count in references:
            assert canonical == references[count], f"Answer mismatch: {job['label']}"
        else:
            references[count] = canonical
        recall = []
        strict_recall = []
        for p in range(4):
            hits = strict_hits = 0
            for q in range(10000):
                found = [exact[p, q, rank] for rank in range(5)]
                strict_hits += len(set(int(value) for value in truth_ids[q]) &
                                   {item[0] for item in found})
                found_distances = [struct.unpack("<f", struct.pack("<I", item[1]))[0] for item in found]
                assert found_distances == sorted(found_distances)
                for identity, distance in zip(truth_ids[q], truth_distances[q]):
                    # Preserve the historical ID-or-exact-distance tie convention.
                    hits += any(int(identity) == item[0] or float(distance) ==
                                struct.unpack("<f", struct.pack("<I", item[1]))[0] for item in found)
            recall.append(hits / 50000)
            strict_recall.append(strict_hits / 50000)
        assert len(set(recall)) == 1
        assert len(set(strict_recall)) == 1
        for p, batch in enumerate(batches):
            assert int(batch["pass"]) == p
            assert batch["phase"] == ("measured" if p % 2 else "primer")
            assert int(batch["round"]) == p // 2 + 1
            assert int(batch["queries"]) == 10000 and int(batch["threads"]) == 16
            elapsed = int(batch["elapsed_us"])
            assert elapsed > 0
            seconds = f32(f32(elapsed) / f32(1000000.0))
            close(batch["elapsed_s_float"], seconds)
            close(batch["qps_float"], f32(f32(10000.0) / seconds))
            latencies = [float(row["ms"]) for row in queries if int(row["pass"]) == p]
            assert all(np.isfinite(value) and value >= 0 for value in latencies)
            mean = 0.0
            for value in latencies:
                mean = f32(mean + value)
            close(batch["mean_ms"], f32(mean / 10000.0))
            ordered = sorted(latencies)
            for field, position in (("p50_ms", 5000), ("p95_ms", 9500), ("p99_ms", 9900)):
                close(batch[field], ordered[position])
            assert float(batch["cpu_seconds"]) >= 0
            for field in ("process_read_bytes", "process_write_bytes", "rchar", "wchar", "maxrss_kib"):
                assert int(batch[field]) >= 0
            if p % 2:
                summaries.setdefault(job["name"], []).append({
                    "repetition": job["repetition"], "round": p // 2 + 1,
                    "qps": float(batch["qps_float"]), "mean_ms": float(batch["mean_ms"]),
                    "p95_ms": float(batch["p95_ms"]), "p99_ms": float(batch["p99_ms"]),
                    "process_read_bytes": int(batch["process_read_bytes"]),
                    "process_write_bytes": int(batch["process_write_bytes"]),
                    "cpu_seconds": float(batch["cpu_seconds"]),
                    "maxrss_kib": int(batch["maxrss_kib"]), "recall_at5": recall[p],
                    "strict_id_recall_at5": strict_recall[p],
                })
        total_queries += len(queries)
        total_answers += len(answers)
    results = {"settings": {}, "verified_query_rows": total_queries, "verified_answer_rows": total_answers,
               "labels": "direct=new shared backend adapter without manager;not original private/native",
               "comparability": "Direct/managed within tenant count compares end-to-end entrypoints on the same graph, "
                                "with identical null SearchStats, but preallocation/startup state differ;not pure dispatch overhead. "
                                "1vs32 uses frozen different graphs/search work;no pure manager-overhead claim.",
               "verification": "Exact answers across every pass/mode/backend/repetition within each tenant count; "
                               "actual graph hashes equal;all imported posting manifests equal;all statuses success."}
    for name, measured in summaries.items():
        assert len(measured) == 6
        results["settings"][name] = {
            "median_qps": statistics.median(row["qps"] for row in measured),
            "median_qps_round1": statistics.median(row["qps"] for row in measured if row["round"] == 1),
            "median_qps_round2": statistics.median(row["qps"] for row in measured if row["round"] == 2),
            "min_qps": min(row["qps"] for row in measured),
            "max_qps": max(row["qps"] for row in measured),
            "median_mean_ms": statistics.median(row["mean_ms"] for row in measured),
            "median_p95_ms": statistics.median(row["p95_ms"] for row in measured),
            "median_p99_ms": statistics.median(row["p99_ms"] for row in measured),
            "recall_at5": measured[0]["recall_at5"], "rounds": measured,
            "strict_id_recall_at5": measured[0]["strict_id_recall_at5"],
        }
    output = HERE / "results.json"
    rendered = json.dumps(results, indent=2, sort_keys=True) + "\n"
    if output.exists():
        assert output.read_text() == rendered, "Published aggregates do not recompute"
    else:
        output.write_text(rendered)
    if (HERE / "summary.csv").exists():
        with (HERE / "summary.csv").open(newline="") as stream:
            summary = list(csv.DictReader(stream))
        assert len(summary) == len(config["settings"])
        for row in summary:
            value = results["settings"][f"{row['backend']}-{row['mode']}-{row['tenants']}"]
            for field in ("median_qps", "min_qps", "max_qps", "median_mean_ms", "median_p95_ms",
                          "median_p99_ms", "recall_at5"):
                close(row[field], value[field])
            close(row["median_client_cpu_seconds_per10000"], statistics.median(
                item["cpu_seconds"] for item in value["rounds"]))
            close(row["median_client_read_bytes_per10000"], statistics.median(
                item["process_read_bytes"] for item in value["rounds"]))
            assert int(row["max_client_rss_kib"]) == max(item["maxrss_kib"] for item in value["rounds"])
    if (HERE / "resource-accounting.json").exists():
        expected = []
        for command in commands:
            for name, before in command["cluster_before"]["containers"].items():
                after = command["cluster_after"]["containers"][name]
                cpu = []
                io = []
                for sample in (before, after):
                    cpu.append({key: int(value) for key, value in
                                (line.split() for line in sample["cpu.stat"].splitlines())})
                    totals = {}
                    for line in sample["io.stat"].splitlines():
                        for item in line.split()[1:]:
                            key, value = item.split("=")
                            totals[key] = totals.get(key, 0) + int(value)
                    io.append(totals)
                expected.append({
                    "command": command["label"], "container": name,
                    "scope": "whole client process INCLUDING restore/load/teardown;NOT query-batch-only",
                    "cpu_seconds": (cpu[1]["usage_usec"] - cpu[0]["usage_usec"]) / 1e6,
                    "throttled_seconds": (cpu[1].get("throttled_usec", 0) - cpu[0].get("throttled_usec", 0)) / 1e6,
                    "read_bytes": io[1].get("rbytes", 0) - io[0].get("rbytes", 0),
                    "write_bytes": io[1].get("wbytes", 0) - io[0].get("wbytes", 0),
                    "memory_current_after_bytes": int(after["memory.current"]),
                    "memory_peak_lifetime_bytes": int(after["memory.peak"]),
                })
        assert json.loads((HERE / "resource-accounting.json").read_text()) == expected
    if (HERE / "README.md").exists():
        report = (HERE / "README.md").read_text()
        for setting in config["settings"]:
            value = results["settings"][setting["name"]]
            row = (f"| {setting['backend']} | {setting['mode']} | {setting['tenants']} | "
                   f"{value['median_qps']:.1f} | {value['min_qps']:.1f}–{value['max_qps']:.1f} | "
                   f"{value['median_p95_ms']:.3f} | {100 * value['recall_at5']:.2f}% |")
            assert row in report, f"Report table mismatch: {setting['name']}"
    if (HERE / "configs/posting_backend_perf.cpp").exists():
        identity = json.loads((HERE / "configs/identity.json").read_text())
        assert hashlib.sha256((HERE / "configs/posting_backend_perf.cpp").read_bytes()).hexdigest() == identity["harness_sha256"]
        if (HERE / "configs/postingbackendperf").exists():
            assert hashlib.sha256((HERE / "configs/postingbackendperf").read_bytes()).hexdigest() == identity["binary_sha256"]
    manifest = HERE / "artifacts.sha256"
    if manifest.exists():
        for line in manifest.read_text().splitlines():
            checksum, name = line.split("  ", 1)
            assert hashlib.sha256((HERE / name).read_bytes()).hexdigest() == checksum, name
    print(f"Verified {total_queries} queries / {total_answers} answers, {len(summaries)} settings,6 measured rounds each.")


if __name__ == "__main__":
    main()
