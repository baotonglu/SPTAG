#!/usr/bin/env python3
"""Verify every status, answer, exact distance, frozen graph, and measured timing."""
from collections import Counter
import csv
import gzip
import json
import math
from pathlib import Path
import statistics
import sys

import numpy as np

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent / "2026-11-12-sift10m-all-backends"
ROOT = Path("/datadisk/sptag-backends-bdc176fc/sift10m-all-20261112")
sys.path.insert(0, str(PREVIOUS))
import analyze as original
original.HERE = HERE


def rows(path):
    with gzip.open(path, "rt", newline="") as stream:
        return list(csv.DictReader(stream))


def normalized_files(path):
    files = json.loads(path.read_text())
    labels = sorted({name.split("/")[0] for name in files})
    return {f"{i}/{name.split('/', 1)[1]}": digest
            for i, label in enumerate(labels) for name, digest in files.items() if name.startswith(label + "/")}


def main():
    partial = sys.argv[1:] == ["--partial"]
    config = json.loads((HERE / "configs/campaign.json").read_text())
    jobs = json.loads((HERE / "raw/jobs.json").read_text())
    expected = {(setting["name"], repetition) for setting in config["settings"] for repetition in range(3)}
    observed = {(job["name"], job["repetition"]) for job in jobs}
    assert observed <= expected and len(observed) == len(jobs)
    frozen_path = HERE / "validation/frozen-inputs-unchanged.json"
    frozen_verified = frozen_path.is_file() and json.loads(frozen_path.read_text())["all_sha256_match"]
    if not partial:
        assert observed == expected
        assert frozen_verified
    references, recalls, summaries = {}, {}, {}
    query = original.vectors(ROOT / "queries-10000.u8bin")
    commands = {row["label"]: row for row in json.loads((HERE / "raw/commands.json").read_text())}
    for job in jobs:
        count, label = job["tenants"], job["label"]
        report = HERE / "raw" / label
        assert commands[label]["returncode"] == 0 and "error" not in commands[label]
        retirement = json.loads((report / "physical-retirement.json").read_text())
        assert retirement["state"] == "complete" and retirement["stopped_ports_closed"]
        assert retirement["temporary_pd_and_tikv_data_deleted"] and retirement["containers_removed"]
        canonical = original.canonical_answers(job, count)
        if count in references:
            assert np.array_equal(references[count], canonical)
        else:
            references[count] = canonical
            found = canonical[:, :, 0]
            distances = canonical[:, :, 1].astype(np.uint32).view(np.float32)
            assert np.isfinite(distances).all() and (distances[:, :-1] <= distances[:, 1:]).all()
            assert all(len(set(row)) == 5 for row in found)
            for tenant in range(count):
                selected = np.arange(tenant, 10000, count)
                path = (ROOT / "sift-first-10m.u8bin" if count == 1 else
                        ROOT / f"partitions-{count}/tenant-{tenant:03d}.u8bin")
                data = original.vectors(path)
                delta = data[found[selected]].astype(np.int32) - query[selected, None, :].astype(np.int32)
                assert np.array_equal(np.sum(delta * delta, axis=2), distances[selected])
            with np.load(PREVIOUS / f"inputs/truth-{count}.npz") as truth:
                tied = sum(sum((Counter(map(int, actual)) & Counter(map(int, wanted))).values())
                           for actual, wanted in zip(distances, truth["distances"])) / 50000
                strict = sum(len(set(map(int, actual)) & set(map(int, wanted)))
                             for actual, wanted in zip(found, truth["ids"])) / 50000
            recalls[count] = dict(recall_at5=tied, strict_id_recall_at5=strict)
        assert normalized_files(report / "loaded-files.json") == normalized_files(
            PREVIOUS / f"raw/r0-rocksdb-direct-{count}/loaded-files.json")
        configs = json.loads((report / "loaded-configs.json").read_text())
        assert len(configs) == count
        assert all(all(f"{key}={value}\n" in text for key, value in (
            ("Layers", 2), ("MaxCheck", 4096), ("SearchInternalResultNum", 64),
            ("PostingPageLimit", 4), ("SearchPostingPageLimit", 4), ("BufferLength", 4)))
                   for text in configs.values())
        runtime = json.loads((report / "client-runtime.json").read_text())
        assert runtime["cpus"] == list(range(16)) and runtime["nice"] == 10
        assert runtime["environment"] == {"OMP_NUM_THREADS": "8", "OPENBLAS_NUM_THREADS": "1"}
        phases = json.loads((report / "phase-times.json").read_text())
        assert phases["restore-ready"] <= phases["measurement-go"] <= phases["pass-0-start"]
        for p in range(4):
            assert phases[f"pass-{p}-start"] <= phases[f"pass-{p}-done"]
            if p:
                assert phases[f"pass-{p-1}-done"] <= phases[f"pass-{p}-start"]
        gate = json.loads((report / "stability-gate.json").read_text())
        assert gate["quiet_samples"] >= 12 and gate["measurement_go"] - gate["restore_ready"] >= 90
        samples = [json.loads(line) for line in (report / "server-samples.jsonl").read_text().splitlines()]
        before = [sample for sample in samples if sample["time"] <= phases["measurement-go"]][-13:]
        assert len(before) == 13 and len({sample["topology_sha256"] for sample in before}) == 1
        for a, b in zip(before, before[1:]):
            assert b["background_total"] == 0
            assert (b["write_bytes"] - a["write_bytes"]) / (b["time"] - a["time"]) < 8 << 20
        for sample in samples:
            for name, container in sample["containers"].items():
                size, cpus = (12, 8) if name.endswith("-tikv") else (2, 2)
                assert int(container["memory.max"]) == size << 30
                quota, period = map(int, container["cpu.max"].split())
                assert quota == cpus * period
        case = f"s{count}-r{job['repetition']}-{job['mode']}"
        server_config = HERE / "clusters" / case / "configs/tikv.toml"
        assert server_config.read_bytes() == (
            PREVIOUS / "clusters/shared1-r0-direct/configs/tikv.toml").read_bytes()
        queries, batches = rows(report / "queries.csv.gz"), rows(report / "batches.csv.gz")
        assert len(queries) == 40000 and len(batches) == 4
        assert [(int(row["pass"]), int(row["query"])) for row in queries] == [
            (p, q) for p in range(4) for q in range(10000)]
        assert all(int(row["status"]) == 0 for row in queries)
        assert all(row["tenant"] == f"tenant-{int(row['query']) % count:03d}" for row in queries)
        for p, batch in enumerate(batches):
            assert int(batch["pass"]) == p and int(batch["queries"]) == 10000 and int(batch["threads"]) == 16
            assert batch["phase"] == ("measured" if p % 2 else "primer")
            latency = [float(row["ms"]) for row in queries[p*10000:(p+1)*10000]]
            assert all(math.isfinite(value) and value >= 0 for value in latency)
            seconds = original.f32(original.f32(int(batch["elapsed_us"])) / 1000000.0)
            original.near(batch["elapsed_s_float"], seconds)
            original.near(batch["qps_float"], original.f32(10000.0 / seconds))
            average = 0.0
            for value in latency:
                average = original.f32(average + value)
            original.near(batch["mean_ms"], original.f32(average / 10000.0))
            ordered = sorted(latency)
            for key, position in (("p50_ms", 5000), ("p95_ms", 9500), ("p99_ms", 9900)):
                original.near(batch[key], ordered[position])
            if p % 2:
                summaries.setdefault(job["name"], []).append(dict(
                    repetition=job["repetition"], round=p//2+1, qps=float(batch["qps_float"]),
                    mean_ms=float(batch["mean_ms"]), p99_ms=float(batch["p99_ms"])))
    result = dict(complete=observed == expected and frozen_verified, frozen_inputs_verified=frozen_verified,
                  verified_processes=len(jobs),
                  verified_queries=40000*len(jobs), verified_answers=200000*len(jobs), settings={})
    for setting in config["settings"]:
        rounds = summaries.get(setting["name"], [])
        result["settings"][setting["name"]] = dict(
            complete=len(rounds) == 6, verified_measured_rounds=len(rounds), rounds=rounds,
            recall=recalls.get(setting["tenants"]),
            median_available_qps=statistics.median(row["qps"] for row in rounds) if rounds else None)
    (HERE / "validation/summary.json").write_text(json.dumps(result, indent=2) + "\n")
    lines = ["# Verified SIFT10M TiKV rerun results", "",
             f"Complete: **{result['complete']}**; verified processes: **{len(jobs)}/12**.",
             "Only successful, independently verified production-path processes are included.", "",
             "| Setting | Measured rounds | Median QPS | Range | Recall@5 |",
             "| --- | ---: | ---: | ---: | ---: |"]
    for name, row in result["settings"].items():
        rounds = row["rounds"]
        if row["complete"]:
            qps = [r["qps"] for r in rounds]
            values = (f"{statistics.median(qps):.1f}", f"{min(qps):.1f}-{max(qps):.1f}",
                      f"{100 * row['recall']['recall_at5']:.3f}%")
        else:
            values = ("N/A", "N/A", "N/A")
        lines.append(f"| {name} | {len(rounds)}/6 | {' | '.join(values)} |")
    lines += ["", f"Verified: {result['verified_queries']:,} query rows / "
              f"{result['verified_answers']:,} answer rows.",
              "Per-RPC timeout semantics differ from the old broken whole-batch timeout.",
              "See README.md for protocol, bounds and comparability limitations.", ""]
    (HERE / "results.md").write_text("\n".join(lines))
    print(json.dumps({key: value for key, value in result.items() if key != "settings"}), flush=True)


if __name__ == "__main__":
    main()
