#!/usr/bin/env python3
"""Offline strict verification; complete results require45 successful processes/15 settings."""
from collections import Counter
import argparse
import csv
import gzip
import hashlib
import json
from pathlib import Path
import statistics
import struct

import numpy as np

from prepare import HERE, ROOT, save, sha, vectors, native_content


def rows(path):
    with gzip.open(path, "rt", newline="") as stream:
        return list(csv.DictReader(stream))


def f32(value):
    return struct.unpack("<f", struct.pack("<f", value))[0]


def near(actual, expected):
    assert abs(float(actual)-expected) <= max(1e-8, abs(expected)*2e-7), (actual, expected)


def canonical_answers(job, count):
    answers = rows(HERE / "raw" / job["label"] / "answers.csv.gz")
    assert len(answers) == 200000
    expected = [(p, q, k) for p in range(4) for q in range(10000) for k in range(5)]
    assert [(int(r["pass"]), int(r["query"]), int(r["rank"])) for r in answers] == expected
    canonical = np.asarray([(int(r["id"]), int(r["distance_bits"])) for r in answers[:50000]], np.int64)
    for p in range(1, 4):
        assert np.array_equal(canonical, np.asarray([
            (int(r["id"]), int(r["distance_bits"])) for r in answers[p*50000:(p+1)*50000]], np.int64))
    assert ((canonical[:, 0] >= 0) & (canonical[:, 0] < 10000000 // count)).all()
    if job["mode"] != "native":
        assert all(r["tenant"] == f"tenant-{int(r['query']) % count:03d}" for r in answers)
    return canonical.reshape(10000, 5, 2)


def setting_summary(setting, rounds, commands, recalls, allow_incomplete, native_verified=True):
    name = setting["name"]
    attempts = [r for r in commands if r["label"].split("-", 1)[1] == name]
    failed = [r["label"] for r in attempts if r["returncode"] != 0 or "error" in r]
    if len(rounds) != 6:
        assert allow_incomplete
        return dict(status="partial" if rounds else "failed" if failed else "not-measured",
                    verified_rounds=len(rounds), failed_processes=failed,
                    attempted_processes=len(attempts), rounds=rounds)
    return dict(
        status="unverified-integrity" if name == "native-tikv-1" and not native_verified else "complete",
        verified_rounds=6, attempted_processes=len(attempts), failed_processes=failed,
        median_qps=statistics.median(r["qps"] for r in rounds),
        min_qps=min(r["qps"] for r in rounds), max_qps=max(r["qps"] for r in rounds),
        median_p99_ms=statistics.median(r["p99_ms"] for r in rounds),
        max_client_rss_kib=max(r["maxrss_kib"] for r in rounds),
        median_client_cpu_seconds=statistics.median(r["cpu_seconds"] for r in rounds),
        median_client_read_bytes=statistics.median(r["read_bytes"] for r in rounds),
        median_client_write_bytes=statistics.median(r["write_bytes"] for r in rounds),
        **recalls[setting["tenants"]], rounds=rounds)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-incomplete", action="store_true",
                        help="Verify successful processes only; explicitly mark missing/failed settings")
    args = parser.parse_args()
    config = json.loads((HERE / "configs/campaign.json").read_text())
    jobs = json.loads((HERE / "raw/jobs.json").read_text())
    commands = json.loads((HERE / "raw/commands.json").read_text())
    assert len({j["label"] for j in jobs}) == len(jobs)
    expected = {(s["name"], r) for s in config["settings"] for r in range(3)}
    observed = {(j["name"], j["repetition"]) for j in jobs}
    assert observed <= expected
    assert len({r["label"] for r in commands}) == len(commands), "No automatic query reruns"
    expected_labels = {f"r{r}-{name}" for name, r in expected}
    assert {r["label"] for r in commands} <= expected_labels
    successful = {r["label"] for r in commands if r["returncode"] == 0 and "error" not in r}
    assert {j["label"] for j in jobs} <= successful
    if not args.allow_incomplete:
        assert len(jobs) == 45 and observed == expected
        assert all(r["returncode"] == 0 and "error" not in r for r in commands)
    assert len(config["settings"]) == 15
    assert json.loads((HERE / "validation/source-unchanged.json").read_text())["all_sha256_match"]
    before_native = json.loads((HERE / "configs/native-pre-query-frozen.json").read_text())
    after_native = json.loads((HERE / "validation/native-post-query-frozen.json").read_text())
    assert native_content(before_native) == native_content(after_native)
    first = HERE / "configs/native-pre-query-frozen-first-local-measurements.json"
    if first.exists():
        original_native = json.loads(first.read_text())
        assert native_content(original_native) == native_content(after_native)
    inputs = json.loads((HERE / "configs/input-sha256.json").read_text())
    assert all(sha(Path(path)) == checksum for path, checksum in inputs.items())
    query = vectors(HERE / "inputs/queries-10000.u8bin")
    assert sha(HERE / "inputs/queries-10000.u8bin") == config["query_sha256"]
    assert sha(Path(config["query"])) == config["query_sha256"]
    references, file_references, recalls, summaries = {}, {}, {}, {}
    total_queries = total_answers = 0
    region_changes = {}
    for job in jobs:
        count = job["tenants"]
        report = HERE / "raw" / job["label"]
        canonical = canonical_answers(job, count)
        if count in references:
            assert np.array_equal(canonical, references[count]), job["label"]
        else:
            references[count] = canonical
            found = canonical[:, :, 0]
            bits = canonical[:, :, 1].astype(np.uint32)
            distance = bits.view(np.float32)
            assert np.isfinite(distance).all()
            assert (distance[:, :-1] <= distance[:, 1:]).all()
            assert all(len(set(row)) == 5 for row in found)
            for tenant in range(count):
                selected = np.arange(tenant, 10000, count)
                data = vectors(ROOT / "sift-first-10m.u8bin" if count == 1 else
                               ROOT / f"partitions-{count}/tenant-{tenant:03d}.u8bin")
                delta = data[found[selected]].astype(np.int32) - query[selected, None, :].astype(np.int32)
                exact = np.sum(delta * delta, axis=2)
                assert np.array_equal(exact, distance[selected]), (job["label"], tenant)
            with np.load(HERE / f"inputs/truth-{count}.npz") as truth:
                strict = sum(len(set(map(int, actual)) & set(map(int, wanted)))
                             for actual, wanted in zip(found, truth["ids"])) / 50000
                tied = sum(sum((Counter(map(int, actual)) & Counter(map(int, wanted))).values())
                           for actual, wanted in zip(distance, truth["distances"])) / 50000
            recalls[count] = dict(recall_at5=tied, strict_id_recall_at5=strict)
        files = json.loads((report / "loaded-files.json").read_text())
        normalized = {}
        labels = sorted({name.split("/")[0] for name in files})
        assert len(labels) == count
        for i, label in enumerate(labels):
            for name, value in files.items():
                if name.startswith(label + "/"):
                    normalized[f"{i}/" + name.split("/", 1)[1]] = value
        if count in file_references:
            assert normalized == file_references[count], f"Loaded graph/map parity failed: {job['label']}"
        else:
            file_references[count] = normalized
        assert sum(name.endswith("DeletedIDs.bin_0") for name in normalized) == count
        assert sum(name.endswith("DeletedIDs.bin_1") for name in normalized) == count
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
        needed, minimum = (12, 90) if job["backend"] == "tikv" else (4, 0)
        assert gate["quiet_samples"] >= needed
        assert gate["measurement_go"] - gate["restore_ready"] >= minimum
        samples = [json.loads(line) for line in (report / "server-samples.jsonl").read_text().splitlines()]
        before = [s for s in samples if s["time"] <= phases["measurement-go"]][-needed-1:]
        assert len(before) == needed+1
        assert len({s["topology_sha256"] for s in before}) == 1
        for a, b in zip(before, before[1:]):
            assert b["background_total"] == 0
            assert (b["write_bytes"]-a["write_bytes"])/(b["time"]-a["time"]) < 8 << 20
        region_changes[job["label"]] = [
            dict(time=b["time"], before=a["topology_sha256"], after=b["topology_sha256"],
                 passes_started=b["passes_started"], passes_done=b["passes_done"])
            for a, b in zip(samples, samples[1:]) if a["topology_sha256"] != b["topology_sha256"]]
        queries = rows(report / "queries.csv.gz")
        batches = rows(report / "batches.csv.gz")
        assert len(queries) == 40000 and len(batches) == 4
        assert [(int(r["pass"]), int(r["query"])) for r in queries] == [(p, q) for p in range(4) for q in range(10000)]
        assert all(int(r["status"]) == 0 for r in queries)
        if "attempted" in queries[0]:
            assert all(int(r["attempted"]) == 1 for r in queries)
        if job["mode"] != "native":
            assert all(r["tenant"] == f"tenant-{int(r['query']) % count:03d}" for r in queries)
        for p, batch in enumerate(batches):
            assert int(batch["pass"]) == p and int(batch["queries"]) == 10000 and int(batch["threads"]) == 16
            assert np.isfinite(float(batch["cpu_seconds"])) and float(batch["cpu_seconds"]) >= 0
            assert int(batch["maxrss_kib"]) > 0
            assert int(batch["process_read_bytes"]) >= 0 and int(batch["process_write_bytes"]) >= 0
            warmup_label = "warmup" if job["mode"] == "native" else "primer"
            assert batch["phase"] == ("measured" if p % 2 else warmup_label)
            latency = [float(r["ms"]) for r in queries[p*10000:(p+1)*10000]]
            assert all(np.isfinite(v) and v >= 0 for v in latency)
            ordered = sorted(latency)
            seconds = f32(f32(int(batch["elapsed_us"])) / 1000000.0)
            near(batch["elapsed_s_float"], seconds)
            near(batch["qps_float"], f32(10000.0 / seconds))
            average = 0.0
            for value in latency:
                average = f32(average+value)
            near(batch["mean_ms"], f32(average/10000.0))
            for key, position in (("p50_ms", 5000), ("p95_ms", 9500), ("p99_ms", 9900)):
                near(batch[key], ordered[position])
            if p % 2:
                summaries.setdefault(job["name"], []).append(dict(
                    repetition=job["repetition"], round=p//2+1, qps=float(batch["qps_float"]),
                    p99_ms=float(batch["p99_ms"]), mean_ms=float(batch["mean_ms"]),
                    cpu_seconds=float(batch["cpu_seconds"]), maxrss_kib=int(batch["maxrss_kib"]),
                    read_bytes=int(batch["process_read_bytes"]), write_bytes=int(batch["process_write_bytes"])))
        total_queries += len(queries)
        total_answers += 200000
    manifest_parity = {}
    for count in (1, 32):
        reference = (HERE / f"inputs/postings-rocksdb-{count}.csv.gz").read_bytes()
        for backend in ("fileio", "tikv"):
            path = HERE / f"inputs/postings-{backend}-{count}.csv.gz"
            if path.exists():
                assert path.read_bytes() == reference
                manifest_parity[f"{backend}-{count}"] = "exact"
            else:
                assert args.allow_incomplete
                manifest_parity[f"{backend}-{count}"] = "not-available"
    native_tikv_integrity = {}
    if ((HERE / "inputs/native-versions.csv.gz").exists()
            or any(j["name"] == "native-tikv-1" for j in jobs)):
        for before, after in (
                ("postings-native-rocksdb.csv", "postings-native-tikv.csv"),
                ("postings-native-tikv.csv", "postings-native-tikv-after.csv"),
                ("native-versions.csv", "native-versions-after.csv")):
            paths = [HERE / "inputs" / (name + ".gz") for name in (before, after)]
            available = all(p.exists() for p in paths)
            if available:
                assert sha(paths[0]) == sha(paths[1]), (before, after)
            else:
                assert args.allow_incomplete, (before, after)
            native_tikv_integrity[after] = "exact" if available else "not-available"
    native_verified = all(value == "exact" for value in native_tikv_integrity.values())
    result = dict(settings={}, campaign_complete=observed == expected and native_verified,
                  expected_processes=45, verified_processes=len(jobs),
                  measured_rounds=sum(map(len, summaries.values())),
                  expected_query_rows=1800000, expected_answer_rows=9000000,
                  verified_query_rows=total_queries, verified_answer_rows=total_answers,
                  posting_manifest_parity=manifest_parity,
                  native_tikv_import_and_post_query_integrity=native_tikv_integrity,
                  verification_scope="Successful completed processes only; failed attempts have no certified performance or recall",
                  exact_ordered_answer_parity_within_layout=True, loaded_graph_and_both_version_layers_equal=True,
                  recall_convention="multiset exact squared-distance intersection handles ties without double counting; strict VID also reported",
                  limitations="Shared host, short fixed full10K workload; direct preallocation vs manager allocation is end-to-end, not pure overhead;1vs32 different work;native TiKV remote version work and16connections8CQ differ")
    for setting in config["settings"]:
        name, count = setting["name"], setting["tenants"]
        rounds = summaries.get(name, [])
        result["settings"][name] = setting_summary(
            setting, rounds, commands, recalls, args.allow_incomplete, native_verified)
    result["complete_settings"] = sum(s["status"] == "complete" for s in result["settings"].values())
    result["query_attempted_settings"] = sum(s["attempted_processes"] > 0 for s in result["settings"].values())
    result["attempted_processes"] = len(commands)
    result["failed_processes"] = sum(r["returncode"] != 0 or "error" in r for r in commands)
    result["unattempted_planned_labels"] = sorted(expected_labels - {r["label"] for r in commands})
    result["requested_all15_goal_met"] = result["campaign_complete"] and result["complete_settings"] == 15
    result["requested_all15_goal_unmet_for"] = [
        name for name, value in result["settings"].items() if value["status"] != "complete"]
    preparations = json.loads((HERE / "raw/preparation-commands.json").read_text())
    intervals = []
    for record in commands:
        path = HERE / "raw" / record["label"] / "phase-times.json"
        if not path.exists():
            continue
        phases = json.loads(path.read_text())
        for p in (1, 3):
            if f"pass-{p}-start" in phases:
                start = phases[f"pass-{p}-start"]
                end = phases.get(f"pass-{p}-done", record["end"])
                assert not any(max(start, row["start"]) < min(end, row["end"]) for row in preparations), \
                    ("Own preparation overlaps measured pass", record["label"], p)
                intervals.append(dict(label=record["label"], pass_number=p, start=start, end=end))
    save(HERE / "validation/own-preparation-non-overlap.json", dict(
        no_recorded_preparation_overlaps_measured_passes=True,
        preparation_commands=len(preparations), measured_pass_intervals=intervals))
    binaries = json.loads((HERE / "configs/binaries.json").read_text())
    assert all(sha(Path(path)) == checksum for path, checksum in binaries.items()), "Recorded executable changed"
    result["query_driver_provenance"] = {
        row["label"]: dict(path=row["argv"][6], sha256=binaries[row["argv"][6]]) for row in commands}
    save(HERE / "results.json", result)
    save(HERE / "validation/region-topology-changes.json", region_changes)
    with (HERE / "summary.csv").open("w", newline="") as stream:
        fields = ["setting", "status", "verified_rounds", "median_qps", "min_qps", "max_qps", "recall_at5", "strict_id_recall_at5",
                  "median_p99_ms", "max_client_rss_kib", "median_client_cpu_seconds",
                  "median_client_read_bytes", "median_client_write_bytes"]
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for name, value in result["settings"].items():
            writer.writerow(dict(setting=name, **{k: value.get(k, "") for k in fields[1:]}))
    print(f"Verified {result['complete_settings']}/15 complete settings,{len(jobs)}/45 processes,"
          f"{total_queries} query rows,{total_answers} exact answers. "
          f"Campaign complete: {result['campaign_complete']}")


if __name__ == "__main__":
    main()
