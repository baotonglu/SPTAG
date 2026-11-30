#!/usr/bin/env python3
"""Offline recomputation: every query/status/ranked distance bit, timing, and truth recall."""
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
SHARED = HERE.parent / "2026-11-12-pluggable-postings-10k"


def load(path):
    with gzip.open(path, "rt", newline="") as stream:
        return list(csv.DictReader(stream))


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def f32(value):
    return struct.unpack("<f", struct.pack("<f", value))[0]


def close(actual, expected):
    assert abs(float(actual)-expected) <= max(1e-8, abs(expected)*2e-7), (actual, expected)


def main():
    config = json.loads((HERE / "configs/campaign.json").read_text())
    assert config["queries"] == 10000 and config["statistics"] is None
    assert config["query_sha256"] == hashlib.sha256((HERE / "inputs/queries-10000.u8bin").read_bytes()).hexdigest()
    commands = json.loads((HERE / "raw/commands.json").read_text())
    jobs = json.loads((HERE / "raw/jobs.json").read_text())
    expected_labels = [f"r{r}-{b}" for r, order in enumerate(config["orders"]) for b in order]
    assert [r["label"] for r in commands if r["label"] in expected_labels] == expected_labels
    assert len(jobs) == 9 and all(r["returncode"] == 0 and "error" not in r for r in commands if r["label"] in expected_labels)
    failures = json.loads((HERE / "failure-accounting.json").read_text())
    assert failures["complete_processes"] == 9
    assert [(r["label"],r["returncode"]) for r in failures["failed_processes"]] == [("r0-tikv",1)]
    assert json.loads((HERE / "raw/source-unchanged.json").read_text())["all_sha256_match"]
    assert json.loads((HERE / "raw/post-query-validation.json").read_text())["all_frozen_files_unchanged"]
    native_metadata = json.loads((HERE / "configs/frozen-metadata-sha256.json").read_text())
    shared_metadata = json.loads((HERE / "configs/shared-complete-loaded-files.json").read_text())
    assert all(value == {key.split("/",1)[1]:checksum for key,checksum in shared_metadata.items()}
               for value in native_metadata.values())
    manifest = (HERE / "inputs/postings-rocksdb.csv").read_bytes()
    assert all((HERE / f"inputs/postings-{b}.csv").read_bytes() == manifest for b in ("fileio", "tikv"))
    truth = np.load(HERE / "inputs/truth-1.npz")
    truth_ids, truth_distances = truth["ids"], truth["distances"]
    assert truth_ids.shape == truth_distances.shape == (10000, 5)
    shared_results = json.loads((HERE / "inputs/shared-results.json").read_text())["settings"]
    references = {}
    for backend in ("rocksdb", "fileio", "tikv"):
        for mode in ("direct", "managed"):
            rows = load(HERE / "inputs" / f"shared-{backend}-{mode}-answers.csv.gz")
            references[backend, mode] = {(int(r["query"]), int(r["rank"])): (int(r["id"]), int(r["distance_bits"]))
                                          for r in rows if int(r["pass"]) == 0}
    settings, canonical, differences = {}, {}, {}
    total_queries = total_answers = 0
    for job in jobs:
        directory = HERE / "raw" / job["label"]
        runtime = json.loads((directory / "client-runtime.json").read_text())
        assert runtime["cpus"] == list(range(16)) and runtime["nice"] == 10
        assert runtime["environment"] == {"OMP_NUM_THREADS": "8", "OPENBLAS_NUM_THREADS": "1"}
        gate = json.loads((directory / "stability-gate.json").read_text())
        assert gate["quiet_samples"] >= (12 if job["backend"].startswith("tikv") else 4)
        if job["backend"].startswith("tikv"): assert gate["measurement_go"] - gate["restore_ready"] >= 90
        batches, queries, answers = [load(directory / (n+".csv.gz")) for n in ("batches", "queries", "answers")]
        assert len(batches) == 4 and len(queries) == 40000 and len(answers) == 200000
        assert {(int(r["pass"]), int(r["query"])) for r in queries} == {(p,q) for p in range(4) for q in range(10000)}
        assert {(int(r["pass"]), int(r["query"]), int(r["rank"])) for r in answers} == {(p,q,k) for p in range(4) for q in range(10000) for k in range(5)}
        assert all(int(r["status"]) == 0 and np.isfinite(float(r["ms"])) and float(r["ms"]) >= 0 for r in queries)
        exact = {(int(r["pass"]), int(r["query"]), int(r["rank"])): (int(r["id"]), int(r["distance_bits"])) for r in answers}
        current = {(q,k): exact[0,q,k] for q in range(10000) for k in range(5)}
        assert all(value == current[q,k] for (p,q,k),value in exact.items()), job["label"]
        backend = job["backend"]
        if backend not in canonical: canonical[backend] = current
        assert current == canonical[backend], "Native repetition behavior differs; investigate rather than pool"
        if backend in ("fileio", "tikv-distributed"): assert current == canonical["rocksdb"]
        reference_backend = "tikv" if backend.startswith("tikv") else backend
        for mode in ("direct", "managed"):
            differing = [key for key, value in current.items() if references[reference_backend,mode][key] != value]
            differences[backend+"-vs-"+mode] = {"differing_ranked_answers": len(differing), "total": 50000,
                                               "examples": [{"query":q,"rank":k,"native":current[q,k],
                                                             "shared":references[reference_backend,mode][q,k]} for q,k in differing[:10]]}
        hits = strict_hits = 0
        for q in range(10000):
            ids = set(int(i) for i in truth_ids[q])
            dists = set(float(d) for d in truth_distances[q])
            for k in range(5):
                vid, bits = current[q,k]
                dist = struct.unpack("<f", struct.pack("<I", bits))[0]
                assert 0 <= vid < 1000000 and np.isfinite(dist)
                strict_hits += vid in ids
                hits += vid in ids or dist in dists
        for p, batch in enumerate(batches):
            assert int(batch["pass"]) == p and batch["phase"] == ("measured" if p%2 else "warmup")
            assert int(batch["queries"]) == 10000 and int(batch["threads"]) == 16
            latency = [float(r["ms"]) for r in queries if int(r["pass"]) == p]
            ordered = sorted(latency)
            seconds = f32(int(batch["elapsed_us"])/f32(1000000))
            close(batch["elapsed_s_float"], seconds)
            close(batch["qps_float"], f32(10000/seconds))
            mean = f32(0)
            for value in latency: mean = f32(mean+value)
            close(batch["mean_ms"], f32(mean/10000))
            for key, pos in (("p50_ms",5000),("p95_ms",9500),("p99_ms",9900)): close(batch[key], ordered[pos])
            if p%2:
                row = {k:float(batch[k]) for k in ("mean_ms","p50_ms","p95_ms","p99_ms","cpu_seconds")}
                row.update(qps=float(batch["qps_float"]), repetition=job["repetition"], round=p//2+1,
                           process_read_bytes=int(batch["process_read_bytes"]),
                           process_write_bytes=int(batch["process_write_bytes"]), maxrss_kib=int(batch["maxrss_kib"]),
                           recall_at5=hits/50000, strict_id_recall_at5=strict_hits/50000)
                settings.setdefault(backend, []).append(row)
        total_queries += len(queries)
        total_answers += len(answers)
    summary = {}
    for backend, rows in settings.items():
        assert len(rows) == 6
        median = statistics.median(r["qps"] for r in rows)
        reference_backend = "tikv" if backend.startswith("tikv") else backend
        summary[backend] = {"median_qps": median, "min_qps": min(r["qps"] for r in rows),
                            "max_qps": max(r["qps"] for r in rows),
                            "median_p95_ms": statistics.median(r["p95_ms"] for r in rows),
                            "median_p99_ms": statistics.median(r["p99_ms"] for r in rows),
                            "recall_at5": rows[0]["recall_at5"], "rounds": rows,
                            "shared_comparison": {mode: {
                                "shared_median_qps": shared_results[f"{reference_backend}-{mode}-1"]["median_qps"],
                                "native_over_shared_qps": median/shared_results[f"{reference_backend}-{mode}-1"]["median_qps"]
                                if differences[backend+"-vs-"+mode]["differing_ranked_answers"] == 0 else None,
                                "exact_ranked_answer_parity": differences[backend+"-vs-"+mode]["differing_ranked_answers"] == 0}
                                for mode in ("direct","managed")}}
    save(HERE / "results.json", {"settings":summary, "exact_comparison":differences,
                                 "verified_queries":total_queries, "verified_ranked_answers":total_answers,
                                 "diagnostic": {"native_tikv_local_map_smoke":
                                     json.loads((HERE / "validation/build-tests.json").read_text())["backends"]["tikv"],
                                     "full10k_attempt": "r0-tikv fatally returned fewer than5 valid results in excluded warmup; "
                                     "raw partial attempt retained, not retried or pooled",
                                     "main_tikv_policy": "Original intended distributed version map, without local version cache"},
                                 "interpretation":"Native single1M vs historical shared single1M. TiKV uses a fresh isolated cluster "
                                 "but region topology can change during queries; not a paired capacity comparison. "
                                 "Native intended TiKV has remote version-map work absent from shared/local-map paths."})
    with (HERE / "summary.csv").open("w") as stream:
        writer = csv.writer(stream)
        writer.writerow(["backend","native_median_qps","min_qps","max_qps","p95_ms","p99_ms","recall_at5","shared_direct_qps","shared_managed_qps"])
        for b, r in summary.items():
            writer.writerow([b,r["median_qps"],r["min_qps"],r["max_qps"],r["median_p95_ms"],r["median_p99_ms"],r["recall_at5"],
                             r["shared_comparison"]["direct"]["shared_median_qps"],r["shared_comparison"]["managed"]["shared_median_qps"]])
    print(json.dumps({"verified_queries":total_queries,"verified_answers":total_answers,
                      "median_qps":{b:r["median_qps"] for b,r in summary.items()},
                      "exact_comparison":differences},indent=2))


if __name__ == "__main__":
    main()
