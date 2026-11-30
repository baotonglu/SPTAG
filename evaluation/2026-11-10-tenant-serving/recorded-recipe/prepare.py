#!/usr/bin/env python3
"""Prepare fixed, disjoint SIFT partitions and per-tenant exact truth."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys

os.environ["OPENBLAS_NUM_THREADS"] = "1"
os.environ["OMP_NUM_THREADS"] = "8"
import numpy as np

ROOT = Path(__file__).resolve().parent
REPO = Path("/home/baotonglu/SPTAG")
OLD = ROOT.parent / "sift1m-matched-20261110"
sys.path.insert(0, str(REPO / "Test"))
import sift_benchmark as sift


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def sizes(total, count, skew):
    if not skew:
        result = np.full(count, total // count, dtype=np.int64)
        result[:total % count] += 1
        return result
    result = np.full(count, 10000, dtype=np.int64)
    weights = np.arange(1, count + 1, dtype=np.float64) ** -1.15
    while (remaining := total - int(result.sum())) > 0:
        available = result < 1000000
        allocation = weights * available
        allocation = allocation / allocation.sum() * remaining
        extra = np.minimum(np.floor(allocation).astype(np.int64), 1000000 - result)
        if not extra.any():
            order = np.argsort(-(allocation - np.floor(allocation)), kind="stable")
            for index in order:
                if remaining and result[index] < 1000000:
                    result[index] += 1
                    remaining -= 1
        else:
            result += extra
    assert result.sum() == total and result.min() >= 10000 and result.max() <= 1000000
    return result


def main():
    os.sched_setaffinity(0, sorted(os.sched_getaffinity(0))[:16])
    data = ROOT / "input"
    data.mkdir(exist_ok=True)
    base = data / "sift-first-4m.u8bin"
    if not base.exists():
        payload = data / "base-4m-payload.download"
        headers = data / "download-headers.txt"
        url = "https://dl.fbaipublicfiles.com/billion-scale-ann-benchmarks/bigann/base.1B.u8bin"
        subprocess.run(["curl", "--fail", "--location", "--retry", "2",
                        "--range", "8-512000007", "--max-filesize", "512000000",
                        "--limit-rate", "20M", "--max-time", "600",
                        "--dump-header", str(headers), "--output", str(payload), url], check=True)
        assert payload.stat().st_size == 512000000
        assert "content-range: bytes 8-512000007/128000000008" in headers.read_text().lower()
        with base.open("xb") as target, payload.open("rb") as source:
            target.write(struct.pack("<ii", 4000000, 128))
            shutil.copyfileobj(source, target, 8 << 20)
        payload.unlink()
    vectors = sift.read_vectors(np, base)
    old_vectors = sift.read_vectors(np, OLD / "input/sift-first-1m.u8bin")
    assert np.array_equal(vectors[:1000000], old_vectors)
    for name in ("query.public.10K.u8bin", "queries-200.u8bin"):
        destination = data / name
        if not destination.exists():
            shutil.copy2(OLD / "input" / name, destination)
    queries = sift.read_vectors(np, data / "queries-200.u8bin")
    profile = ROOT / "profile.ini"
    if not profile.exists():
        shutil.copy2(REPO / "Test/tenant_sift1m.ini", profile)
    cases = [
        ("1m-1-equal", 1000000, 1, False),
        ("1m-8-equal", 1000000, 8, False),
        ("1m-32-equal", 1000000, 32, False),
        ("1m-128-equal", 1000000, 128, False),
        ("4m-32-equal", 4000000, 32, False),
        ("4m-32-zipf", 4000000, 32, True),
        ("4m-128-zipf", 4000000, 128, True),
    ]
    manifest = {"seed": 20261110, "zipf_exponent": 1.15,
                "input_sha256": {p.name: sift.checksum(p) for p in (base, data / "query.public.10K.u8bin",
                                                                  data / "queries-200.u8bin", profile)},
                "cases": []}
    for name, total, count, skew in cases:
        directory = ROOT / "fixtures" / name
        directory.mkdir(parents=True, exist_ok=True)
        counts = sizes(total, count, skew)
        order = np.random.default_rng(20261110).permutation(total).astype(np.int32)
        entry = {"name": name, "total": total, "tenants": count,
                 "distribution": "bounded-zipf" if skew else "equal",
                 "min": int(counts.min()), "median": float(np.median(counts)), "max": int(counts.max()),
                 "coefficient_of_variation": float(counts.std() / counts.mean()), "partitions": []}
        start = 0
        lines = []
        for tenant, amount in enumerate(counts):
            tenant_name = f"tenant-{tenant:03d}"
            ids = np.sort(order[start:start + amount])
            start += int(amount)
            path = directory / f"{tenant_name}.u8bin"
            mapping = directory / f"{tenant_name}-source-ids.npy"
            truth_path = directory / f"{tenant_name}-truth.npz"
            if not path.exists():
                sift.write_vectors(path, vectors[ids])
                np.save(mapping, ids)
            assert path.stat().st_size == 8 + int(amount) * 128
            partition = sift.read_vectors(np, path)
            assert np.array_equal(partition, vectors[ids])
            if not truth_path.exists():
                truth_ids, distances = sift.truth(np, partition, queries)
                np.savez(truth_path, ids=truth_ids, distances=distances)
            entry["partitions"].append({"name": tenant_name, "count": int(amount),
                                        "vectors": str(path), "sha256": sift.checksum(path),
                                        "source_ids": str(mapping), "truth": str(truth_path),
                                        "truth_sha256": sift.checksum(truth_path)})
            lines.append(f"{tenant_name} {path} {amount}\n")
        assert start == total
        (directory / "manifest.txt").write_text("".join(lines))
        manifest["cases"].append(entry)
        save(ROOT / "partitions.json", manifest)
        print(f"prepared {name}: {count} tenants, {total} vectors, CV={entry['coefficient_of_variation']:.4f}",
              flush=True)
    print("All seven partitions and per-tenant exact truth completed", flush=True)


if __name__ == "__main__":
    main()
