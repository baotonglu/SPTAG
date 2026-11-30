#!/usr/bin/env python3
"""Verify immutable inputs and compute exact, query-matched local-VID truth."""
import json
import shutil
import struct
import subprocess
from pathlib import Path

import numpy as np

from run import HERE, SOURCE, digest, save, tree_digest


def vectors(path):
    with path.open("rb") as stream:
        n, d = struct.unpack("<ii", stream.read(8))
    assert d == 128 and path.stat().st_size == 8 + n * d
    return np.memmap(path, dtype=np.uint8, mode="r", offset=8, shape=(n, d))


def main():
    old = HERE.parent / "2026-11-11-pluggable-postings"
    config = json.loads((old / "configs/campaign.json").read_text())
    assert not (HERE / "configs/campaign.json").exists()
    query = HERE / "inputs/queries-10000.u8bin"
    shutil.copyfile(SOURCE / "input/query.public.10K.u8bin", query)
    queries = vectors(query)
    assert queries.shape == (10000, 128)
    assert np.array_equal(queries[:200], vectors(SOURCE / "input/queries-200.u8bin"))
    sources = json.loads((old / "configs/source-files.json").read_text())
    sources[str(SOURCE / "input/query.public.10K.u8bin")] = digest(query)
    frozen = {}
    truth_evidence = []
    for count in (1, 32):
        for backend in config["backends"]:
            root = Path(config["work_root"]) / f"frozen-{backend}-{count}"
            frozen[str(root)] = tree_digest(root)
            shutil.copyfile(old / f"inputs/postings-{backend}-{count}.csv.gz",
                            HERE / f"inputs/postings-{backend}-{count}.csv.gz")
        ids = np.empty((10000, 5), dtype=np.int32)
        distances = np.empty((10000, 5), dtype=np.float64)
        names = np.asarray([f"tenant-{q % count:03d}" for q in range(10000)])
        for tenant in range(count):
            name = f"tenant-{tenant:03d}"
            fixture = SOURCE / f"fixtures/1m-{count}-equal"
            old_truth = fixture / f"{name}-truth.npz"
            with np.load(old_truth) as truth:
                shape = truth["ids"].shape
                assert shape == (200, 5) and truth["distances"].shape == shape
            data_path = fixture / f"{name}.u8bin"
            sources[str(data_path)] = digest(data_path)
            assert vectors(data_path).shape == (1000000 // count, 128)
            assigned = np.arange(tenant, 10000, count)
            id_path = HERE / "validation/truth-ids.raw"
            distance_path = HERE / "validation/truth-distances.raw"
            subprocess.run([HERE / "validation/truth_exact", data_path, query, str(tenant), str(count),
                            id_path, distance_path], check=True)
            ids[assigned] = np.fromfile(id_path, dtype=np.int32).reshape(-1, 5)
            distances[assigned] = np.fromfile(distance_path, dtype=np.int32).reshape(-1, 5)
            id_path.unlink()
            distance_path.unlink()
            with np.load(old_truth) as truth:
                first = assigned[assigned < 200]
                assert np.array_equal(distances[first], truth["distances"][first]), name
            truth_evidence.append({"layout": count, "tenant": name, "old_shape": list(shape),
                                   "computed_queries": len(assigned), "first200_distance_parity": True})
            print(f"truth layout={count} {name} complete", flush=True)
        np.savez_compressed(HERE / f"inputs/truth-{count}.npz", ids=ids, distances=distances, tenants=names)
    assert all(digest(Path(path)) == checksum for path, checksum in sources.items())
    save(HERE / "configs/source-files.json", sources)
    save(HERE / "configs/frozen-files.json", frozen)
    save(HERE / "inputs/truth-generation.json", {
        "fixtures": truth_evidence,
        "method": "Exhaustive squared-L2 AVX2 integer arithmetic over UInt8/128, OpenMP8. Maximum "
                  "distance8323200 fits int32. Local tenant VID, sorted nearest5; distance ties accepted by analyzer. "
                  "Only query IDs assigned to each tenant are needed; original truth has only200 rows.",
        "queries": 10000, "shape_each": [10000, 5]})
    config.update(version=2, campaign_id="full10k-20261112", query=str(query), query_sha256=digest(query),
                  fixture_root=config["work_root"],
                  work_root="/datadisk/sptag-backends-bdc176fc/full10k-20261112",
                  protocol={"queries": 10000, "threads": 16, "top_k": 5,
                            "passes": ["warmup10000", "measured10000", "warmup10000", "measured10000"],
                            "statistics": "SearchIndex default null SearchStats on both entrypoints"})
    save(HERE / "configs/campaign.json", config)


if __name__ == "__main__":
    main()
