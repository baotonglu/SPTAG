#!/usr/bin/env python3
"""Compare SIMD truth with independent NumPy integer exhaustive truth, including ties/extremes."""
import struct
import subprocess
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent


def main():
    directory = HERE / "validation/truth-test"
    directory.mkdir()
    rng = np.random.default_rng(42)
    base = rng.integers(0, 256, (257, 128), dtype=np.uint8)
    base[:2] = 0
    base[2] = 255
    queries = rng.integers(0, 256, (19, 128), dtype=np.uint8)
    queries[0] = 0
    queries[1] = 255
    for name, array in (("base", base), ("queries", queries)):
        (directory / name).write_bytes(struct.pack("<ii", *array.shape) + array.tobytes())
    expected = ((queries.astype(np.int32)[:, None, :] - base.astype(np.int32)[None, :, :]) ** 2).sum(axis=2)
    for tenant in range(3):
        subprocess.run([HERE / "validation/truth_exact", directory / "base", directory / "queries",
                        str(tenant), "3", directory / "ids", directory / "distances"], check=True)
        ids = np.fromfile(directory / "ids", dtype=np.int32).reshape(-1, 5)
        distances = np.fromfile(directory / "distances", dtype=np.int32).reshape(-1, 5)
        wanted = np.argsort(expected[tenant::3], axis=1, kind="stable")[:, :5]
        assert np.array_equal(ids, wanted)
        assert np.array_equal(distances, np.take_along_axis(expected[tenant::3], wanted, axis=1))
    for path in directory.iterdir():
        path.unlink()
    directory.rmdir()
    print("PASS integer-SIMD exhaustive truth vs independent NumPy; random/extreme/tied vectors,3 tenant assignments")


if __name__ == "__main__":
    main()
