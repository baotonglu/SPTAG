#!/usr/bin/env python3
"""Pair original/reused key strings on unchanged inline-merge and blob layouts."""
import run

schedules = [
    ("native", "original", "original-cached", "blob", "blob-cached"),
    ("blob-cached", "original-cached", "native", "blob", "original"),
    ("original", "blob", "blob-cached", "native", "original-cached"),
]
for repetition, cases in enumerate(schedules):
    for case in cases:
        run.run(f"key-r{repetition}-{case}", "native" if case == "native" else "direct",
                shared=run.WORK / ("shared-blob" if case.startswith("blob") else "shared"),
                binary=run.HERE / "cached-key-bench" if case.endswith("-cached") else None)
run.run("profile-blob-cached", "direct", profile=True, shared=run.WORK / "shared-blob",
        binary=run.HERE / "cached-key-bench")
