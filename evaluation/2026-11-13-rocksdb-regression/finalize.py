#!/usr/bin/env python3
"""Verify completion and retire only explicitly enumerated owned scratch copies."""
import gzip
import json
import shutil
import time

import run

result = json.loads((run.HERE / "results.json").read_text())
assert result["verified_processes"] == 42
assert result["verified_queries"] == 1680000 and result["verified_answers"] == 8400000
assert len(result["cases"]) == 12
assert all(len(row["rounds"]) == 6 for row in result["cases"].values())
before = json.loads((run.HERE / "frozen-before.json").read_text())
after = run.frozen()
assert before == after
run.save(run.HERE / "frozen-after.json", after)
run.save(run.HERE / "frozen-unchanged.json", dict(
    all_sha256_match=True, files=len(after), verified_after_all_42_processes=True,
    query_sha256=run.sha(run.INPUT / "queries-10000.u8bin")))
method = json.loads((run.HERE / "method.json").read_text())
assert method["shared_binary_sha256"] == run.sha(run.REPO / "Release/postingbackendperf")
assert method["native_binary_sha256"] == run.sha(run.OLD / "nativebench")
build = json.loads((run.HERE / "cached-key-build.json").read_text())
assert build["baseline_source_sha256"] == run.sha(
    run.REPO / "AnnService/src/Core/SPANN/SharedRocksDB.cpp")
assert build["source_sha256"] == run.sha(run.HERE / "cached_keys.cpp")
for kind in ("inline", "blob"):
    digests = [line.split(",")[2:] for line in (run.HERE / f"compaction-{kind}.csv").read_text().splitlines()
               if line.startswith("digest,")]
    assert len(digests) == 2 and digests[0] == digests[1]
captured = json.loads((run.HERE / "loaded-files-parity.json").read_text())
assert len(captured) == 42
assert sum("coverage" not in hashes for hashes in captured.values()) == 39
binary = run.REPO / "Release/postingbackendperf"
with binary.open("rb") as source, gzip.open(run.HERE / "shared-production-binary.gz", "wb") as target:
    shutil.copyfileobj(source, target)
records = sorted((run.HERE / "raw").glob("*/verified.json"))
names = ["native", "shared", "shared-inline", "shared-blob", "output-profile-direct"]
names += ["output-" + path.parent.name for path in records]
retired = []
for name in names:
    path = run.WORK / name
    assert path.parent == run.WORK and path.resolve() == path and not path.is_symlink()
    if path.exists():
        shutil.rmtree(path)
    assert not path.exists()
    retired.append(str(path))
run.save(run.HERE / "temporary-data-retirement.json", dict(
    complete=True, time=time.time(), retired=retired,
    note="Only explicit owned scratch children removed; original input trees retained. "
         "Offline verification uses captured loaded-file hashes after retirement."))
run.save(run.HERE / "final-validation.json", dict(
    complete=True, verified_processes=42, unprofiled_processes=36,
    unprofiled_measured_rounds=72, successful_profiling_processes=6,
    verified_queries=1680000, verified_answers=8400000,
    loaded_file_hash_coverage_processes=39, managed_loaded_file_hash_gap_processes=3,
    original_input_trees_unchanged=True, production_binaries_unchanged=True,
    shared_production_source_unchanged=True, temporary_data_retired=True))
print("Verified completion; original inputs/binaries unchanged; owned scratch copies retired.")
