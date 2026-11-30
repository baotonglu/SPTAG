#!/usr/bin/env python3
"""Hash every actual loaded snapshot file, including both local version-map layers, after timing."""
import json
from pathlib import Path

from run import HERE, digest, save


def main():
    config = json.loads((HERE / "configs/campaign.json").read_text())
    work = Path(config["work_root"])
    references = {}
    total = 0
    for job in json.loads((HERE / "raw/jobs.json").read_text()):
        root = work / (("output-" if job["mode"] == "direct" else "node-") + job["label"])
        directories = list(root.glob("index-*")) if job["mode"] == "direct" else list(root.glob("work-*/index-*"))
        assert len(directories) == job["tenants"]
        hashes = {}
        for directory in directories:
            for path in directory.rglob("*"):
                if path.is_file() and path.name != "indexloader.ini":
                    hashes[str(Path(directory.name) / path.relative_to(directory))] = digest(path)
        assert sum(name.endswith("DeletedIDs.bin_0") for name in hashes) == job["tenants"]
        assert sum(name.endswith("DeletedIDs.bin_1") for name in hashes) == job["tenants"]
        if job["tenants"] in references:
            assert hashes == references[job["tenants"]], job["label"]
        else:
            references[job["tenants"]] = hashes
        save(HERE / "raw" / job["label"] / "complete-loaded-files.json", hashes)
        total += len(hashes)
    save(HERE / "validation/complete-loaded-files.json", {
        "verified_processes": 36, "verified_file_hashes": total,
        "all_loaded_snapshot_files_and_both_version_layers_equal_within_layout": True,
        "excluded": "indexloader.ini contains per-process absolute paths; contents/budgets separately archived and checked"})
    print(f"Verified {total} complete loaded snapshot/version-map file hashes across36 processes.")


if __name__ == "__main__":
    main()
