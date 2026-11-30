#!/usr/bin/env python3
"""Excluded pre/post hashing and final native readback; never use inside timing."""
import json
from pathlib import Path
import sys

from build import HERE, save, sha
from cluster import ROOT, PD
from prepare import command


def frozen():
    result = {}
    for backend in ("rocksdb", "fileio", "tikv", "tikv-distributed"):
        root = ROOT / backend
        result[backend] = {
            str(p.relative_to(root)): {"sha256": sha(p), "size": p.stat().st_size}
            for p in sorted(root.rglob("*")) if p.is_file() and
            (p.suffix in (".sst", ".blob", ".bin") or "DeletedIDs" in p.name or p.name.startswith("ssdmapping"))
        }
    return result


def main():
    if sys.argv[1] == "before":
        save(HERE / "configs/pre-query-frozen-files.json", frozen())
    elif sys.argv[1] == "after":
        before = json.loads((HERE / "configs/pre-query-frozen-files.json").read_text())
        after = frozen()
        save(HERE / "raw/post-query-frozen-files.json", after)
        changes = {b: sorted(k for k in set(before[b]) | set(after[b]) if before[b].get(k) != after[b].get(k))
                   for b in before}
        command("post-verify-rocksdb", [HERE / "nativebench", "verify-rocksdb", ROOT / "rocksdb/rocksdb_0",
                                       "-", HERE / "raw/post-postings-rocksdb.csv"])
        command("post-verify-tikv", [HERE / "nativebench", "verify-tikv", ROOT / "rocksdb/rocksdb_0",
                                    f"127.0.0.1:{PD}", "native1m-20261112-frozen", HERE / "raw/post-postings-tikv.csv"])
        for b in ("rocksdb", "tikv"):
            assert (HERE / f"raw/post-postings-{b}.csv").read_bytes() == (HERE / f"inputs/postings-{b}.csv").read_bytes()
        command("post-verify-versions", [HERE / "nativebench", "verify-versions", ROOT / "rocksdb",
                                        f"127.0.0.1:{PD}", "native1m-20261112-frozen",
                                        HERE / "raw/post-distributed-versions.csv"])
        assert (HERE / "raw/post-distributed-versions.csv").read_bytes() == (HERE / "inputs/distributed-versions.csv").read_bytes()
        save(HERE / "raw/post-query-validation.json", {
            "all_frozen_files_unchanged": not any(changes.values()), "changes": changes,
            "native_rocksdb_tikv_final_posting_readback_exact": True,
            "fileio_postings_mapping_and_blockpool_sha256_unchanged": not changes["fileio"]})
        assert not any(changes.values()), changes
    else:
        raise RuntimeError("before or after")


if __name__ == "__main__":
    main()
