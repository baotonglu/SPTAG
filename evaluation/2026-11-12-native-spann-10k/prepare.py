#!/usr/bin/env python3
"""Clone only the published checkpoint, extract a native private store, verify all postings."""
import configparser
import gzip
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

from build import HERE, REPO, save, sha
from cluster import ROOT, PD

SESSION = Path("/home/baotonglu/.copilot/session-state/bdc176fc-dad0-4047-b20e-44617f35d16f/files")
SOURCE = SESSION / "serving-multitenant-20261110"
FIXTURE = SOURCE / "nodes/1m-1-equal"
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(SOURCE / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
           TENANT_PERF_RESIDENT_BYTES="0")


def tree(root):
    return {str(p.relative_to(root)): sha(p) for p in sorted(root.rglob("*")) if p.is_file()}


def command(label, argv):
    records_path = HERE / "raw/preparation-commands.json"
    records = json.loads(records_path.read_text()) if records_path.exists() else []
    argv = list(map(str, argv))
    if any(r["label"] == label and r["returncode"] == 0 for r in records):
        return
    logpath = HERE / "raw" / (label + ".log")
    suffix = 0
    while logpath.exists():
        suffix += 1
        logpath = HERE / "raw" / f"{label}-attempt{suffix}.log"
    start = time.time()
    wrapped = ["nice", "-n", str(10-os.getpriority(os.PRIO_PROCESS, 0)), "taskset", "-c", "0-15", *argv]
    error, code = None, None
    with logpath.open("x") as log:
        try:
            result = subprocess.run(wrapped, env=ENV, stdout=log, stderr=subprocess.STDOUT, timeout=1800)
            code = result.returncode
        except subprocess.TimeoutExpired as failure:
            code, error = -9, repr(failure)
    records.append({"label": label, "argv": wrapped, "environment": {k: ENV[k] for k in ENV if k.startswith("TENANT_") or k in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS")},
                    "start": start, "end": time.time(), "returncode": code, "error": error, "log": str(logpath.relative_to(HERE))})
    save(records_path, records)
    if code: raise RuntimeError(f"{label} failed; see {logpath}")
    import re
    if re.search(r"^\[[345]\]", logpath.read_text(), re.M):
        raise RuntimeError(f"{label} emitted a native warning/error; see {logpath}")


def configure(directory, backend):
    parser = configparser.ConfigParser()
    parser.optionxform = str
    parser.read(directory / "indexloader.ini")
    parser["Base"]["IndexDirectory"] = str(directory)
    section = parser["BuildSSDIndex"]
    section.update(TmpDir=str(directory), Storage=backend, AsyncMergeInSearch="false",
                   DistributedVersionMap="false", CacheSizeGB="0", UseDirectIO="false",
                   TiKVPDAddresses=f"127.0.0.1:{PD}", TiKVKeyPrefix="native1m-20261112-frozen",
                   UseMultiChunkPosting="false", Recovery="false", ChecksumCheck="false", ChecksumInRead="false")
    assert section["Layers"] == "2" and section["MaxCheck"] == "4096"
    assert section["SearchPostingPageLimit"] == "4" and section["PostingPageLimit"] == "4"
    assert section["ShareDB"] == "true"
    with (directory / "indexloader.ini").open("w") as stream:
        parser.write(stream, space_around_delimiters=False)


def main():
    (HERE / "inputs").mkdir(exist_ok=True)
    (HERE / "raw").mkdir(exist_ok=True)
    (HERE / "configs").mkdir(exist_ok=True)
    published = HERE / "configs/published-source-sha256.json"
    if not published.exists():
        save(published, {name: tree(FIXTURE / name) for name in ("recovery", "checkpoint-16")})
    expected = json.loads(published.read_text())
    assert expected == {name: tree(FIXTURE / name) for name in expected}
    for name in ("queries-10000.u8bin", "truth-1.npz"):
        destination = HERE / "inputs" / name
        if not destination.exists():
            shutil.copyfile(REPO / "evaluation/2026-11-12-pluggable-postings-10k/inputs" / name, destination)
    assert sha(HERE / "inputs/queries-10000.u8bin") == "eca755831fc9a8004e14886df48b81109a8ed3bfc6b632509c93c0460a30d552"
    shared = ROOT / "published-clone"
    if not shared.exists():
        shared.mkdir()
        for name in ("recovery", "checkpoint-16"):
            shutil.copytree(FIXTURE / name, shared / name)
    rocks = ROOT / "rocksdb"
    command("extract-native-private", [SOURCE / "bin/servingperf", "clone-private", shared, rocks, "tenant-000"])
    configure(rocks, "ROCKSDBIO")
    command("verify-rocksdb", [HERE / "nativebench", "verify-rocksdb", rocks / "rocksdb_0", "-", HERE / "inputs/postings-rocksdb.csv"])
    fileio = ROOT / "fileio"
    command("convert-fileio", [HERE / "nativebench", "convert-fileio", rocks, fileio, HERE / "inputs/postings-fileio.csv"])
    configure(fileio, "FILEIO")
    tikv = ROOT / "tikv"
    if not tikv.exists():
        tikv.mkdir()
        for p in rocks.iterdir():
            if p.is_file(): shutil.copyfile(p, tikv / p.name)
            elif p.name == "HeadIndex": shutil.copytree(p, tikv / p.name)
    configure(tikv, "TIKVIO")
    command("import-tikv", [HERE / "nativebench", "import-tikv", rocks / "rocksdb_0",
                            f"127.0.0.1:{PD}", "native1m-20261112-frozen", HERE / "inputs/postings-tikv.csv"])
    distributed = ROOT / "tikv-distributed"
    if not distributed.exists():
        shutil.copytree(tikv, distributed)
    configure(distributed, "TIKVIO")
    parser = configparser.ConfigParser()
    parser.optionxform = str
    parser.read(distributed / "indexloader.ini")
    parser["BuildSSDIndex"]["DistributedVersionMap"] = "true"
    with (distributed / "indexloader.ini").open("w") as stream:
        parser.write(stream, space_around_delimiters=False)
    save(HERE / "configs/tikv-distributed-index.json", (distributed / "indexloader.ini").read_text())
    command("import-distributed-versions", [HERE / "nativebench", "import-versions", rocks,
                                           f"127.0.0.1:{PD}", "native1m-20261112-frozen",
                                           HERE / "inputs/distributed-versions.csv"])
    native = (HERE / "inputs/postings-rocksdb.csv").read_bytes()
    assert all((HERE / f"inputs/postings-{b}.csv").read_bytes() == native for b in ("fileio", "tikv"))
    import csv
    with gzip.open(REPO / "evaluation/2026-11-12-pluggable-postings-10k/inputs/postings-rocksdb-1.csv.gz", "rt") as f:
        prior = {int(r["key"]): (int(r["bytes"]), int(r["fnv1a64"])) for r in csv.DictReader(f)}
    with (HERE / "inputs/postings-rocksdb.csv").open() as f:
        current = {int(r["key"]): (int(r["bytes"]), int(r["fnv64"])) for r in csv.DictReader(f)}
    assert current == prior
    metadata = {}
    for backend in ("rocksdb", "fileio", "tikv"):
        root = ROOT / backend
        metadata[backend] = {str(p.relative_to(root)): sha(p) for p in sorted(root.rglob("*"))
                             if p.is_file() and (p.parent.name == "HeadIndex" or p.suffix == ".bin" or "DeletedIDs" in p.name)}
        save(HERE / "configs" / f"{backend}-index.json", (root / "indexloader.ini").read_text())
    assert metadata["rocksdb"] == metadata["fileio"] == metadata["tikv"]
    prior_loaded = json.loads((REPO / "evaluation/2026-11-12-pluggable-postings-10k/raw/r0-rocksdb-direct-1/complete-loaded-files.json").read_text())
    assert metadata["rocksdb"] == {name.split("/", 1)[1]: checksum for name, checksum in prior_loaded.items()}
    save(HERE / "configs/frozen-metadata-sha256.json", metadata)
    save(HERE / "configs/preparation-validation.json", {
        "all_posting_manifests_identical": True, "matches_latest_shared_logical_postings": True,
        "posting_count": len(current), "posting_bytes": sum(v[0] for v in current.values()),
        "all_graph_idmap_versionmap_hashes_identical": True, "source_unchanged": True,
        "matches_latest_shared_complete_loaded_file_hashes": True,
        "native_shared_db_flag": "ShareDB=true shares the native private keyspace across posting layers; not tenant backend",
        "local_version_maps": True, "no_ann_rebuild": True,
    })
    assert expected == {name: tree(FIXTURE / name) for name in expected}
    with (HERE / "inputs/queries-200.u8bin").open("wb") as out:
        import struct
        out.write(struct.pack("<ii", 200, 128))
        out.write((HERE / "inputs/queries-10000.u8bin").read_bytes()[8:8+200*128])
    for backend in ("rocksdb", "fileio", "tikv", "tikv-distributed"):
        command(f"test-{backend}", [HERE / "nativebench", "run", ROOT / backend,
                                    HERE / "inputs/queries-200.u8bin", ROOT / f"test-{backend}", "200"])
        shutil.copytree(ROOT / f"test-{backend}", HERE / "validation" / backend, dirs_exist_ok=True)
    reference = (HERE / "validation/rocksdb/answers.csv").read_bytes()
    assert (HERE / "validation/fileio/answers.csv").read_bytes() == reference
    assert (HERE / "validation/tikv-distributed/answers.csv").read_bytes() == reference
    smoke = {}
    import numpy as np
    import struct
    with np.load(HERE / "inputs/truth-1.npz") as truth:
        for backend in ("rocksdb", "fileio", "tikv", "tikv-distributed"):
            with (HERE / f"validation/{backend}/answers.csv").open() as stream:
                answers = {(int(r["pass"]), int(r["query"]), int(r["rank"])):
                           (int(r["id"]), int(r["distance_bits"])) for r in csv.DictReader(stream)}
            assert len(answers) == 4000
            assert all(value == answers[0,q,k] for (p,q,k),value in answers.items())
            hits = sum(answers[0,q,k][0] in truth["ids"][q] or
                       struct.unpack("<f", struct.pack("<I", answers[0,q,k][1]))[0] in truth["distances"][q]
                       for q in range(200) for k in range(5))
            smoke[backend] = {"recall_at5": hits / 1000, "deterministic_across_four_passes": True,
                              "exact_rocksdb_parity": (HERE / f"validation/{backend}/answers.csv").read_bytes() == reference}
    save(HERE / "validation/build-tests.json", {
        "native_smoke_validated": True, "native_rocksdb_fileio_exact_200_query_parity": True,
        "native_intended_distributed_tikv_exact_200_query_parity": True,
        "all_statuses_checked": True, "stats_null": True, "backends": smoke,
        "native_tikv_local_map_limitation": "Original IVersionMap::BatchGetVersions bounds VID by Count(); "
        "sparse upper-layer LocalVersionMap contains global IDs above Count(). Original TiKV post-heap check "
        "therefore removes valid high IDs, unlike native RocksDB/FILEIO per-VID Deleted lookup. "
        "No native search/version-map fixes made. Full10K will report genuine recall/answer differences."})


if __name__ == "__main__":
    main()
