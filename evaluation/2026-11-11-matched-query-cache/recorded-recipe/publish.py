import gzip
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

ROOT = Path(__file__).parent
FILES = ROOT.parent
REPO = Path("/home/baotonglu/SPTAG")
OUT = REPO / "evaluation/2026-11-11-matched-query-cache"
NVME = Path("/datadisk/sptag-bdc176fc-matched-query-20261111")

def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()

def compress(source, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as stream, destination.open("wb") as target:
        with gzip.GzipFile(filename="", mode="wb", fileobj=target, mtime=0) as zipped:
            shutil.copyfileobj(stream, zipped)

assert not (OUT / "results.json").exists()
identities = json.loads((ROOT / "identities.json").read_text())
layouts = {}
for condition in ("rocksdb-cached", "rocksdb-nocache"):
    directory = NVME / condition
    layouts[condition] = {
        str(path.relative_to(directory)): sha(path)
        for path in directory.rglob("*") if path.suffix in (".sst", ".blob")
    }
    assert layouts[condition] == identities["rocksdb_sst_blob_hashes"][condition]
for condition in ("fileio", "rocksdb-cached", "rocksdb-nocache"):
    assert all(sha(NVME / condition / name) == digest
               for name, digest in identities["graph_and_mapping_hashes"].items())
(ROOT / "post-run-layout.json").write_text(json.dumps({
    "sst_blob_hashes": layouts, "unchanged_after_all_measured_and_audit_runs": True,
    "all_three_graph_and_mapping_files_unchanged": True,
}, indent=2) + "\n")
assert sha(FILES / "sift1m-matched-20261110/baseline-source/Release/libSPTAGLibStatic.a") == \
    identities["original_archive_sha256"] == "0d1a1616943055a48ed4faaf8ad1be3596b548d29f1d4fd13f1852639488bba1"
for path in ROOT.iterdir():
    if path.is_file() and path.suffix in (".log", ".txt"):
        compress(path, OUT / "jobs" / (path.name + ".gz"))
    elif path.is_dir() and (path.name.startswith(("r0-", "r1-", "r2-", "audit-", "pilot-header"))):
        for source in path.iterdir():
            if source.is_file():
                compress(source, OUT / "jobs" / path.name / (source.name + ".gz"))
for name, path in {
    "reference-200.csv": FILES / "private-backends-20261111/smoke-direct.csv",
    "truth-10.npz": FILES / "sift1m-matched-20261110/input/truth-10.npz",
    "queries-200.u8bin": FILES / "serving-multitenant-20261110/input/queries-200.u8bin",
    "postings.csv": ROOT / "postings.csv",
}.items():
    compress(path, OUT / "inputs" / (name + ".gz"))
recipe = OUT / "recorded-recipe"
recipe.mkdir(exist_ok=True)
for name in ("bench.cpp", "build.py", "run.py", "analyze.py", "publish.py",
             "SPANNIndex.cpp", "historical-SPFreshTest.cpp", "historical-timing.h"):
    shutil.copy2(ROOT / name, recipe / name)
shutil.copytree(ROOT / "overlay", recipe / "overlay")
shutil.copytree(ROOT / "configs", OUT / "configs")
for name in ("identities.json", "records.json", "post-run-layout.json", "pilot-identities.json",
             "compile-object-command.json", "compile-harness-command.json", "mount.txt"):
    shutil.copy2(ROOT / name, OUT / name)
with (OUT / "runtime.txt").open("w") as stream:
    subprocess.run(["ldd", str(ROOT / "bench")], stdout=stream, check=True)
for source_name, modified, destination in (
    ("AnnService/inc/Core/SPANN/ExtraRocksDBController.h",
     ROOT / "overlay/inc/Core/SPANN/ExtraRocksDBController.h", "cache-control.patch"),
    ("AnnService/src/Core/SPANN/SPANNIndex.cpp", ROOT / "SPANNIndex.cpp", "include-order.patch"),
):
    original = FILES / "sift1m-matched-20261110/baseline-source" / source_name
    diff = subprocess.run(["diff", "-u", str(original), str(modified)], capture_output=True)
    assert diff.returncode == 1
    (recipe / destination).write_bytes(diff.stdout)
analysis = subprocess.check_output(["python3", str(ROOT / "analyze.py"), str(OUT)])
(OUT / "results.json").write_bytes(analysis)
paths = sorted(path for path in OUT.rglob("*") if path.is_file() and path.name != "artifacts.sha256")
(OUT / "artifacts.sha256").write_text("".join(
    f"{sha(path)}  {path.relative_to(OUT)}\n" for path in paths))
result = json.loads(analysis)
print(f"Published {len(paths)} checksummed files plus manifest; native source/archive unchanged")
print("Recall@5", result["validation"]["recall_at_5_id_or_distance"])
for name, condition in result["conditions"].items():
    print(name, json.dumps(condition["median"]))
