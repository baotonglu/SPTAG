import gzip
import hashlib
import json
from pathlib import Path
import shutil
import struct
import subprocess

ROOT = Path(__file__).parent
FILES = ROOT.parent
REPO = Path("/home/baotonglu/SPTAG")
OUT = REPO / "evaluation/2026-11-11-private-storage"
PRIOR = FILES / "private-backends-20261111"
SERVING = FILES / "serving-multitenant-20261110"
NVME = Path("/datadisk/sptag-bdc176fc-private-backends-20261111")

def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()

def compress(source, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as source_stream, destination.open("wb") as target:
        with gzip.GzipFile(filename="", mode="wb", fileobj=target, mtime=0) as compressed:
            shutil.copyfileobj(source_stream, compressed)

one = FILES / "sift1m-matched-20261110/input/sift-first-1m.u8bin"
partition = SERVING / "fixtures/1m-1-equal/tenant-000.u8bin"
four = SERVING / "input/sift-first-4m.u8bin"
with one.open("rb") as a, partition.open("rb") as b, four.open("rb") as c:
    header = a.read(8)
    assert struct.unpack("<ii", header) == (1000000, 128)
    assert b.read(8) == header and struct.unpack("<ii", c.read(8)) == (4000000, 128)
    total = 0
    while chunk := a.read(1024 * 1024):
        assert b.read(len(chunk)) == c.read(len(chunk)) == chunk
        total += len(chunk)
    assert total == 128000000 and not b.read(1)
dataset = {
    "definition": "First 1000000 SIFT1B rows, UInt8, 128 dimensions",
    "partition_file": str(partition),
    "partition_matches_retained_first1m_file_byte_for_byte": True,
    "payload_matches_first1m_rows_of_retained_first4m_file_byte_for_byte": True,
    "partition_sha256": sha(partition),
    "retained_first1m_sha256": sha(one),
    "payload_bytes": total,
}
(ROOT / "dataset-validation.json").write_text(json.dumps(dataset, indent=2) + "\n")
assert not (OUT / "results.json").exists()
for directory in ("jobs", "inputs", "recorded-recipe", "configs"):
    (OUT / directory).mkdir(exist_ok=True)
for source in ROOT.iterdir():
    if source.is_file() and source.suffix in (".csv", ".log", ".txt"):
        compress(source, OUT / "jobs" / (source.name + ".gz"))
for source_name, source in {
    "query-trace.i32": SERVING / "input/query-trace.i32",
    "reference-c16.csv": PRIOR / "check-direct.csv",
    "reference-200.csv": PRIOR / "smoke-direct.csv",
    "reference-postings.csv": PRIOR / "postings-v4.csv",
}.items():
    compress(source, OUT / "inputs" / (source_name + ".gz"))
for name in ("run.py", "analyze.py", "publish.py"):
    shutil.copy2(ROOT / name, OUT / "recorded-recipe" / name)
for name in ("records.json", "identities.json", "dataset-validation.json", "system-mount.txt", "nvme-mount.txt"):
    shutil.copy2(ROOT / name, OUT / name)
for condition, path in (("fileio-system", ROOT / "fileio-root"),
                        ("fileio-nvme", NVME / "fileio"), ("rocksdb-nvme", NVME / "rocksdb")):
    shutil.copy2(path / "indexloader.ini", OUT / "configs" / (condition + ".ini"))
shutil.copy2(SERVING / "profile.ini", OUT / "configs/profile.ini")
shutil.copy2(REPO / "evaluation/2026-11-11-private-backends/method.json", OUT / "prior-method.json")
analysis = subprocess.check_output(["python3", str(ROOT / "analyze.py"), str(OUT)])
(OUT / "results.json").write_bytes(analysis)
paths = sorted(path for path in OUT.rglob("*") if path.is_file() and path.name != "artifacts.sha256")
(OUT / "artifacts.sha256").write_text("".join(
    f"{sha(path)}  {path.relative_to(OUT)}\n" for path in paths))

old = REPO / "evaluation/2026-11-11-private-backends"
entries = [line.split("  ", 1) for line in (old / "artifacts.sha256").read_text().splitlines()]
assert all(name == "method.json" or sha(old / name) == digest for digest, name in entries)
(old / "artifacts.sha256").write_text("".join(
    f"{sha(old / name)}  {name}\n" for _, name in entries))
print(f"Published {len(paths)} checksummed files, plus manifest; prior raw evidence unchanged")
print(json.dumps(json.loads(analysis)["validation"], indent=2))
