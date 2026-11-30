import gzip
import hashlib
import json
import shutil
import subprocess
from pathlib import Path

BASE = Path(__file__).resolve().parent
HERE = BASE / "attempt2"
ROOT = Path("/home/baotonglu/SPTAG")
DEST = ROOT / "evaluation/2026-11-11-storage-io"

assert not DEST.exists(), "Refusing to overwrite published artifacts"
DEST.mkdir()
for name in ("results.json", "run.py", "analyze.py", "publish.py"):
    target = DEST / name if name == "results.json" else DEST / "recorded-recipe" / name
    target.parent.mkdir(exist_ok=True)
    shutil.copy2(BASE / name, target)
for name in ("binaries.json", "complete.json", "smoke-passed.json"):
    shutil.copy2(HERE / name, DEST / name)
for name in ("tenant_perf.cpp", "storage_io_perf.cpp", "CMakeLists.txt"):
    shutil.copy2(ROOT / "Test" / name, DEST / "recorded-recipe" / name)
shutil.copy2(BASE / "analysis.log", DEST / "analysis.log")
shutil.copy2(BASE / "run.log", DEST / "initial-failed-smoke.log")
shutil.copy2(BASE / "run-attempt2.log", DEST / "run.log")
(DEST / "raw").mkdir()
for path in sorted((HERE / "raw").glob("*.csv")):
    (DEST / "raw" / (path.name + ".gz")).write_bytes(gzip.compress(path.read_bytes(), compresslevel=9, mtime=0))
shutil.copytree(HERE / "commands", DEST / "commands")
for path in sorted((HERE / "smoke").glob("*.csv")):
    target = DEST / "smoke" / (path.name + ".gz")
    target.parent.mkdir(exist_ok=True)
    target.write_bytes(gzip.compress(path.read_bytes(), compresslevel=9, mtime=0))
build = BASE.parent / "sift1m-matched-20261110/current-build"
commands = subprocess.check_output(["ninja", "-C", str(build), "-t", "commands", "tenantperf", "storageioperf"], text=True)
link = [line for line in commands.splitlines() if
        " -o /home/baotonglu/SPTAG/Release/tenantperf " in line or
        " -o /home/baotonglu/SPTAG/Release/storageioperf " in line]
assert len(link) == 2
(DEST / "recorded-recipe/link-commands.json").write_text(json.dumps(link, indent=2) + "\n")
files = sorted(p for p in DEST.rglob("*") if p.is_file())
(DEST / "artifacts.sha256").write_text("".join(
    hashlib.sha256(path.read_bytes()).hexdigest() + "  " + str(path.relative_to(DEST)) + "\n" for path in files))
print("Published", len(files), "files;", sum(p.stat().st_size for p in files), "bytes;", DEST)
