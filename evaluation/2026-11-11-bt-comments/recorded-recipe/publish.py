import gzip
import hashlib
import json
import shutil
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = Path("/home/baotonglu/SPTAG")
DEST = REPO / "evaluation/2026-11-11-bt-comments"
PRIOR = HERE.parent / "serving-multitenant-20261110"
assert not DEST.exists(), "Refusing to overwrite profiling evidence"
DEST.mkdir()
for name in ("results.json", "pressure-results.json", "selected-runs.json", "complete.json",
             "workspace-capacity.csv", "perf-access.log", "profile.log", "profile-resumed.log", "analysis.log"):
    shutil.copy2(HERE / name, DEST / name)
shutil.copytree(HERE / "source", DEST / "recorded-recipe/source")
for name in ("profile.py", "analyze.py", "pressure.py", "publish.py"):
    shutil.copy2(HERE / name, DEST / "recorded-recipe" / name)
shutil.copy2(REPO / "AnnService/inc/Core/Common/WorkSpace.h",
             DEST / "recorded-recipe/source/WorkSpace-original.h")
shutil.copy2(PRIOR / "input/query-trace.i32", DEST / "query-trace.i32")
for kind in ("jobs", "servers"):
    for path in sorted((HERE / kind).rglob("*")):
        if not path.is_file():
            continue
        target = DEST / path.relative_to(HERE)
        target.parent.mkdir(parents=True, exist_ok=True)
        if path.suffix == ".csv":
            Path(str(target) + ".gz").write_bytes(gzip.compress(path.read_bytes(), compresslevel=9, mtime=0))
        else:
            shutil.copy2(path, target)
for case in ("1m-32-equal", "4m-32-zipf"):
    for mix in ("uniform", "hot"):
        for repeat in (1, 2, 3):
            name = f"pressure-{case}-{mix}-r{repeat}-tenant"
            target = DEST / "pressure-samples" / name
            target.mkdir(parents=True)
            for filename in ("requests.csv", "results.csv"):
                path = PRIOR / "jobs" / name / filename
                (target / (filename + ".gz")).write_bytes(gzip.compress(path.read_bytes(), compresslevel=9, mtime=0))
core = REPO / "Release/libSPTAGLibStatic.a"
core_hash = hashlib.sha256(core.read_bytes()).hexdigest()
old_hash = json.loads((PRIOR / "binary-checksums.json").read_text())[str(core)]
assert core_hash == old_hash
provenance = dict(source_commit=subprocess.check_output(["git", "-C", str(REPO), "rev-parse", "HEAD"], text=True).strip(),
                  core_archive_sha256=core_hash, same_core_archive_as_section22=True,
                  ldd=subprocess.check_output(["ldd", str(HERE / "bin/driver"), str(HERE / "bin/server")], text=True),
                  production_source_changes=False,
                  excluded_window="cpp-c16-w16-r2: legacy remote_endpoint bad-file-descriptor during shutdown; retry1 selected",
                  workspace_build_command=["g++", "-std=c++20", "-O3", "-DTBB", "-DROCKSDB", "-I", "AnnService",
                      str(HERE / "source/workspace_capacity.cpp"), "-o", str(HERE / "bin/workspace-capacity"), "-pthread", "-ltbb"])
(DEST / "provenance.json").write_text(json.dumps(provenance, indent=2) + "\n")
files = sorted(p for p in DEST.rglob("*") if p.is_file())
(DEST / "artifacts.sha256").write_text("".join(
    hashlib.sha256(p.read_bytes()).hexdigest() + "  " + str(p.relative_to(DEST)) + "\n" for p in files))
print("Published", len(files), "files;", sum(p.stat().st_size for p in files), "bytes;", DEST)
