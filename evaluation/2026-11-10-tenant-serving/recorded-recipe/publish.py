#!/usr/bin/env python3
"""Publish verified small artifacts; retain datasets, nodes and request traces locally."""

import hashlib
import json
from pathlib import Path
import shutil

ROOT = Path(__file__).resolve().parent
REPO = Path("/home/baotonglu/SPTAG")
DEST = REPO / "evaluation/2026-11-10-tenant-serving"


def main():
    report = json.loads((ROOT / "results.json").read_text())
    assert report["validation"]["measured_windows"] == 90
    if DEST.exists():
        raise RuntimeError("Refusing to overwrite published serving artifacts")
    DEST.mkdir()
    for name in ("results.json", "method.json", "binary-checksums.json", "partitions.json", "profile.ini"):
        shutil.copy2(ROOT / name, DEST / name)
    recipe = DEST / "recorded-recipe"
    recipe.mkdir()
    for name in ("prepare.py", "build.py", "study.py", "analyze.py", "publish.py", "python_client.py",
                 "tenant_perf-serving.cpp", "server-compile.json", "servingperf-compile.json",
                 "_SPTAGClient.so-compile.json"):
        shutil.copy2(ROOT / name, recipe / name)
    for run in report["runs"]:
        directory = DEST / "runs" / run["name"]
        directory.mkdir(parents=True)
        for name in ("results.csv", "record.json", "resources.txt"):
            shutil.copy2(ROOT / "jobs" / run["name"] / name, directory / name)
        if run["kind"] == "client" and run["mode"] != "inproc":
            source = ROOT / "servers" / run["name"]
            for name in ("server.ini", "record.json"):
                shutil.copy2(source / name, directory / ("server-" + name))
    for case, record in report["validation"]["effective_configs"].items():
        directory = DEST / "effective-configs"
        directory.mkdir(exist_ok=True)
        shutil.copy2(record["saved_configs"][0], directory / (case + "-representative.ini"))
    accuracy = DEST / "accuracy"
    accuracy.mkdir()
    for path in sorted((ROOT / "jobs").glob("*/verified.json")):
        shutil.copy2(path, accuracy / (path.parent.name + ".json"))
    request_checksums = {}
    for run in report["runs"]:
        source = ROOT / "jobs" / run["name"] / "requests.csv"
        with source.open("rb") as stream:
            request_checksums[str(source)] = hashlib.file_digest(stream, "sha256").hexdigest()
    (DEST / "local-request-trace-checksums.json").write_text(json.dumps(request_checksums, indent=2) + "\n")
    manifest = []
    for path in sorted(DEST.rglob("*")):
        if path.is_file():
            with path.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            manifest.append(f"{digest}  {path.relative_to(DEST)}\n")
    (DEST / "artifacts.sha256").write_text("".join(manifest))
    print("Published verified small serving artifacts:", DEST, flush=True)


if __name__ == "__main__":
    main()
