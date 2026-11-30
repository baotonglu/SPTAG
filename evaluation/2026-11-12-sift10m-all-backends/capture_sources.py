#!/usr/bin/env python3
"""Freeze dirty shared source without resetting/staging the working tree."""
import json
import os
from pathlib import Path
import shutil
import subprocess

from prepare import HERE, REPO, SOURCE, save, sha


def main():
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    scope = ["AnnService", "Test", "CMakeLists.txt"]
    tracked = subprocess.check_output(["git", "diff", "--name-only", "HEAD", "--", *scope], text=True).splitlines()
    untracked = subprocess.check_output(
        ["git", "ls-files", "--others", "--exclude-standard", "--", *scope], text=True).splitlines()
    files = sorted(set(tracked + untracked))
    hashes = {}
    for name in files:
        path = REPO / name
        if path.is_file():
            hashes[name] = sha(path)
    metadata = HERE / "configs/shared-dirty-source.json"
    if metadata.exists():
        assert json.loads(metadata.read_text())["sha256"] == hashes, "Shared measured source changed"
        return
    for name in hashes:
        target = HERE / "sources/current" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPO / name, target)
    (HERE / "sources/current-tracked.patch").write_bytes(subprocess.check_output(
        ["git", "diff", "--binary", "HEAD", "--", *scope]))
    build = SOURCE.parent / "backend-integration-build"
    compilation = json.loads(subprocess.check_output(["ninja", "-C", str(build), "-t", "compdb"], text=True))
    save(HERE / "configs/shared-compile-command.json", [
        row for row in compilation if row["file"].endswith(("/Test/posting_backend_perf.cpp", "/Test/tenant_perf.cpp"))])
    commands = subprocess.check_output(
        ["ninja", "-C", str(build), "-t", "commands", "postingbackendperf"], text=True).splitlines()
    save(HERE / "configs/shared-link-command.json", commands[-1])
    cache = (build / "CMakeCache.txt").read_text().splitlines()
    save(HERE / "configs/shared-build-selected.json", [
        line for line in cache if not line.startswith(("#", "//")) and line.split(":", 1)[0] in
        ("CMAKE_BUILD_TYPE", "CMAKE_CXX_COMPILER", "CMAKE_CXX_FLAGS", "TIKV", "ROCKSDB", "FOLLY", "TBB", "NUMA")])
    save(metadata, dict(base_commit=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
         sha256=hashes, modified_tracked=tracked, untracked=untracked,
         restore="Checkout recorded base commit;apply sources/current-tracked.patch;copy recorded untracked files from sources/current. No working-tree reset/staging performed."))


if __name__ == "__main__":
    main()
