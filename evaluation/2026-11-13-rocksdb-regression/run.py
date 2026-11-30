#!/usr/bin/env python3
"""Isolated paired RocksDB diagnosis; never open the frozen input DBs."""
import csv
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
OLD = REPO / "evaluation/2026-11-12-sift10m-all-backends"
INPUT = Path("/datadisk/sptag-backends-bdc176fc/sift10m-all-20261112")
WORK = Path("/datadisk/sptag-backends-bdc176fc/rocksdb-diagnosis-20261113")
TOOLS = Path("/home/baotonglu/.copilot/session-state/bdc176fc-dad0-4047-b20e-44617f35d16f/files/rocksdb-diagnosis-tools/local")
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1")


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def frozen():
    return {str(p.relative_to(INPUT)): sha(p)
            for name in ("native-rocksdb", "frozen-rocksdb-1")
            for p in sorted((INPUT / name).rglob("*")) if p.is_file()}


def prepare():
    assert not WORK.exists()
    WORK.mkdir()
    save(HERE / "frozen-before.json", frozen())
    for source, target in (("native-rocksdb", "native"), ("frozen-rocksdb-1", "shared")):
        subprocess.run(["cp", "-a", "--reflink=auto", INPUT / source, WORK / target], check=True)
    # Native loader and RocksDB paths must resolve into the owned copy.
    import configparser
    config = configparser.ConfigParser()
    config.optionxform = str
    config.read(WORK / "native/indexloader.ini")
    config["Base"]["IndexDirectory"] = str(WORK / "native")
    config["BuildSSDIndex"]["TmpDir"] = str(WORK / "native")
    with (WORK / "native/indexloader.ini").open("w") as stream:
        config.write(stream, space_around_delimiters=False)
    save(HERE / "method.json", dict(
        input=str(INPUT), work=str(WORK), cpu=list(range(16)), nice=10,
        environment={k: ENV[k] for k in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS")},
        native_binary_sha256=sha(OLD / "nativebench"),
        shared_binary_sha256=sha(REPO / "Release/postingbackendperf"),
        profile="userspace SIGPROF; perf denied at paranoid=4; see profile-method.json for final scope",
        no_global_cache_drop=True, no_server_or_production_changes=True))


def validate(output, label):
    with gzip.open(OLD / "raw/r0-native-rocksdb-1/answers.csv.gz", "rt") as stream:
        reference = [(r["query"], r["rank"], r["id"], r["distance_bits"])
                     for r in csv.DictReader(stream) if r["pass"] == "0"]
    with (output / "answers.csv").open() as stream:
        answers = list(csv.DictReader(stream))
    assert len(answers) == 200000
    for p in range(4):
        actual = [(r["query"], r["rank"], r["id"], r["distance_bits"])
                  for r in answers[p*50000:(p+1)*50000]]
        assert actual == reference, (label, p)
    with (output / "queries.csv").open() as stream:
        queries = list(csv.DictReader(stream))
    assert len(queries) == 40000 and all(int(r["status"]) == 0 for r in queries)
    with (output / "batches.csv").open() as stream:
        batches = list(csv.DictReader(stream))
    assert len(batches) == 4
    return dict(label=label, queries=40000, answers=200000, exact_original_parity=True, batches=batches)


def symbolize(report, binary):
    profiles = list(report.glob("cpu.prof*"))
    profile = max(profiles, key=lambda p: p.stat().st_size)
    assert profile.stat().st_size > 0 and str(binary).encode() in profile.read_bytes()
    save(report / "selected-profile.json", dict(file=profile.name, binary=str(binary)))
    for option, name in (("--text", "profile-flat.txt"), ("--cum", "profile-cumulative.txt")):
        command = [TOOLS / "usr/bin/google-pprof", "--text", option, binary, profile]
        with (report / name).open("w") as stream:
            subprocess.run(list(map(str, command)), stdout=stream, stderr=subprocess.STDOUT, check=True)


def run(label, mode, profile=False, shared=None, binary=None):
    report = HERE / "raw" / label
    report.mkdir(parents=True)
    output = WORK / ("output-" + label)
    if mode == "native":
        binary = binary or OLD / "nativebench"
        args = [binary, "run", WORK / "native", INPUT / "queries-10000.u8bin", output, "10000"]
    else:
        binary = binary or REPO / "Release/postingbackendperf"
        args = [binary, "run10k", mode, shared or WORK / "shared",
                INPUT / "queries-10000.u8bin", output, "rocksdb", "127.0.0.1:35391", "unused"]
    args = ["nice", "-n", "10", "taskset", "-c", "0-15", *map(str, args)]
    env = dict(ENV)
    if profile:
        env.update(LD_PRELOAD=str(TOOLS / "usr/lib/x86_64-linux-gnu/libprofiler.so.0"),
                   CPUPROFILE=str(report / "cpu.prof"), CPUPROFILE_FREQUENCY="100")
    print("START", label, flush=True)
    save(report / "command.json", dict(argv=args, profile=profile))
    with (report / "client.log").open("x") as log, (report / "memory.jsonl").open("x") as memory:
        child = subprocess.Popen(args, env=env, stdout=log, stderr=subprocess.STDOUT)
        released = False
        deadline = time.monotonic() + 900
        try:
            while child.poll() is None:
                assert time.monotonic() < deadline, label + " timed out"
                if (output / "restore-ready").exists() and not released:
                    time.sleep(2)
                    (output / "measurement-go").touch()
                    released = True
                try:
                    status = Path(f"/proc/{child.pid}/status").read_text()
                    fields = {k: v.strip() for line in status.splitlines()
                              if ":" in line for k, v in [line.split(":", 1)]
                              if k in ("VmRSS", "VmHWM", "Threads")}
                    memory.write(json.dumps(dict(time=time.time(), fields=fields,
                        passes_started=[p for p in range(4) if (output / f"pass-{p}-start").exists()],
                        passes_done=[p for p in range(4) if (output / f"pass-{p}-done").exists()])) + "\n")
                except FileNotFoundError:
                    pass
                time.sleep(0.02)
            assert child.returncode == 0, (label, child.returncode)
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=30)
    record = validate(output, label)
    for name in ("batches.csv", "queries.csv", "answers.csv"):
        with (output / name).open("rb") as source, gzip.open(report / (name + ".gz"), "wb") as target:
            shutil.copyfileobj(source, target)
    save(report / "verified.json", record)
    if profile:
        symbolize(report, binary)
    # Only the disposable direct-state copy is large; retain other output evidence.
    state = output / "direct-state"
    if state.exists():
        assert state.parent.parent == WORK and not state.is_symlink()
        shutil.rmtree(state)
    print("DONE", label, flush=True)
    return record


if __name__ == "__main__":
    import sys
    if sys.argv[1:] == ["prepare"]:
        prepare()
    elif sys.argv[1:] == ["baseline"]:
        for r, modes in enumerate((("native", "direct", "managed"), ("managed", "direct", "native"),
                                   ("direct", "native", "managed"))):
            for mode in modes:
                run(f"r{r}-{mode}", mode)
    elif sys.argv[1:] == ["profile"]:
        for mode in ("native", "direct"):
            report = HERE / "raw" / ("profile-" + mode)
            if (report / "verified.json").exists():
                binary = OLD / "nativebench" if mode == "native" else REPO / "Release/postingbackendperf"
                symbolize(report, binary)
            else:
                run("profile-" + mode, mode, profile=True)
    else:
        raise SystemExit("Expected prepare, baseline or profile")
