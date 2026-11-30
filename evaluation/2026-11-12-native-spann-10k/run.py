#!/usr/bin/env python3
"""Three interleaved processes/backend, each W10K/M10K/W10K/M10K; fail closed."""
import gzip
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

from build import HERE, save, sha
from cluster import ROOT, NAMES, sample, get
from prepare import ENV, FIXTURE, tree

ORDERS = [["rocksdb", "fileio", "tikv-distributed"],
          ["tikv-distributed", "fileio", "rocksdb"],
          ["fileio", "rocksdb", "tikv-distributed"]]


def compress(source, target):
    with source.open("rb") as incoming, target.open("wb") as file:
        with gzip.GzipFile(filename="", mode="wb", fileobj=file, mtime=0) as outgoing:
            shutil.copyfileobj(incoming, outgoing)


def main():
    assert json.loads((HERE / "validation/build-tests.json").read_text())["native_smoke_validated"]
    expected_source = json.loads((HERE / "configs/published-source-sha256.json").read_text())
    assert {name: tree(FIXTURE / name) for name in expected_source} == expected_source
    config = {"binary": str(HERE / "nativebench"), "binary_sha256": sha(HERE / "nativebench"),
              "orders": ORDERS, "cpus": list(range(16)), "nice": 10,
              "environment": {"OMP_NUM_THREADS": "8", "OPENBLAS_NUM_THREADS": "1"},
              "query": str(HERE / "inputs/queries-10000.u8bin"),
              "query_sha256": sha(HERE / "inputs/queries-10000.u8bin"),
              "root": str(ROOT), "queries": 10000, "threads": 16, "top_k": 5,
              "passes": ["warmup", "measured", "warmup", "measured"],
              "statistics": None, "backend_fixtures": {b: str(ROOT / b) for b in ORDERS[0]},
              "reuse": "Same verified read-only logical fixture reused; no per-run imports or accumulated namespaces"}
    records_path = HERE / "raw/commands.json"
    records, jobs = [], []
    if records_path.exists():
        if sys.argv[1:] != ["--resume-after-diagnostic"]:
            raise RuntimeError("Campaign already attempted; no silent resume/retry")
        records = json.loads(records_path.read_text())
        jobs = json.loads((HERE / "raw/jobs.json").read_text())
        assert [(r["label"],r["returncode"]) for r in records] == [
            ("r0-rocksdb",0),("r0-fileio",0),("r0-tikv",1)]
        shutil.copyfile(HERE / "configs/campaign.json", HERE / "configs/campaign-including-diagnostic-attempt.json")
        shutil.copyfile(HERE / "failure-accounting.json", HERE / "initial-failure-accounting.json")
    save(HERE / "configs/campaign.json", config)
    try:
        for rep, order in enumerate(ORDERS):
            for backend in order:
                label = f"r{rep}-{backend}"
                if any(j["label"] == label for j in jobs):
                    assert any(r["label"] == label and r["returncode"] == 0 for r in records)
                    continue
                target = ROOT / label
                report = HERE / "raw" / label
                report.mkdir()
                argv = ["nice", "-n", str(10-os.getpriority(os.PRIO_PROCESS, 0)),
                        "taskset", "-c", "0-15", str(HERE / "nativebench"), "run",
                        str(ROOT / backend), config["query"], str(target), "10000"]
                record = {"label": label, "backend": backend, "repetition": rep, "argv": argv,
                          "start": time.time(), "returncode": None}
                records.append(record)
                save(records_path, records)
                print("START", label, flush=True)
                process = None
                try:
                    with (report / "client.log").open("x") as log, (report / "server-samples.jsonl").open("x") as evidence:
                        process = subprocess.Popen(argv, env=ENV, stdout=log, stderr=subprocess.STDOUT)
                        deadline = time.time() + 1800
                        ready_at = None
                        previous, quiet, released = None, 0, False
                        while process.poll() is None:
                            if time.time() > deadline: raise TimeoutError("Native query process timed out")
                            state = sample()
                            state["restore_ready"] = (target / "restore-ready").exists()
                            state["pass_started"] = [p for p in range(4) if (target / f"pass-{p}-start").exists()]
                            state["pass_done"] = [p for p in range(4) if (target / f"pass-{p}-done").exists()]
                            evidence.write(json.dumps(state, sort_keys=True) + "\n")
                            evidence.flush()
                            if state["restore_ready"] and not released:
                                if ready_at is None:
                                    ready_at = state["time"]
                                    runtime = {"cpus": sorted(os.sched_getaffinity(process.pid)),
                                               "nice": os.getpriority(os.PRIO_PROCESS, process.pid),
                                               "environment": config["environment"], "pid": process.pid}
                                    assert runtime["cpus"] == config["cpus"] and runtime["nice"] == 10
                                    actual_env = Path(f"/proc/{process.pid}/environ").read_bytes().split(b"\0")
                                    for k, v in config["environment"].items(): assert f"{k}={v}".encode() in actual_env
                                    save(report / "client-runtime.json", runtime)
                                if previous:
                                    stable = state["background_total"] == 0 and state["topology_sha256"] == previous["topology_sha256"]
                                    stable &= (state["write_bytes"]-previous["write_bytes"]) / (state["time"]-previous["time"]) < 8 << 20
                                    quiet = quiet + 1 if stable else 0
                                needed = 12 if backend.startswith("tikv") else 4
                                minimum = 90 if backend.startswith("tikv") else 0
                                if quiet >= needed and state["time"] - ready_at >= minimum:
                                    save(report / "stability-gate.json", {"quiet_samples": quiet, "minimum_samples": needed,
                                                                          "restore_ready": ready_at, "measurement_go": time.time()})
                                    (target / "measurement-go").write_text("go\n")
                                    released = True
                            previous = state
                            time.sleep(5)
                        record["returncode"] = process.wait()
                        if record["returncode"]: raise RuntimeError(f"{label} exited {record['returncode']}")
                        import re
                        if re.search(r"^\[[345]\]", (report / "client.log").read_text(), re.M):
                            raise RuntimeError(f"{label} emitted native warning/error (possibly swallowed RPC status)")
                except BaseException as error:
                    record["error"] = repr(error)
                    if process is not None and process.poll() is None:
                        process.terminate()
                        try: process.wait(timeout=30)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait()
                    record["returncode"] = process.returncode if process else -1
                    raise
                finally:
                    record["end"] = time.time()
                    save(records_path, records)
                    if target.exists():
                        for path in target.iterdir():
                            if path.is_file():
                                if path.suffix == ".csv": compress(path, report / (path.name + ".gz"))
                                else: shutil.copyfile(path, report / path.name)
                jobs.append({"label": label, "backend": backend, "repetition": rep})
                save(HERE / "raw/jobs.json", jobs)
                print("DONE", label, flush=True)
    finally:
        save(HERE / "failure-accounting.json", {
            "expected_main_processes": 9, "complete_processes": sum(r["returncode"] == 0 and "error" not in r for r in records),
            "failed_processes": [r for r in records if r["returncode"] != 0 or "error" in r],
            "diagnostic_failure_not_retried": "r0-tikv local-map full10K returned an invalid (<5 valid) result after its first warmup; "
            "fatal, preserved and excluded. Main baseline uses native intended distributed-map TiKV.",
            "query_status_policy": "Every native SearchIndex return checked; exceptions rethrown after joins; no retry",
            "preparation_failures": [r for r in json.loads((HERE / "raw/preparation-commands.json").read_text()) if r["returncode"]],
            "build_failures": ["Initial configure: absent archived zstd submodule; restored exact local dependency",
                               "Initial compile: git apply skipped nested archive paths; switched to archive-local patch -p1",
                               "Initial harness link: corrected native Get timeout and MultiGet pointer signatures"],
            "initial_validation_failure": "Original local-map TiKV failed the all-backend exact-parity assertion; "
            "investigated sparse-map bounds defect, preserved diagnostic and added native intended distributed-map row.",
        })
    assert expected_source == {name: tree(FIXTURE / name) for name in expected_source}
    save(HERE / "raw/source-unchanged.json", {"all_sha256_match": True})


if __name__ == "__main__":
    main()
