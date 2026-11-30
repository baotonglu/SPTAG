#!/usr/bin/env python3
"""Serialize remaining planned work after the existing controller; publish only verified evidence."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from prepare import HERE, REPO, ENV, save
from capture_rpc import start_time
from cluster import select
from run import cluster_action


def main():
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    primary = int(sys.argv[1])
    primary_start = start_time(primary)
    cmdline = Path(f"/proc/{primary}/cmdline").read_bytes().replace(b"\0", b" ").decode()
    assert "run.py" in cmdline and HERE.name in cmdline
    assert Path(f"/proc/{primary}/cwd").resolve() == REPO
    registration = HERE / "raw/finalizer-registration.json"
    with registration.open("x") as stream:
        json.dump(dict(pid=os.getpid(), start_time=start_time(os.getpid()),
                       primary_pid=primary, primary_start=primary_start, started=time.time()), stream)
    state = dict(phase="waiting-for-primary-controller", pid=os.getpid(), primary_pid=primary, stages=[])
    path = HERE / "raw/finalizer-state.json"

    def heartbeat():
        state["time"] = time.time()
        jobs = HERE / "raw/jobs.json"
        try:
            state["verified_processes"] = len(json.loads(jobs.read_text())) if jobs.exists() else 0
        except json.JSONDecodeError:
            pass
        save(path, state)

    heartbeat()
    print("FINALIZER_READY", os.getpid(), "waiting for", primary, flush=True)
    while True:
        try:
            if start_time(primary) != primary_start:
                break
            if Path(f"/proc/{primary}/stat").read_text().split(") ", 1)[1].split()[0] == "Z":
                break
        except FileNotFoundError:
            break
        time.sleep(15)
        heartbeat()
    log = (HERE / "finalizer.log").open("a", buffering=1)

    def stop_leftovers():
        for directory in (HERE / "clusters").iterdir():
            if any(row["State"]["Running"] for row in select(directory.name).owned()):
                cluster_action(directory.name, "stop")

    def stage(name, script, *args, fatal=True):
        state["phase"] = name
        row = dict(name=name, start=time.time(), argv=[sys.executable, str(HERE / script), *args])
        state["stages"].append(row)
        heartbeat()
        print("FINALIZER_STAGE", name, flush=True)
        process = subprocess.Popen(row["argv"], env=ENV, stdout=log, stderr=subprocess.STDOUT)
        row["pid"] = process.pid
        while process.poll() is None:
            time.sleep(15)
            heartbeat()
        row.update(end=time.time(), returncode=process.returncode)
        heartbeat()
        if process.returncode:
            stop_leftovers()
            if fatal:
                raise RuntimeError(f"Finalizer stage {name} failed; see finalizer.log")

    try:
        stop_leftovers()
        stage("preserving-primary-failure-evidence", "recover_evidence.py")
        stage("retiring-primary-failed-shared-generations", "cleanup_failed.py", "--shared-only", fatal=False)
        stage("attempting-each-remaining-planned-process-once", "resume_independent.py", fatal=False)
        stop_leftovers()
        stage("preserving-all-failure-evidence", "recover_evidence.py")
        stage("final-scoped-retirement-and-native-full-readback", "cleanup_failed.py", fatal=False)
        stop_leftovers()
        stage("offline-strict-checks-for-successful-processes", "analyze.py", "--allow-incomplete")
        result = json.loads((HERE / "results.json").read_text())
        publisher = "publish.py" if result["campaign_complete"] else "publish_incomplete.py"
        stage("publishing-verified-complete-or-explicit-incomplete-result", publisher)
        state["phase"] = "published-complete" if result["campaign_complete"] else "published-incomplete"
        state["complete_settings"] = result["complete_settings"]
        state["finished"] = time.time()
        heartbeat()
        print("FINALIZER_DONE", state["phase"], result["complete_settings"], "/15", flush=True)
    except BaseException as error:
        state.update(phase="blocked", error=repr(error), finished=time.time())
        heartbeat()
        stop_leftovers()
        raise
    finally:
        log.close()
    from publish import write_manifest
    write_manifest(include_finalizer=True)
    print("FINALIZER_CHECKSUMS_VERIFIED", flush=True)


if __name__ == "__main__":
    main()
