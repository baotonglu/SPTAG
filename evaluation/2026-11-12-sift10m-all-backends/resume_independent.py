#!/usr/bin/env python3
"""Attempt independent TiKV settings; stop a profile after a fatal attempt, never rerun labels."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from prepare import HERE, ROOT, ENV, save, sha
from run import run_shared, tree, measure, cluster_action, archive_lifecycle
from cluster import select
from capture_rpc import start_time
import run as runner


def main():
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    if len(sys.argv) > 1:
        assert not Path(f"/proc/{int(sys.argv[1])}").exists(), "Primary controller must finish first"
    for path in (HERE / "clusters").iterdir():
        assert not any(row["State"]["Running"] for row in select(path.name).owned())
    binaries = json.loads((HERE / "configs/binaries.json").read_text())
    assert all(sha(Path(path)) == checksum for path, checksum in binaries.items())
    variant_path = HERE / "configs/error-evidence-variants.json"
    if variant_path.exists():
        variants = json.loads(variant_path.read_text())
        assert variants["timed_worker_bodies_byte_identical_source"]
        assert all(sha(Path(path)) == checksum for path, checksum in variants["core_static_library_sha256"].items())
        runner.SHARED, runner.NATIVE = Path(variants["shared"]), Path(variants["native"])
    observer_log = (HERE / "rpc-observer-independent.log").open("a")
    stop = HERE / "raw" / f"rpc-observer-stop-{os.getpid()}-{start_time(os.getpid())}"
    observer = subprocess.Popen([sys.executable, HERE / "capture_rpc.py", str(os.getpid())],
                                env=ENV, stdout=observer_log, stderr=subprocess.STDOUT)
    decisions = []
    try:
        for count in (1, 32):
            for mode in ("direct", "managed"):
                name = f"tikv-{mode}-{count}"
                records = json.loads((HERE / "raw/commands.json").read_text())
                attempts = [r for r in records if re.fullmatch(r"r[0-2]-" + re.escape(name), r["label"])]
                failed = [r["label"] for r in attempts if r["returncode"] != 0 or "error" in r]
                if failed:
                    decisions.append(dict(
                        setting=name, action="blocked-profile-after-fatal-attempt",
                        prior_failed=failed, time=time.time(),
                        skipped_planned_labels=[f"r{r}-{name}" for r in range(3)
                                                if not any(a["label"] == f"r{r}-{name}" for a in attempts)],
                        reason="Do not repeat an unchanged failing profile merely to fill the three-process target"))
                    continue
                for repetition in range(3):
                    label = f"r{repetition}-{name}"
                    decision = dict(setting=name, repetition=repetition, label=label, time=time.time())
                    decisions.append(decision)
                    if any(r["label"] == label for r in attempts):
                        decision["action"] = "already-attempted-no-rerun"
                        continue
                    decision["action"] = "attempt-remaining-planned-process"
                    try:
                        run_shared(count, "tikv", modes={mode}, reuse_frozen=True, repetitions={repetition})
                        decision["result"] = "complete"
                    except Exception as error:
                        decision["result"] = "failed"
                        decision["error"] = repr(error)
                        print("FAILED independent", label, repr(error), flush=True)
                        decision["remaining_repetitions"] = "blocked after fatal attempt; no unchanged-profile retries"
                        break
                    finally:
                        save(HERE / "raw/independent-setting-decisions.json", decisions)
        name = "native-tikv-1"
        records = json.loads((HERE / "raw/commands.json").read_text())
        attempted = {r["label"] for r in records}
        native_failed = [r["label"] for r in records if r["label"].split("-", 1)[1] == name
                         and (r["returncode"] != 0 or "error" in r)]
        missing = [r for r in range(3) if f"r{r}-{name}" not in attempted]
        preparations = json.loads((HERE / "raw/preparation-commands.json").read_text())
        ready = any(r["label"] == "import-native-distributed-versions" and r["returncode"] == 0
                    for r in preparations)
        if missing and native_failed:
            decisions.append(dict(setting=name, action="blocked-profile-after-fatal-attempt",
                                  prior_failed=native_failed, missing_repetitions=missing,
                                  reason="Original native fixture/profile failed; retain evidence, verify data, no repeated failed query profile"))
        elif missing and ready:
            archive_lifecycle("native", "remaining-planned-native-query-processes")
            try:
                cluster_action("native", "start")
                for repetition in missing:
                    decision = dict(setting=name, repetition=repetition,
                                    label=f"r{repetition}-{name}", time=time.time(),
                                    action="attempt-remaining-planned-process")
                    decisions.append(decision)
                    try:
                        measure(dict(name=name, backend="tikv", mode="native", tenants=1),
                                repetition, ROOT / "native-tikv", select("native"))
                        decision["result"] = "complete"
                    except Exception as error:
                        decision.update(result="failed", error=repr(error))
                        decision["remaining_repetitions"] = "blocked after fatal attempt; no unchanged-profile retries"
                        break
                    finally:
                        save(HERE / "raw/independent-setting-decisions.json", decisions)
            finally:
                cluster_action("native", "stop")
        elif missing:
            decisions.append(dict(setting=name, action="blocked-before-query",
                                  reason="Native dense distributed-version import did not succeed",
                                  missing_repetitions=missing))
        original = json.loads((HERE / "configs/frozen-source-sha256.json").read_text())
        assert original == {path: tree(Path(path)) for path in original}
        save(HERE / "validation/source-unchanged.json", dict(all_sha256_match=True))
    finally:
        stop.write_text(str(time.time()) + "\n")
        try:
            observer.wait(timeout=15)
        except subprocess.TimeoutExpired:
            observer.terminate()
            observer.wait(timeout=10)
        observer_log.close()
        save(HERE / "raw/independent-setting-decisions.json", decisions)
        path = HERE / "failure-accounting.json"
        accounting = json.loads(path.read_text())
        records = json.loads((HERE / "raw/commands.json").read_text())
        jobs = json.loads((HERE / "raw/jobs.json").read_text())
        accounting.update(
            complete_processes=len(jobs),
            failed_processes=[r for r in records if r["returncode"] != 0 or "error" in r],
            independent_setting_decisions=decisions,
            preparation_failures=[r for r in json.loads(
                (HERE / "raw/preparation-commands.json").read_text()) if r["returncode"]],
            updated=time.time())
        save(path, accounting)


if __name__ == "__main__":
    main()
