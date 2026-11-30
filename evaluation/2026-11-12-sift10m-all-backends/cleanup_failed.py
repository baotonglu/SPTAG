#!/usr/bin/env python3
"""Verify native remote data and retire only registered, known failed shared generations."""
import json
import argparse
import os
import subprocess
import sys
import time

from prepare import HERE, ROOT, ENV, command, save, sha
from run import (NATIVE, PD, PREFIX, archive_native_manifest, cluster_action,
                 native_manifest, retire, archive_lifecycle)
from cluster import select
from capture_rpc import start_time


def cleanup(include_native=True):
    cases = [p.name for p in (HERE / "clusters").iterdir()]
    assert not any(row["State"]["Running"] for case in cases for row in select(case).owned())
    settings = {s["name"]: s for s in json.loads((HERE / "configs/campaign.json").read_text())["settings"]}
    records = json.loads((HERE / "raw/commands.json").read_text())
    failures = [r for r in records if r["returncode"] != 0 or "error" in r]
    path = HERE / "validation/failed-generation-retirement.json"
    operations = json.loads(path.read_text()) if path.exists() else []
    preparations = json.loads((HERE / "raw/preparation-commands.json").read_text())
    for record in failures:
        label = record["label"]
        setting = settings[label.split("-", 1)[1]]
        if setting["mode"] == "native":
            continue
        assert setting["backend"] == "tikv"
        if any(r["label"] == "retire-" + label and r["returncode"] == 0 for r in preparations):
            if not any(row.get("label") == label for row in operations):
                operations.append(dict(label=label, status="retired-and-second-empty-scan-verified",
                                       phase="immediately-after-fatal-process-or-prior-scoped-cleanup"))
            continue
        repetition = int(label.split("-")[0][1:])
        case = f"shared{setting['tenants']}-r{repetition}-{setting['mode']}"
        output = ROOT / ("output-" + label)
        if setting["mode"] == "direct":
            identity_path = output / "namespace-identity"
            if not identity_path.exists():
                operations.append(dict(label=label, status="no-known-identity",
                                       note="No broad namespace deletion; failed isolated store retained stopped"))
                continue
            identity = identity_path.read_bytes()
            work = 1
        else:
            identity_path = HERE / "raw" / f"identity-{label}-attempt0.log"
            identity = bytes.fromhex(json.loads(identity_path.read_text())["new_identity_hex"])
            works = list((ROOT / ("node-" + label)).glob("work-*"))
            assert len(works) == 1
            work = int(works[0].name.split("-")[1])
        assert len(identity) == 32
        operation = dict(label=label, case=case, identity_hex=identity.hex(), work=work, start=time.time())
        operations.append(operation)
        archive_lifecycle(case, "excluded-failed-generation-retirement")
        try:
            cluster_action(case, "start")
            retire(label, identity, work)
            operation["status"] = "retired-and-second-empty-scan-verified"
        except Exception as error:
            operation.update(status="failed", error=repr(error))
        finally:
            operation["end"] = time.time()
            cluster_action(case, "stop")
            save(HERE / "validation/failed-generation-retirement.json", operations)
    preparations = json.loads((HERE / "raw/preparation-commands.json").read_text())
    imported = any(r["label"] == "import-native-distributed-versions" and r["returncode"] == 0
                   for r in preparations)
    pairs = [
        ("verify-native-tikv-after", [NATIVE, "verify-tikv", ROOT / "native-rocksdb/rocksdb_0",
                                    PD, PREFIX + "native", native_manifest("postings-native-tikv-after.csv")],
         "postings-native-tikv.csv", "postings-native-tikv-after.csv"),
        ("verify-native-distributed-versions-after", [NATIVE, "verify-versions", ROOT / "native-rocksdb",
                                                   PD, PREFIX + "native", native_manifest("native-versions-after.csv")],
         "native-versions.csv", "native-versions-after.csv")]
    pending = [row for row in pairs if not any(r["label"] == row[0] for r in preparations)]
    if include_native and imported and pending:
        archive_lifecycle("native", "excluded-native-post-query-full-readback")
        try:
            cluster_action("native", "start")
            for label, argv, before, after in pending:
                operation = dict(label=label, start=time.time())
                operations.append(operation)
                try:
                    command(label, argv, 7200)
                    archive_native_manifest(after)
                    assert sha(native_manifest(before)) == sha(native_manifest(after))
                    operation["status"] = "full-exact-readback-verified"
                except Exception as error:
                    operation.update(status="failed", error=repr(error))
                finally:
                    operation["end"] = time.time()
                    save(HERE / "validation/failed-generation-retirement.json", operations)
        finally:
            cluster_action("native", "stop")
    save(HERE / "validation/failed-generation-retirement.json", operations)
    print("Excluded scoped cleanup/readback complete; no query retries or budget changes.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shared-only", action="store_true",
                        help="Retire failed shared scopes before remaining planned queries; defer native readback")
    args = parser.parse_args()
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    log = (HERE / "rpc-observer-cleanup.log").open("a")
    stop = HERE / "raw" / f"rpc-observer-stop-{os.getpid()}-{start_time(os.getpid())}"
    observer = subprocess.Popen([sys.executable, HERE / "capture_rpc.py", str(os.getpid())],
                                env=ENV, stdout=log, stderr=subprocess.STDOUT)
    try:
        cleanup(include_native=not args.shared_only)
    finally:
        stop.write_text(str(time.time()) + "\n")
        try:
            observer.wait(timeout=15)
        except subprocess.TimeoutExpired:
            observer.terminate()
            observer.wait(timeout=10)
        log.close()


if __name__ == "__main__":
    main()
