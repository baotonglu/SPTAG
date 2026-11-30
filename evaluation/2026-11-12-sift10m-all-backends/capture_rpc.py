#!/usr/bin/env python3
"""Lightweight owned-server counters; does not issue data RPCs or alter servers."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.request

from cluster import select
from prepare import HERE


def start_time(pid):
    return Path(f"/proc/{pid}/stat").read_text().split(") ", 1)[1].split()[19]


def main():
    pid = int(sys.argv[1])
    expected_start = start_time(pid)
    arguments = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
    assert any(Path(arg.decode()).resolve() == HERE / "run.py"
               for arg in arguments if arg.endswith(b"run.py"))
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    output = HERE / "raw/server-request-counters.jsonl"
    pattern = re.compile(r"sptag-bdc176fc-10m-(shared1|shared32|native|shared(?:1|32)-r[0-2]-(?:direct|managed))-tikv")
    print("COUNTER_OBSERVER_READY", pid, flush=True)
    with output.open("a", buffering=1) as stream:
        while True:
            if (HERE / "raw" / f"rpc-observer-stop-{pid}-{expected_start}").exists():
                break
            try:
                if start_time(pid) != expected_start:
                    break
            except FileNotFoundError:
                break
            now = time.time()
            record = dict(time=now, controller_pid=pid, controller_start=expected_start)
            try:
                names = subprocess.check_output(
                    ["docker", "ps", "--filter", "name=sptag-bdc176fc-10m-", "--format", "{{.Names}}"],
                    text=True).splitlines()
                matches = [pattern.fullmatch(name) for name in names if pattern.fullmatch(name)]
                assert len(matches) <= 1, "Multiple owned TiKV instances active"
                if matches:
                    case = matches[0].group(1)
                    owned = select(case).owned()
                    assert owned[1]["State"]["Running"]
                    with urllib.request.urlopen("http://127.0.0.1:31781/metrics", timeout=5) as response:
                        metrics = response.read().decode()
                    counters = {}
                    for line in metrics.splitlines():
                        if line.startswith("tikv_"):
                            key, value = line.rsplit(" ", 1)
                            family = key.split("{", 1)[0]
                            raw = family == "tikv_grpc_msg_duration_seconds_count" and 'type="raw_' in key
                            error = (family.endswith(("_total", "_count")) and any(
                                term in key for term in ("error", "fail", "epoch_not_match",
                                                         "not_leader", "region_not_found")))
                            if not raw and not error:
                                continue
                            counters[key] = float(value)
                    record.update(case=case, container_id=owned[1]["Id"],
                                  server_started_at=owned[1]["State"]["StartedAt"], counters=counters)
                else:
                    record["no_owned_server"] = True
            except Exception as error:
                record["observation_error"] = repr(error)
            record["sample_end"] = time.time()
            stream.write(json.dumps(record, sort_keys=True) + "\n")
            time.sleep(max(0, 5 - (time.time() - now)))
    print("COUNTER_OBSERVER_DONE", flush=True)


if __name__ == "__main__":
    main()
