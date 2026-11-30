#!/usr/bin/env python3
"""Lightweight owned-client /proc samples, including failed processes without batch CSVs."""
import json
import os
from pathlib import Path
import sys
import time

from prepare import HERE
from capture_rpc import start_time


def descendants(pid):
    found = []
    try:
        children = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
    except FileNotFoundError:
        return found
    for child in children:
        found.append(int(child))
        found.extend(descendants(int(child)))
    return found


def main():
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    controller = int(sys.argv[1])
    token = start_time(controller)
    hz = os.sysconf("SC_CLK_TCK")
    print("CLIENT_RESOURCE_OBSERVER_READY", controller, flush=True)
    with (HERE / "raw/client-resource-samples.jsonl").open("a", buffering=1) as stream:
        while True:
            try:
                if start_time(controller) != token:
                    break
            except FileNotFoundError:
                break
            try:
                records = json.loads((HERE / "raw/commands.json").read_text())
            except json.JSONDecodeError:
                time.sleep(1)
                continue
            for record in records:
                if record.get("returncode") is not None:
                    continue
                runtime = HERE / "raw" / record["label"] / "client-runtime.json"
                pids = ([json.loads(runtime.read_text())["pid"]] if runtime.exists() else descendants(controller))
                for pid in pids:
                    proc = Path("/proc") / str(pid)
                    try:
                        if (proc / "exe").resolve(strict=True) != Path(record["argv"][6]).resolve():
                            continue
                        if (proc / "cmdline").read_bytes().split(b"\0")[:-1] != [
                                value.encode() for value in record["argv"][6:]]:
                            continue
                    except (FileNotFoundError, ProcessLookupError):
                        continue
                    break
                else:
                    continue
                try:
                    fields = (proc / "stat").read_text().split(") ", 1)[1].split()
                    status = dict(line.split(":", 1) for line in (proc / "status").read_text().splitlines())
                    io = {key: int(value) for key, value in
                          (line.split(":", 1) for line in (proc / "io").read_text().splitlines())}
                    row = dict(time=time.time(), label=record["label"], pid=pid, pid_start=fields[19],
                               cpu_seconds=(int(fields[11])+int(fields[12]))/hz, threads=int(fields[17]),
                               rss_kib=int(status["VmRSS"].split()[0]),
                               maxrss_kib=int(status["VmHWM"].split()[0]), io=io,
                               scope="Cumulative process counters sampled approximately5s; exit gap possible, not exact perpass")
                    stream.write(json.dumps(row, sort_keys=True) + "\n")
                except (FileNotFoundError, ProcessLookupError, KeyError):
                    pass
            time.sleep(5)
    print("CLIENT_RESOURCE_OBSERVER_DONE", flush=True)


if __name__ == "__main__":
    main()
