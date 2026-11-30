#!/usr/bin/env python3
"""Start/stop only the two verified task-owned containers, retaining all data."""
import json
from pathlib import Path
import subprocess
import sys
import time
import urllib.request

HERE = Path(__file__).resolve().parent
NAMES = ("sptag-bdc176fc-pd", "sptag-bdc176fc-tikv")


def inspect():
    result = json.loads(subprocess.check_output(["docker", "inspect", *NAMES]))
    for row in result:
        assert row["Config"]["Labels"]["sptag.run"] == "bdc176fc-backends"
        assert any(m["Source"].startswith("/datadisk/sptag-backends-bdc176fc/cluster")
                   for m in row["Mounts"])
    tikv = result[1]["HostConfig"]
    assert tikv["Memory"] == 12 << 30 and tikv["NanoCpus"] == 8000000000
    return [{"name": r["Name"], "id": r["Id"], "state": r["State"],
             "mounts": r["Mounts"], "labels": r["Config"]["Labels"],
             "memory": r["HostConfig"]["Memory"], "nano_cpus": r["HostConfig"]["NanoCpus"]}
            for r in result]


def get(endpoint):
    with urllib.request.urlopen(f"http://127.0.0.1:34991/pd/api/v1/{endpoint}", timeout=5) as response:
        return json.load(response)


def wait(predicate):
    for _ in range(120):
        try:
            if predicate():
                return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError("Cluster readiness timeout")


def main():
    action = sys.argv[1]
    evidence = {"before": inspect(), "start_unix": time.time()}
    if action == "start":
        subprocess.run(["docker", "start", NAMES[0]], check=True)
        wait(lambda: all(item["health"] for item in get("health")))
        subprocess.run(["docker", "start", NAMES[1]], check=True)
        wait(lambda: any(s["store"]["state_name"] == "Up" for s in get("stores").get("stores", [])))
        wait(lambda: urllib.request.urlopen("http://127.0.0.1:31381/status", timeout=5).status == 200)
        evidence.update(health=get("health"), stores=get("stores"))
    elif action == "stop":
        subprocess.run(["docker", "stop", "-t", "60", NAMES[1], NAMES[0]], check=True)
    else:
        raise RuntimeError("start or stop required")
    evidence.update(after=inspect(), end_unix=time.time())
    target = HERE / f"raw/cluster-{action}.json"
    with target.open("x") as stream:
        json.dump(evidence, stream, indent=2, sort_keys=True)


if __name__ == "__main__":
    main()
