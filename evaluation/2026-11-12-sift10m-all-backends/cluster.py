#!/usr/bin/env python3
"""Fresh, strictly owned clusters per shared layout and native distributed fixture."""
import importlib.util
import json
from pathlib import Path
import re
import socket
import subprocess
import sys
import time
import urllib.request

from prepare import HERE, ROOT

original = HERE / "sources/native-cluster.py"
spec = importlib.util.spec_from_file_location("original_owned_cluster", original)
cluster = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cluster)
original_snapshot = cluster.snapshot
original_inspect = cluster.inspect


def inspect(names=None):
    return original_inspect(cluster.NAMES if names is None else names)


def snapshot():
    result = original_snapshot()
    for row in result["containers"].values():
        directory = Path("/sys/fs/cgroup/system.slice") / f'docker-{row["id"]}.scope'
        row["memory.peak"] = (directory / "memory.peak").read_text().strip()
    return result


cluster.snapshot = snapshot
cluster.inspect = inspect


def select(case):
    assert case in ("shared1", "shared32", "native") or re.fullmatch(
        r"shared(1|32)-r[0-2]-(direct|managed)", case)
    cluster.HERE = HERE / "clusters" / case
    cluster.ROOT = ROOT / "clusters" / case
    cluster.NAMES = tuple(f"sptag-bdc176fc-10m-{case}-{kind}" for kind in ("pd", "tikv"))
    cluster.LABEL = f"bdc176fc-10m-{case}"
    cluster.PD, cluster.PEER, cluster.KV, cluster.STATUS = 35391, 35401, 31761, 31781
    (cluster.HERE / "configs").mkdir(parents=True, exist_ok=True)
    (cluster.HERE / "raw").mkdir(parents=True, exist_ok=True)
    cluster.ROOT.parent.mkdir(parents=True, exist_ok=True)
    return cluster


if __name__ == "__main__":
    case, action = sys.argv[1:]
    select(case)
    sys.argv = [sys.argv[0], action]
    if action == "create":
        started = time.time()
        deadline = started + 90
        while True:
            try:
                for port in (cluster.PD, cluster.PEER, cluster.KV, cluster.STATUS):
                    with socket.socket() as test:
                        test.bind(("127.0.0.1", port))
                break
            except OSError:
                if time.time() >= deadline:
                    raise RuntimeError("Dedicated ports unavailable after bounded90s; no other services modified")
                time.sleep(2)
        cluster.save(cluster.HERE / "configs/port-preflight.json",
                     dict(start=started, end=time.time(), all_ports_bind_available=True))
    if action == "stop":
        cluster.save(cluster.HERE / "raw/stop-container-state.json", [
            dict(id=row["Id"], name=row["Name"], state=row["State"],
                 memory_limit=row["HostConfig"]["Memory"], nano_cpus=row["HostConfig"]["NanoCpus"])
            for row in cluster.owned()])
    try:
        cluster.main()
        if action == "start":
            desired = {"replication.max-replicas": 1, "replication.enable-placement-rules": "false"}
            request = urllib.request.Request(
                f"http://127.0.0.1:{cluster.PD}/pd/api/v1/config",
                data=json.dumps(desired).encode(), headers={"Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(request, timeout=15) as response:
                assert response.status == 200
            actual = cluster.get("config")
            assert actual["replication"]["max-replicas"] == 1
            assert str(actual["replication"]["enable-placement-rules"]).lower() == "false"
            cluster.save(cluster.HERE / "configs/pd-replication.json", dict(request=desired, actual=actual))
            cluster.save(cluster.HERE / "raw/cluster-start.json", cluster.sample())
    finally:
        if action == "stop":
            rows = cluster.owned()
            running = [r["Name"].lstrip("/") for r in rows if r["State"]["Running"]]
            if running:
                subprocess.run(["docker", "stop", "-t", "60", *running], check=True)
            assert not any(r["State"]["Running"] for r in cluster.owned())
            for port in (cluster.PD, cluster.PEER, cluster.KV, cluster.STATUS):
                with socket.socket() as test:
                    assert test.connect_ex(("127.0.0.1", port)) != 0
            cluster.save(cluster.HERE / "raw/cluster-stopped.json",
                         dict(time=time.time(), running=False, ports_closed=True,
                              final_metrics_may_be_unavailable_after_server_failure=True))
