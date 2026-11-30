#!/usr/bin/env python3
"""Own a fresh, isolated cluster; never start or modify the prior campaign cluster."""
import hashlib
import json
from pathlib import Path
import socket
import subprocess
import sys
import time
import urllib.request

HERE = Path(__file__).resolve().parent
ROOT = Path("/datadisk/sptag-backends-bdc176fc/native-1m-20261112")
NAMES = ("sptag-bdc176fc-native1m-pd", "sptag-bdc176fc-native1m-tikv")
LABEL = "bdc176fc-native1m"
PD, PEER, KV, STATUS = 35191, 35201, 31561, 31581


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def inspect(names=NAMES):
    return json.loads(subprocess.check_output(["docker", "inspect", *names]))


def owned():
    rows = inspect()
    for row in rows:
        assert row["Config"]["Labels"]["sptag.run"] == LABEL
        assert any(m["Source"].startswith(str(ROOT / "cluster") + "/") for m in row["Mounts"])
    assert rows[1]["HostConfig"]["Memory"] == 12 << 30
    assert rows[1]["HostConfig"]["NanoCpus"] == 8000000000
    return rows


def get(endpoint):
    with urllib.request.urlopen(f"http://127.0.0.1:{PD}/pd/api/v1/{endpoint}", timeout=15) as stream:
        return json.load(stream)


def wait(predicate):
    deadline = time.time() + 240
    while time.time() < deadline:
        try:
            if predicate(): return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError("Readiness timed out")


def snapshot():
    rows = owned()
    result = {"time": time.time(), "containers": {}}
    for row in rows:
        name = row["Name"].lstrip("/")
        directory = Path("/sys/fs/cgroup/system.slice") / f'docker-{row["Id"]}.scope'
        result["containers"][name] = {
            "id": row["Id"], "image": row["Config"]["Image"], "image_id": row["Image"],
            "running": row["State"]["Running"],
            **{field: (directory / field).read_text().strip() for field in
               ("cpu.max", "cpu.stat", "memory.max", "memory.current", "memory.events", "io.stat")}
        }
    return result


def sample():
    result = snapshot()
    with urllib.request.urlopen(f"http://127.0.0.1:{STATUS}/metrics", timeout=15) as stream:
        metrics = stream.read().decode()
    prefixes = ("tikv_engine_num_running_compactions", "tikv_engine_num_running_flushes",
                "tikv_engine_pending_compaction_bytes", "tikv_engine_num_immutable_mem_table")
    background = [line for line in metrics.splitlines() if line.startswith(prefixes)]
    regions = get("regions")
    topology = sorted((r["id"], r["epoch"]["conf_ver"], r["epoch"]["version"]) for r in regions["regions"])
    result.update(region_count=regions["count"], stores=get("stores"),
                  topology_sha256=hashlib.sha256(json.dumps(topology).encode()).hexdigest(),
                  background_total=sum(float(line.rsplit(" ", 1)[1]) for line in background),
                  background_metrics=background)
    io = result["containers"][NAMES[1]]["io.stat"]
    result["write_bytes"] = sum(int(item.split("=")[1]) for line in io.splitlines()
                               for item in line.split()[1:] if item.startswith("wbytes="))
    return result


def main():
    action = sys.argv[1]
    if action == "create":
        assert not any(row["State"]["Running"] for row in inspect(("sptag-bdc176fc-pd", "sptag-bdc176fc-tikv")))
        for port in (PD, PEER, KV, STATUS):
            with socket.socket() as test:
                test.bind(("127.0.0.1", port))
        existing = subprocess.check_output(["docker", "ps", "-a", "--format", "{{.Names}}"], text=True).splitlines()
        assert not set(NAMES) & set(existing)
        ROOT.mkdir(mode=0o700)
        for kind in ("pd", "tikv"): (ROOT / "cluster" / kind).mkdir(parents=True)
        template = inspect(("sptag-bdc176fc-pd", "sptag-bdc176fc-tikv"))
        config = next(m["Source"] for m in template[1]["Mounts"] if m["Destination"] == "/config.toml")
        (HERE / "configs/tikv.toml").write_bytes(Path(config).read_bytes())
        common = ["docker", "create", "--network", "host", "--label", f"sptag.run={LABEL}"]
        commands = [
            [*common, "--name", NAMES[0], "--cpus", "2", "--memory", str(2 << 30),
             "-v", str(ROOT / "cluster/pd") + ":/data", template[0]["Config"]["Image"],
             f"--name={NAMES[0]}", f"--client-urls=http://127.0.0.1:{PD}",
             f"--advertise-client-urls=http://127.0.0.1:{PD}",
             f"--peer-urls=http://127.0.0.1:{PEER}", f"--advertise-peer-urls=http://127.0.0.1:{PEER}",
             "--data-dir=/data/pd", "--log-file=/data/pd.log"],
            [*common, "--name", NAMES[1], "--cpus", "8", "--memory", str(12 << 30),
             "-v", str(ROOT / "cluster/tikv") + ":/data",
             "-v", str(HERE / "configs/tikv.toml") + ":/config.toml:ro",
             template[1]["Config"]["Image"], f"--pd-endpoints=127.0.0.1:{PD}",
             f"--addr=127.0.0.1:{KV}", f"--advertise-addr=127.0.0.1:{KV}",
             f"--status-addr=127.0.0.1:{STATUS}", "--data-dir=/data/tikv",
             "--log-file=/data/tikv.log", "--config=/config.toml"]
        ]
        save(HERE / "configs/cluster-create.json", commands)
        for command in commands: subprocess.run(command, check=True)
        save(HERE / "configs/cluster-identity.json", [
            {"id": r["Id"], "name": r["Name"], "image": r["Config"]["Image"],
             "image_id": r["Image"], "labels": r["Config"]["Labels"], "mounts": r["Mounts"],
             "memory": r["HostConfig"]["Memory"], "nano_cpus": r["HostConfig"]["NanoCpus"]}
            for r in owned()])
    elif action == "start":
        owned()
        subprocess.run(["docker", "start", NAMES[0]], check=True)
        wait(lambda: all(r["health"] for r in get("health")))
        subprocess.run(["docker", "start", NAMES[1]], check=True)
        wait(lambda: any(r["store"]["state_name"] == "Up" for r in get("stores").get("stores", [])))
        wait(lambda: urllib.request.urlopen(f"http://127.0.0.1:{STATUS}/status", timeout=5).status == 200)
        save(HERE / "raw/cluster-start.json", sample())
    elif action == "stop":
        save(HERE / "raw/cluster-final.json", sample())
        subprocess.run(["docker", "stop", "-t", "60", NAMES[1], NAMES[0]], check=True)
        assert not any(r["State"]["Running"] for r in owned())
        for port in (PD, PEER, KV, STATUS):
            with socket.socket() as test:
                assert test.connect_ex(("127.0.0.1", port)) != 0
        save(HERE / "raw/cluster-stopped.json", {"time": time.time(), "running": False, "ports_closed": True})
    else:
        raise RuntimeError("Expected create/start/stop")


if __name__ == "__main__":
    main()
