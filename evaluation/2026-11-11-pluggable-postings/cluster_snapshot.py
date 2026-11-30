#!/usr/bin/env python3
"""Read-only evidence for this task's two explicitly named cluster containers."""

import json
from pathlib import Path
import subprocess
import time
import urllib.request

CONTAINERS = ("sptag-bdc176fc-pd", "sptag-bdc176fc-tikv")


def resources():
    result = {"unix_seconds": time.time(), "containers": {}}
    for name in CONTAINERS:
        identity = subprocess.check_output(
            ["docker", "inspect", "--format", "{{.Id}}", name], text=True).strip()
        directory = Path("/sys/fs/cgroup/system.slice") / f"docker-{identity}.scope"
        result["containers"][name] = {
            field: (directory / field).read_text().strip()
            for field in ("cpu.max", "cpu.stat", "cpuset.cpus.effective", "memory.max",
                          "memory.current", "memory.peak", "memory.events", "io.stat")
        }
    return result


def capture(destination):
    destination.mkdir(parents=True, exist_ok=True)
    evidence = {"resources": resources(), "containers": {}, "pd": {}}
    for name in CONTAINERS:
        # Select only deployment fields; do not dump environment variables or credentials.
        template = """{"id":{{json .Id}},"image":{{json .Config.Image}},
        "image_id":{{json .Image}},"command":{{json .Config.Cmd}},
        "memory":{{json .HostConfig.Memory}},"nano_cpus":{{json .HostConfig.NanoCpus}},
        "cpu_period":{{json .HostConfig.CpuPeriod}},"cpu_quota":{{json .HostConfig.CpuQuota}},
        "cpuset":{{json .HostConfig.CpusetCpus}},"network_mode":{{json .HostConfig.NetworkMode}},
        "mounts":{{json .Mounts}},"state":{{json .State.Status}}}"""
        metadata = json.loads(subprocess.check_output(
            ["docker", "inspect", "--format", template, name], text=True))
        server = "/tikv-server" if name.endswith("tikv") else "/pd-server"
        metadata["version"] = subprocess.check_output(
            ["docker", "exec", name, server, "--version"], text=True, stderr=subprocess.STDOUT)
        evidence["containers"][name] = metadata
    for endpoint in ("version", "health", "stores", "regions", "config"):
        with urllib.request.urlopen(f"http://127.0.0.1:34991/pd/api/v1/{endpoint}", timeout=15) as response:
            evidence["pd"][endpoint] = json.load(response)
    with urllib.request.urlopen("http://127.0.0.1:31381/metrics", timeout=15) as response:
        (destination / "tikv-metrics.txt").write_bytes(response.read())
    (destination / "cluster.json").write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    import sys
    capture(Path(sys.argv[1]))
