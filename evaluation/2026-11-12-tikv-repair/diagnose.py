#!/usr/bin/env python3
"""Reproduce the unchanged 50ms read budget on a retained, task-owned 10M fixture."""
import hashlib
import gzip
import json
import os
from pathlib import Path
import subprocess
import shutil
import socket
import sys
import time
import urllib.request

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
ROOT = Path("/datadisk/sptag-backends-bdc176fc/sift10m-all-20261112")
NAMES = ["sptag-bdc176fc-10m-shared1-r0-direct-pd",
         "sptag-bdc176fc-10m-shared1-r0-direct-tikv"]
LABEL = "bdc176fc-10m-shared1-r0-direct"


def get(url):
    with urllib.request.urlopen(url, timeout=10) as response:
        return response.read()


def inspect():
    rows = json.loads(subprocess.check_output(["docker", "inspect", *NAMES]))
    assert all(row["Config"]["Labels"]["sptag.run"] == LABEL for row in rows)
    return rows


def main():
    label = sys.argv[1]
    output = ROOT.parent / ("tikv-repair-" + label)
    report = HERE / label
    assert not output.exists() and not report.exists()
    report.mkdir()
    binary = Path(sys.argv[2]).resolve() if len(sys.argv) > 2 else REPO / "Release/postingbackendperf"
    source = (binary.parent / (binary.name + "-source.cpp") if len(sys.argv) > 2 else
              REPO / "AnnService/src/Core/SPANN/TiKVPostingBackend.cpp")
    (report / "client-source.cpp").write_bytes(source.read_bytes())
    argv = ["nice", "-n", str(10-os.getpriority(os.PRIO_PROCESS, 0)),
            "taskset", "-c", "0-15", str(binary), "run10k", "direct",
            str(ROOT / "frozen-tikv-1"), str(ROOT / "queries-10000.u8bin"), str(output),
            "tikv", "127.0.0.1:35391", "sptag/sift10m-all-20261112/"]
    metadata = dict(argv=argv, binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                    started=time.time(), source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
                    read_only_retained_probe=len(sys.argv) > 2)
    (report / "command.json").write_text(json.dumps(metadata, indent=2))
    rows = inspect()
    assert not any(row["State"]["Running"] for row in rows)
    (report / "containers-before.json").write_text(json.dumps(rows, indent=2))
    process = None
    try:
        subprocess.run(["docker", "start", NAMES[0]], check=True)
        deadline = time.time() + 120
        while True:
            try:
                health = json.loads(get("http://127.0.0.1:35391/health"))
                if isinstance(health, dict) and health.get("health") in (True, "true"):
                    break
            except Exception:
                pass
            assert time.time() < deadline, "Owned PD did not become healthy"
            time.sleep(2)
        subprocess.run(["docker", "start", NAMES[1]], check=True)
        while True:
            try:
                stores = json.loads(get("http://127.0.0.1:35391/pd/api/v1/stores"))
                if any(row["store"]["state_name"] == "Up" for row in stores["stores"]):
                    get("http://127.0.0.1:31781/metrics")
                    break
            except Exception:
                pass
            assert time.time() < deadline, "Owned TiKV did not become ready"
            time.sleep(2)
        env = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1")
        if len(sys.argv) > 2:
            identity = Path(sys.argv[3]).resolve()
            assert identity.is_file() and identity.stat().st_size == 32
            env["SPTAG_RETAINED_PROBE_IDENTITY"] = str(identity)
            metadata["retained_identity_path"] = str(identity)
        with (report / "client.log").open("x") as log:
            process = subprocess.Popen(argv, env=env, stdout=log, stderr=subprocess.STDOUT)
            deadline = time.time() + 7200
            ready = None
            previous = None
            quiet = 0
            while process.poll() is None:
                assert time.time() < deadline, "Bounded restore/query timeout"
                if (output / "restore-ready").exists() and ready is None:
                    ready = time.time()
                    print("Restore ready; waiting for quiet server and topology", flush=True)
                if ready is not None and not (output / "measurement-go").exists():
                    metrics = get("http://127.0.0.1:31781/metrics").decode()
                    topology = get("http://127.0.0.1:35391/pd/api/v1/regions")
                    regions = json.loads(topology)["regions"]
                    current = sorted((r["id"], r["epoch"]["conf_ver"], r["epoch"]["version"])
                                     for r in regions)
                    background = 0.0
                    for line in metrics.splitlines():
                        if line.startswith(("tikv_engine_num_files_at_level", "#")):
                            continue
                        if any(name in line for name in
                               ("num_running_compactions", "num_running_flushes",
                                "estimate_pending_compaction_bytes", "num_immutable_mem_table")):
                            background += float(line.rsplit(" ", 1)[1])
                    quiet = quiet + 1 if current == previous and background == 0 else 0
                    previous = current
                    if quiet >= 12 and time.time() - ready >= 90:
                        (report / "metrics-before.txt").write_text(metrics)
                        (report / "regions-before.json").write_bytes(topology)
                        (output / "measurement-go").write_text("restore excluded; topology/background gate\n")
                        print("Released queries under original 50ms budget", flush=True)
                time.sleep(5)
        metadata.update(returncode=process.returncode, ended=time.time(), output=str(output))
        for path in output.iterdir():
            if path.is_file():
                if path.suffix == ".csv":
                    with path.open("rb") as incoming, gzip.open(report / (path.name + ".gz"), "wb") as target:
                        shutil.copyfileobj(incoming, target)
                else:
                    shutil.copyfile(path, report / path.name)
        metadata["removed_task_created_local_copies"] = []
        for path in output.iterdir():
            if path.is_dir() and (path.name in ("direct-state", "direct-postings") or path.name.startswith("index-")):
                assert path.parent == output and not path.is_symlink()
                metadata["removed_task_created_local_copies"].append(str(path))
                shutil.rmtree(path)
        (report / "command.json").write_text(json.dumps(metadata, indent=2))
        (report / "metrics-after.txt").write_bytes(get("http://127.0.0.1:31781/metrics"))
        print(json.dumps(metadata), flush=True)
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        inspect()
        subprocess.run(["docker", "stop", "--timeout", "60", NAMES[1], NAMES[0]], check=True)
        rows = inspect()
        assert not any(row["State"]["Running"] for row in rows)
        for port in (35391, 35401, 31761, 31781):
            with socket.socket() as test:
                assert test.connect_ex(("127.0.0.1", port)) != 0
        (report / "containers-after.json").write_text(json.dumps(rows, indent=2))


if __name__ == "__main__":
    main()
