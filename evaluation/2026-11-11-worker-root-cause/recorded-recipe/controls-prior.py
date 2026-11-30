import contextlib
import csv
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import time

HERE = Path(__file__).resolve().parent
OLD = HERE.parent / "bt-comments-20261111"
PRIOR = HERE.parent / "serving-multitenant-20261110"
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(PRIOR / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
           TENANT_PERF_RESIDENT_BYTES="0", TENANT_PERF_TRACE=str(PRIOR / "input/query-trace.i32"))
BIN_PREFIX = ""


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n")


@contextlib.contextmanager
def server(name, workers, cpus):
    directory = HERE / "servers" / name
    directory.mkdir(parents=True)
    with socket.socket() as reserve:
        reserve.bind(("127.0.0.1", 0))
        port = reserve.getsockname()[1]
    config = directory / "server.ini"
    config.write_text(f"[Service]\nListenAddr=127.0.0.1\nListenPort={port}\nThreadNumber={workers}\n"
                      f"SocketThreadNumber=2\n[MultiTenant]\nRoot={HERE / 'node'}\nMaxTenants=128\n"
                      "MaxResidentTenants=1\nCacheBytes=3221225472\nMaxResidentBytes=0\n"
                      "[QueryConfig]\nDefaultMaxResultNumber=5\n")
    env = dict(ENV, RPC_PROFILE_CSV=str(directory / "profile.csv"))
    command = ["nice", "-n", "10", "taskset", "-c", cpus,
               str(HERE / f"bin/{BIN_PREFIX}server"), "-m", "socket", "-c", str(config)]
    with (directory / "stdout.log").open("w") as log:
        process = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"server failed: {directory}")
                rows = [line.split() for line in Path("/proc/net/tcp").read_text().splitlines()[1:]]
                if any(row[3] == "0A" and int(row[1].split(":")[1], 16) == port for row in rows):
                    break
                time.sleep(.1)
            else:
                raise RuntimeError("Server startup timeout")
            yield f"127.0.0.1:{port}"
        finally:
            if process.poll() is None:
                time.sleep(1)
                process.terminate()
                try:
                    process.wait(timeout=90)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            save(directory / "record.json", dict(command=command, pid=process.pid, returncode=process.returncode,
                                                 workers=workers, cpus=cpus))
            if process.returncode:
                raise RuntimeError(f"server shutdown failed: {directory}")


def query(name, endpoint, cpus, mode, seconds=8, warmup=5):
    directory = HERE / "jobs" / name
    directory.mkdir(parents=True)
    env = dict(ENV, RPC_PROFILE_CSV=str(directory / "profile.csv"),
               TENANT_PERF_RAW=str(directory / "requests.csv"))
    command = ["nice", "-n", "10", "taskset", "-c", cpus, str(HERE / f"bin/{BIN_PREFIX}driver"),
               "query", mode, str(endpoint), str(PRIOR / "input/query.public.10K.u8bin"),
               str(directory / "results.csv"), "1", "1", str(seconds), str(warmup), "uniform", "only"]
    started = time.monotonic()
    with (directory / "stdout.log").open("w") as log:
        p = subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=300)
    save(directory / "record.json", dict(command=command, returncode=p.returncode,
                                        wall_s=time.monotonic() - started, cpus=cpus))
    if p.returncode:
        raise RuntimeError(f"{name}: {(directory / 'stdout.log').read_text()[-3000:]}")
    result = [r for r in csv.reader((directory / "results.csv").open()) if r[:2] == ["query", "all"]][-1]
    assert int(result[5]) == 0
    print(name, "QPS", result[6], "p50", result[7], flush=True)


def main():
    if not (HERE / "node").exists():
        subprocess.run(["cp", "-a", "--reflink=auto", OLD / "node", HERE / "node"], check=True)
    cases = [("inproc-wide", 0, "0-15"), ("rpc1-wide", 1, "0-15"),
             ("rpc16-wide", 16, "0-15"), ("inproc-cpu2", 0, "2"),
             ("rpc1-cpu2", 1, "2"), ("rpc16-cpu2", 16, "2"),
             ("rpc1-l3", 1, "0-7"), ("rpc16-l3", 16, "0-7")]
    save(HERE / "method.json", dict(cases=cases, repetitions=3, warmup_s=5, measurement_s=8,
         binaries={name: hashlib.sha256((HERE / "bin" / name).read_bytes()).hexdigest()
                   for name in ("server", "driver")},
         source_changes="Prior diagnostic timestamps plus removal of unsafe endpoint debug logging in copied Connection.cpp"))
    for repeat in range(1, 4):
        order = cases[repeat - 1:] + cases[:repeat - 1]
        for label, workers, cpus in order:
            name = f"{label}-r{repeat}-v2"
            done = HERE / "jobs" / name / "record.json"
            if done.exists() and json.loads(done.read_text())["returncode"] == 0:
                if not workers or json.loads((HERE / "servers" / name / "record.json").read_text())["returncode"] == 0:
                    continue
                raise RuntimeError(f"Previous server failed: {name}")
            if workers:
                with server(name, workers, cpus) as endpoint:
                    query(name, endpoint, cpus, "client")
            else:
                query(name, HERE / "node", cpus, "tenant")
    save(HERE / "complete.json", dict(windows=len(cases) * 3))


if __name__ == "__main__":
    main()
