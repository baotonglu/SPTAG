import contextlib
import csv
import hashlib
import json
import os
import shutil
import socket
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = Path("/home/baotonglu/SPTAG")
PRIOR = HERE.parent / "serving-multitenant-20261110"
ENV = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(PRIOR / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
           TENANT_PERF_RESIDENT_BYTES="0", TENANT_PERF_TRACE=str(PRIOR / "input/query-trace.i32"))


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n")


def run(name, args, env=None, timeout=600):
    directory = HERE / "jobs" / name
    command = ["nice", "-n", "10", "taskset", "-c", "0-15", *map(str, args)]
    if (directory / "record.json").exists():
        record = json.loads((directory / "record.json").read_text())
        assert record["returncode"] == 0 and record["command"] == command
        return
    directory.mkdir(parents=True, exist_ok=False)
    started = time.monotonic()
    with (directory / "stdout.log").open("xb") as log:
        p = subprocess.run(command, env=env or ENV, stdout=log, stderr=subprocess.STDOUT, timeout=timeout)
    save(directory / "record.json", dict(command=command, returncode=p.returncode,
         wall_s=time.monotonic() - started, profile=(env or ENV).get("RPC_PROFILE_CSV")))
    if p.returncode:
        raise RuntimeError(f"{name}: {(directory / 'stdout.log').read_text()[-3000:]}")
    print(name, round(time.monotonic() - started, 2), "s", flush=True)


@contextlib.contextmanager
def server(name, workers):
    directory = HERE / "servers" / name
    directory.mkdir(parents=True, exist_ok=False)
    with socket.socket() as reserve:
        reserve.bind(("127.0.0.1", 0))
        port = reserve.getsockname()[1]
    config = directory / "server.ini"
    config.write_text(f"[Service]\nListenAddr=127.0.0.1\nListenPort={port}\nThreadNumber={workers}\n"
                      f"SocketThreadNumber=2\n[MultiTenant]\nRoot={HERE / 'node'}\nMaxTenants=128\n"
                      "MaxResidentTenants=1\nCacheBytes=3221225472\nMaxResidentBytes=0\n"
                      "[QueryConfig]\nDefaultMaxResultNumber=5\n")
    env = dict(ENV, RPC_PROFILE_CSV=str(directory / "profile.csv"))
    command = ["nice", "-n", "10", "taskset", "-c", "0-15",
               str(HERE / "bin/server"), "-m", "socket", "-c", str(config)]
    with (directory / "stdout.log").open("xb") as log:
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
                # Let the client's asynchronous disconnect finish before server shutdown.
                time.sleep(1)
                process.terminate()
                try:
                    process.wait(timeout=90)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            save(directory / "record.json", dict(command=command, pid=process.pid, returncode=process.returncode,
                                                 workers=workers, profile=str(directory / "profile.csv")))
            assert process.returncode == 0


def query(name, mode, root, threads, seconds=10, warmup=5):
    directory = HERE / "jobs" / name
    env = dict(ENV, RPC_PROFILE_CSV=str(directory / "profile.csv"),
               TENANT_PERF_RAW=str(directory / "requests.csv"))
    run(name, [HERE / "bin/driver", "query", mode, root, PRIOR / "input/query.public.10K.u8bin",
               directory / "results.csv", 1, threads, seconds, warmup, "uniform", "only"], env)


def main():
    (HERE / "bin").mkdir(exist_ok=True)
    flags = ["g++", "-std=c++20", "-O3", "-DNDEBUG", "-fopenmp", "-fno-omit-frame-pointer",
             "-DTBB", "-DROCKSDB", "-DNUMA", "-I", str(REPO / "AnnService"), "-I", str(REPO / "Wrappers")]
    libs = ["-L", str(REPO / "Release"), "-lSPTAGLibStatic", "-lDistanceUtils", "-lrocksdb", "-lzstd",
            "-lboost_system", "-lboost_thread", "-lboost_serialization", "-lboost_wserialization",
            "-lboost_regex", "-lboost_filesystem", "-ltbb", "-lnuma", "-ldl", "-pthread", "-lrt", "-lm"]
    sockets = sorted((REPO / "AnnService/src/Socket").glob("*.cpp"))
    services = [p for p in sorted((REPO / "AnnService/src/Server").glob("*.cpp")) if p.name != "SearchService.cpp"]
    run("build-server", [*flags, HERE / "source/SearchService.cpp", *services, *sockets,
                         "-o", HERE / "bin/server", *libs])
    run("build-driver", [*flags, "-DTENANT_BENCH_CURRENT", "-DTENANT_BENCH_CLIENT",
                         HERE / "source/tenant_perf.cpp", HERE / "source/ClientInterface.cpp", *sockets,
                         "-o", HERE / "bin/driver", *libs])
    run("copy-fixture", ["cp", "-a", "--reflink=auto", PRIOR / "client-node", HERE / "node"])
    if not (HERE / "servers/smoke/record.json").exists():
        with server("smoke", 16) as endpoint:
            query("smoke", "client", endpoint, 1, .3, .1)
    selected = {}
    for repeat in range(1, 4):
        cases = [("inproc-c1", 1, 0), ("cpp-c1-w16", 1, 16), ("cpp-c1-w1", 1, 1),
                 ("inproc-c16", 16, 0), ("cpp-c16-w16", 16, 16)]
        cases = cases[repeat - 1:] + cases[:repeat - 1]
        for label, threads, workers in cases:
            name = f"{label}-r{repeat}"
            base = name
            previous = HERE / "jobs" / name / "record.json"
            previous_server = HERE / "servers" / name / "record.json"
            if previous.exists() and json.loads(previous.read_text())["returncode"] == 0:
                if not workers or previous_server.exists() and json.loads(previous_server.read_text())["returncode"] == 0:
                    selected[base] = name
                    continue
                name += "-retry1"
            if workers:
                with server(name, workers) as endpoint:
                    query(name, "client", endpoint, threads)
            else:
                query(name, "tenant", HERE / "node", threads)
            selected[base] = name
            save(HERE / "selected-runs.json", selected)
    save(HERE / "complete.json", dict(windows=15, warmup_s=5, measured_s=10, repetitions=3,
         workers="C1 inproc / C1 RPC workers16 / C1 RPC workers1 / C16 inproc / C16 RPC workers16",
         timing="CLOCK_MONOTONIC ns across processes; thread CPU clocks; phase1 only",
         isolated_source=True, production_changes=False,
         binary_sha256={p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in (HERE / "bin").iterdir()}))
    save(HERE / "selected-runs.json", selected)


if __name__ == "__main__":
    main()
