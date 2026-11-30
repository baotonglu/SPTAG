#!/usr/bin/env python3
"""Re-run the four failed profiles, three processes each, on fresh identical clusters."""
import importlib.util
import gzip
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.request

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
PREVIOUS = REPO / "evaluation/2026-11-12-sift10m-all-backends"
FROZEN = Path("/datadisk/sptag-backends-bdc176fc/sift10m-all-20261112")
ROOT = FROZEN.parent / "tikv-repair-20261112"
sys.path.insert(0, str(PREVIOUS))
import prepare
import run as runner

spec = importlib.util.spec_from_file_location("repair_owned_cluster", PREVIOUS / "sources/native-cluster.py")
cluster = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cluster)
original_inspect = cluster.inspect
cluster.inspect = lambda names=None: original_inspect(cluster.NAMES if names is None else names)


def save(path, value):
    prepare.save(path, value)


def select(case):
    assert re.fullmatch(r"s(1|32)-r[0-2]-(direct|managed)|regression", case)
    cluster.HERE = HERE / "clusters" / case
    cluster.ROOT = ROOT / "clusters" / case
    cluster.NAMES = tuple(f"sptag-bdc176fc-repair-{case}-{kind}" for kind in ("pd", "tikv"))
    cluster.LABEL = f"bdc176fc-repair-{case}"
    cluster.PD, cluster.PEER, cluster.KV, cluster.STATUS = 35391, 35401, 31761, 31781
    for path in (cluster.HERE / "configs", cluster.HERE / "raw", cluster.ROOT.parent):
        path.mkdir(parents=True, exist_ok=True)
    return cluster


def action(name):
    if name == "create":
        started = time.time()
        deadline = started + 90
        while True:
            try:
                for port in (35391, 35401, 31761, 31781):
                    with socket.socket() as test:
                        test.bind(("127.0.0.1", port))
                break
            except OSError:
                if time.time() >= deadline:
                    raise RuntimeError("Dedicated ports unavailable after bounded 90s; no foreign service modified")
                time.sleep(2)
        save(cluster.HERE / "configs/port-preflight.json",
             dict(started=started, ended=time.time(), all_ports_bind_available=True))
    old = sys.argv
    try:
        sys.argv = [__file__, name]
        cluster.main()
    finally:
        sys.argv = old
    if name == "create":
        reference = PREVIOUS / "clusters/shared1-r0-direct/configs"
        assert (cluster.HERE / "configs/tikv.toml").read_bytes() == (reference / "tikv.toml").read_bytes()
        expected = json.loads((reference / "cluster-identity.json").read_text())
        actual = cluster.owned()
        assert all(row["Config"]["Image"] == previous["image"] and row["Image"] == previous["image_id"]
                   for row, previous in zip(actual, expected))
        assert actual[0]["HostConfig"]["Memory"] == 2 << 30
        assert actual[0]["HostConfig"]["NanoCpus"] == 2000000000
    if name == "start":
        request = urllib.request.Request(
            "http://127.0.0.1:35391/pd/api/v1/config",
            data=json.dumps({"replication.max-replicas": 1,
                             "replication.enable-placement-rules": "false"}).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(request, timeout=15) as response:
            assert response.status == 200
        save(cluster.HERE / "configs/pd-replication.json", cluster.get("config"))


def stop_and_archive():
    rows = cluster.owned()
    capture_error = None
    if any(row["State"]["Running"] for row in rows):
        try:
            with urllib.request.urlopen("http://127.0.0.1:31781/metrics", timeout=15) as response:
                (cluster.HERE / "raw/metrics-final.txt").write_bytes(response.read())
            save(cluster.HERE / "raw/cluster-final.json", cluster.sample())
        except Exception as error:
            capture_error = repr(error)
            save(cluster.HERE / "raw/final-metrics-error.json", dict(error=capture_error))
        finally:
            current = cluster.owned()
            running = [row["Id"] for row in reversed(current) if row["State"]["Running"]]
            if running:
                subprocess.run(["docker", "stop", "-t", "60", *running], check=True)
    assert not any(row["State"]["Running"] for row in cluster.owned())
    for port in (35391, 35401, 31761, 31781):
        with socket.socket() as test:
            assert test.connect_ex(("127.0.0.1", port)) != 0
    save(cluster.HERE / "raw/stopped.json", dict(time=time.time(), ports_closed=True))
    for kind, row in zip(("pd", "tikv"), rows):
        destination = cluster.HERE / "raw" / (kind + ".log.tar.gz")
        # Container logs can be root-only; copy from the verified stopped container.
        with gzip.open(destination, "wb") as target:
            process = subprocess.Popen(
                ["docker", "cp", row["Id"] + ":/data/" + kind + ".log", "-"], stdout=subprocess.PIPE)
            try:
                shutil.copyfileobj(process.stdout, target)
                assert process.wait(timeout=60) == 0
            finally:
                process.stdout.close()
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=10)
    if capture_error:
        raise RuntimeError("Owned containers stopped, but final metrics capture failed: " + capture_error)


def remove_successful_temporary_cluster(label):
    rows = cluster.owned()
    assert not any(row["State"]["Running"] for row in rows)
    assert cluster.ROOT.parent == ROOT / "clusters"
    data = cluster.ROOT / "cluster"
    assert data.is_dir() and not data.is_symlink()
    image = rows[0]["Config"]["Image"]
    command = ["docker", "run", "--rm", "--label", "sptag.run=bdc176fc-repair-cleanup",
               "--network", "none", "--read-only",
               "--user", "0:0", "--cap-drop", "ALL", "--cap-add", "DAC_OVERRIDE",
               "--security-opt", "no-new-privileges", "--memory", str(64 << 20), "--cpus", "0.2",
               "--mount", f"type=bind,src={data},dst=/owned",
               "--entrypoint", "/bin/sh", image, "-c", "rm -rf /owned/pd /owned/tikv"]
    save(cluster.HERE / "raw/temporary-data-cleanup.json", dict(argv=command, ids=[r["Id"] for r in rows]))
    subprocess.run(command, check=True)
    assert not (data / "pd").exists() and not (data / "tikv").exists()
    subprocess.run(["docker", "rm", *[row["Id"] for row in rows]], check=True)
    path = HERE / "raw" / label / "physical-retirement.json"
    record = json.loads(path.read_text())
    record.update(state="complete", stopped_ports_closed=True,
                  temporary_pd_and_tikv_data_deleted=True, containers_removed=True, completed=time.time())
    save(path, record)


def main():
    def interrupted(signum, frame):
        raise KeyboardInterrupt("Terminated; stopping owned benchmark process/cluster")

    signal.signal(signal.SIGTERM, interrupted)
    assert sys.argv[1:] in ([], ["--resume"])
    resume = sys.argv[1:] == ["--resume"]
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    if not resume:
        assert not (HERE / "configs/campaign.json").exists(), "Use --resume only after a pre-query interruption"
        assert not (HERE / "raw/jobs.json").exists()
    template = cluster.inspect(("sptag-bdc176fc-pd", "sptag-bdc176fc-tikv"))
    assert all(row["Config"]["Labels"]["sptag.run"] == "bdc176fc-backends" for row in template)
    for path in (HERE / "raw", HERE / "validation", HERE / "configs", ROOT):
        path.mkdir(parents=True, exist_ok=True)
    if not resume:
        save(HERE / "validation/summary.json", dict(
            complete=False, verified_processes=0, verified_queries=0, verified_answers=0, settings={}))
    prepare.HERE, prepare.ROOT = HERE, ROOT
    runner.HERE, runner.ROOT = HERE, ROOT
    runner.QUERY = FROZEN / "queries-10000.u8bin"
    runner.retire = lambda label, identity, work: save(
        HERE / "raw" / label / "physical-retirement.json",
        dict(state="pending-stop", method="physical deletion of fresh exclusively task-owned cluster",
             identity_hex=identity.hex(), work=work))
    original = {str(FROZEN / f"frozen-tikv-{count}"): runner.tree(FROZEN / f"frozen-tikv-{count}")
                for count in (1, 32)}
    binary = REPO / "Release/postingbackendperf"
    checksum = prepare.sha(binary)
    source = REPO / "AnnService/src/Core/SPANN/TiKVPostingBackend.cpp"
    settings = [dict(name=f"tikv-{mode}-{count}", backend="tikv", mode=mode, tenants=count)
                for count in (1, 32) for mode in ("direct", "managed")]
    completed = set()
    if resume:
        config = json.loads((HERE / "configs/campaign.json").read_text())
        assert config["binary_sha256"] == checksum and config["source_sha256"] == prepare.sha(source)
        assert config["query_sha256"] == prepare.sha(runner.QUERY) and config["settings"] == settings
        assert original == json.loads((HERE / "configs/frozen-inputs-before.json").read_text())
        commands = json.loads((HERE / "raw/commands.json").read_text())
        jobs = json.loads((HERE / "raw/jobs.json").read_text())
        assert all(row["returncode"] == 0 and "error" not in row for row in commands), "Never repeat a failed query profile"
        completed = {row["label"] for row in jobs}
        assert completed == {row["label"] for row in commands}
        subprocess.run([sys.executable, HERE / "verify.py", "--partial"], check=True)
        save(HERE / "configs" / f"resume-{time.time_ns()}.json",
             dict(time=time.time(), already_verified=sorted(completed),
                  controller_sha256=prepare.sha(Path(__file__)),
                  reason="Continue unattempted cases after a pre-query infrastructure interruption"))
    else:
        save(HERE / "configs/frozen-inputs-before.json", original)
        parity = json.loads((PREVIOUS / "validation/answer-parity.json").read_text())
        for row in parity.values():
            row["jobs"] = []
        save(HERE / "validation/answer-parity.json", parity)
        (HERE / "configs/client-source.cpp").write_bytes(source.read_bytes())
        save(HERE / "configs/campaign.json", dict(
            settings=settings, repetitions=3, passes=["warmup", "measured", "warmup", "measured"],
            queries=10000, vectors=10000000, cpus=list(range(16)), top_k=5,
            binary_sha256=checksum, source_sha256=prepare.sha(source),
            original_campaign=str(PREVIOUS), query_sha256=prepare.sha(runner.QUERY),
            environment={k: runner.ENV[k] for k in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS")},
            prefix=runner.PREFIX))
    for repetition in range(3):
        for count in (1, 32):
            modes = ("direct", "managed") if repetition % 2 == 0 else ("managed", "direct")
            for mode in modes:
                assert prepare.sha(binary) == checksum, "Measured binary changed"
                label = f"r{repetition}-tikv-{mode}-{count}"
                if label in completed:
                    continue
                root = FROZEN / f"frozen-tikv-{count}"
                if mode == "managed":
                    root = ROOT / ("node-" + label)
                    prepare.command("clone-" + label, ["cp", "--reflink=auto", "-a",
                                                     FROZEN / f"frozen-tikv-{count}", root])
                    prepare.command("identity-" + label, [sys.executable,
                                    PREVIOUS / "sources/renew_identity.py", root])
                select(f"s{count}-r{repetition}-{mode}")
                action("create")
                succeeded = False
                try:
                    action("start")
                    setting = next(s for s in settings if s["mode"] == mode and s["tenants"] == count)
                    runner.measure(setting, repetition, root, cluster)
                    succeeded = True
                finally:
                    stop_and_archive()
                    if succeeded:
                        remove_successful_temporary_cluster(label)
                subprocess.run([sys.executable, HERE / "verify.py", "--partial"], check=True)
    assert original == {path: runner.tree(Path(path)) for path in original}
    save(HERE / "validation/frozen-inputs-unchanged.json", dict(all_sha256_match=True))
    subprocess.run([sys.executable, HERE / "verify.py"], check=True)
    print("ALL FOUR PROFILES COMPLETE: 12 processes, 24 measured rounds", flush=True)


if __name__ == "__main__":
    main()
