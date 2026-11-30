#!/usr/bin/env python3
"""Serial15-setting campaign; fatal statuses, bounded gates, exact parity, scoped retirement."""
import configparser
import csv
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

from prepare import HERE, ROOT, REPO, ENV, command, save, sha, native_content
from cluster import select

PD = "127.0.0.1:35391"
QUERY = ROOT / "queries-10000.u8bin"
SHARED = REPO / "Release/postingbackendperf"
NATIVE = HERE / "nativebench"
PREFIX = "sptag/sift10m-all-20261112/"


def tree(path):
    return {str(p.relative_to(path)): sha(p) for p in sorted(path.rglob("*")) if p.is_file()}


def compress(source, target):
    with source.open("rb") as incoming, target.open("wb") as file:
        with gzip.GzipFile(filename="", mode="wb", fileobj=file, mtime=0) as out:
            shutil.copyfileobj(incoming, out)


def remove_owned(path):
    assert path.parent == ROOT and path.name.startswith(("node-", "output-"))
    assert not path.is_symlink()
    shutil.rmtree(path)


def checkpoint(root):
    found = list(root.glob("checkpoint-*"))
    assert len(found) == 1
    return found[0]


def native_manifest(name):
    return ROOT / name


def archive_native_manifest(name):
    compress(native_manifest(name), HERE / "inputs" / (name + ".gz"))


def retire(label, identity, work):
    assert len(identity) == 32
    command("retire-" + label, [HERE / "retire", PD, PREFIX, identity.hex(), work], 1800)


def retire_failed_shared(setting, label, root, output):
    if setting["mode"] == "direct":
        identity = (output / "namespace-identity").read_bytes()
        work = 1
    else:
        renewal = json.loads((HERE / "raw" / f"identity-{label}-attempt0.log").read_text())
        identity = bytes.fromhex(renewal["new_identity_hex"])
        works = list(root.glob("work-*"))
        assert len(works) == 1
        work = int(works[0].name.split("-")[1])
    retire(label, identity, work)


def cluster_action(case, action):
    registration = HERE / "clusters" / case / "configs/cluster-identity.json"
    if action == "create" and registration.exists():
        rows = select(case).owned()
        assert not any(row["State"]["Running"] for row in rows)
        expected = json.loads(registration.read_text())
        assert [row["Id"] for row in rows] == [row["id"] for row in expected]
        return
    subprocess.run([sys.executable, HERE / "cluster.py", case, action], check=True)


def archive_lifecycle(case, next_purpose):
    directory = HERE / "clusters" / case / "raw"
    files = {name: json.loads((directory / name).read_text()) for name in (
        "cluster-start.json", "cluster-final.json", "cluster-stopped.json", "stop-container-state.json")}
    assert files["cluster-stopped.json"]["ports_closed"]
    history_path = directory / "lifecycle-history.json"
    history = json.loads(history_path.read_text()) if history_path.exists() else []
    purpose_path = directory / "active-lifecycle-purpose.json"
    purpose = json.loads(purpose_path.read_text())["purpose"] if purpose_path.exists() else "primary-import-and-query"
    if not history or history[-1]["files"] != files:
        history.append(dict(purpose=purpose, files=files, archived=time.time()))
        save(history_path, history)
    first = directory / "primary-lifecycle-before-reopen.json"
    if not first.exists():
        save(first, files)
    save(purpose_path, dict(purpose=next_purpose, before_start=time.time()))


def configure_native(root, backend):
    parser = configparser.ConfigParser()
    parser.optionxform = str
    parser.read(root / "indexloader.ini")
    parser["Base"]["IndexDirectory"] = str(root)
    section = parser["BuildSSDIndex"]
    section.update(TmpDir=str(root), Storage=backend, AsyncMergeInSearch="false",
                   DistributedVersionMap=str(backend == "TIKVIO").lower(), CacheSizeGB="0",
                   UseDirectIO="false", TiKVPDAddresses=PD, TiKVKeyPrefix=PREFIX + "native",
                   UseMultiChunkPosting="false", Recovery="false", ChecksumCheck="false", ChecksumInRead="false")
    assert section["Layers"] == "2" and section["MaxCheck"] == "4096"
    assert section["SearchPostingPageLimit"] == section["PostingPageLimit"] == section["BufferLength"] == "4"
    assert section["MaxID"] == "1000000000" and section["ShareDB"] == "true"
    assert int(parser["Base"]["VectorSize"]) == 10000000
    with (root / "indexloader.ini").open("w") as stream:
        parser.write(stream, space_around_delimiters=False)
    save(HERE / "configs" / (root.name + ".json"), parser._sections)


def native_frozen():
    result = {}
    for backend in ("rocksdb", "fileio"):
        root = ROOT / ("native-" + backend)
        result[backend] = {
            str(p.relative_to(root)): dict(sha256=sha(p), logical_bytes=p.stat().st_size,
                                         allocated_bytes=p.stat().st_blocks * 512)
            for p in sorted(root.rglob("*")) if p.is_file() and
            (p.suffix in (".sst", ".blob", ".bin") or "DeletedIDs" in p.name
             or p.name.startswith("ssdmapping"))}
    return result


def loaded_files(root, output, native):
    if native:
        directories = [("index", root)]
        reference = json.loads((HERE / "raw/r0-rocksdb-direct-1/loaded-files.json").read_text())
        expected = {name.split("/", 1)[1] for name in reference}
    else:
        directories = [(p.name, p) for p in output.glob("index-*")]
        directories += [(p.name, p) for p in root.glob("work-*/index-*")]
    result, configs = {}, {}
    for label, directory in directories:
        for path in directory.rglob("*"):
            if not path.is_file():
                continue
            relative = path.relative_to(directory)
            if path.name == "indexloader.ini":
                configs[label] = path.read_text()
            elif not native or str(relative) in expected:
                result[label + "/" + str(relative)] = sha(path)
    assert result
    return result, configs


def validate_answers(output, count, label):
    digests = [hashlib.sha256() for _ in range(4)]
    sizes = [0] * 4
    native = label.find("native") >= 0
    with (output / "answers.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            p, q, k = (int(row[key]) for key in ("pass", "query", "rank"))
            assert 0 <= p < 4 and 0 <= q < 10000 and 0 <= k < 5
            assert sizes[p] == q * 5 + k
            assert 0 <= int(row["id"]) < 10000000 // count
            tenant = f"tenant-{q % count:03d}"
            if not native:
                assert row["tenant"] == tenant
            digests[p].update(f"{q},{tenant},{k},{row['id']},{row['distance_bits']}\n".encode())
            sizes[p] += 1
    assert sizes == [50000] * 4
    values = [digest.hexdigest() for digest in digests]
    assert len(set(values)) == 1, (label, values)
    parity_path = HERE / "validation/answer-parity.json"
    parity = json.loads(parity_path.read_text()) if parity_path.exists() else {}
    reference = parity.setdefault(str(count), dict(sha256=values[0], jobs=[]))
    assert values[0] == reference["sha256"], f"Exact ordered cross-path/backend parity failed: {label}"
    reference["jobs"].append(label)
    save(parity_path, parity)


def measure(setting, repetition, root, active_cluster=None):
    name = setting["name"]
    label = f"r{repetition}-{name}"
    jobs_path = HERE / "raw/jobs.json"
    if jobs_path.exists() and any(j["label"] == label for j in json.loads(jobs_path.read_text())):
        return
    output = ROOT / ("output-" + label)
    report = HERE / "raw" / label
    report.mkdir()
    native = setting["mode"] == "native"
    argv = [NATIVE, "run", root, QUERY, output, "10000"] if native else [
        SHARED, "run10k", setting["mode"], root, QUERY, output, setting["backend"], PD, PREFIX]
    argv = ["nice", "-n", str(10-os.getpriority(os.PRIO_PROCESS, 0)), "taskset", "-c", "0-15", *map(str, argv)]
    records_path = HERE / "raw/commands.json"
    records = json.loads(records_path.read_text()) if records_path.exists() else []
    record = dict(label=label, argv=argv, start=time.time(), returncode=None)
    records.append(record)
    save(records_path, records)
    print("START", label, flush=True)
    process, previous, ready_at = None, None, None
    quiet, released = 0, False
    try:
        with (report / "client.log").open("x") as log, (report / "server-samples.jsonl").open("x") as samples:
            process = subprocess.Popen(argv, env=ENV, stdout=log, stderr=subprocess.STDOUT)
            deadline = time.time() + 10800
            gate_deadline = time.time() + 7200
            while process.poll() is None:
                now = time.time()
                if now > deadline or (not released and now > gate_deadline):
                    raise TimeoutError("Bounded restore/query timeout")
                if active_cluster:
                    state = active_cluster.sample()
                    state["region_topology"] = [
                        (r["id"], r["epoch"]["conf_ver"], r["epoch"]["version"])
                        for r in active_cluster.get("regions")["regions"]]
                else:
                    state = dict(time=now, background_total=0, topology_sha256="no-active-server",
                                 write_bytes=0, containers={}, region_count=0)
                state.update(restore_ready=(output / "restore-ready").exists(),
                             passes_started=[p for p in range(4) if (output / f"pass-{p}-start").exists()],
                             passes_done=[p for p in range(4) if (output / f"pass-{p}-done").exists()])
                samples.write(json.dumps(state, sort_keys=True) + "\n")
                samples.flush()
                if state["restore_ready"] and not released:
                    if ready_at is None:
                        ready_at = now
                        previous = None
                        gate_deadline = now + 1200
                        deadline = now + 3000
                        runtime = dict(pid=process.pid, cpus=sorted(os.sched_getaffinity(process.pid)),
                                       nice=os.getpriority(os.PRIO_PROCESS, process.pid),
                                       environment={k: ENV[k] for k in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS")})
                        assert runtime["cpus"] == list(range(16)) and runtime["nice"] == 10
                        actual = Path(f"/proc/{process.pid}/environ").read_bytes().split(b"\0")
                        assert all(f"{k}={v}".encode() in actual for k, v in runtime["environment"].items())
                        save(report / "client-runtime.json", runtime)
                    if previous:
                        stable = state["background_total"] == 0 and state["topology_sha256"] == previous["topology_sha256"]
                        stable &= (state["write_bytes"]-previous["write_bytes"])/(state["time"]-previous["time"]) < 8 << 20
                        quiet = quiet+1 if stable else 0
                    needed, minimum = (12, 90) if active_cluster else (4, 0)
                    if quiet >= needed and now-ready_at >= minimum:
                        save(report / "stability-gate.json", dict(quiet_samples=quiet, minimum_samples=needed,
                             minimum_seconds=minimum, restore_ready=ready_at, measurement_go=time.time()))
                        (output / "measurement-go").write_text("go\n")
                        released = True
                previous = state
                time.sleep(5)
            record["returncode"] = process.wait()
            if record["returncode"]:
                raise RuntimeError(f"Client exited {record['returncode']}")
            if re.search(r"^\[[345]\]", (report / "client.log").read_text(), re.M):
                raise RuntimeError("Client warning/error (possibly swallowed transport failure)")
        validate_answers(output, setting["tenants"], label)
        files, configs = loaded_files(root, output, native)
        save(report / "loaded-files.json", files)
        save(report / "loaded-configs.json", configs)
        save(report / "phase-times.json", {p.name: p.stat().st_mtime for p in output.iterdir()
             if p.name in ("restore-ready", "measurement-go") or p.name.startswith("pass-")})
        if active_cluster and not native:
            if setting["mode"] == "direct":
                identity = (output / "namespace-identity").read_bytes()
                work = 1
            else:
                renewal = json.loads((HERE / "raw" / f"identity-{label}-attempt0.log").read_text())
                identity = bytes.fromhex(renewal["new_identity_hex"])
                works = list(root.glob("work-*"))
                assert len(works) == 1
                work = int(works[0].name.split("-")[1])
            retire(label, identity, work)
        jobs = json.loads(jobs_path.read_text()) if jobs_path.exists() else []
        jobs.append(dict(setting, repetition=repetition, label=label))
        save(jobs_path, jobs)
        print("DONE", label, flush=True)
    except BaseException as error:
        record["error"] = repr(error)
        if process and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        record["returncode"] = process.returncode if process else -1
        raise
    finally:
        record["end"] = time.time()
        save(records_path, records)
        if output.exists():
            save(report / "phase-times.json", {p.name: p.stat().st_mtime for p in output.iterdir()
                 if p.name in ("restore-ready", "measurement-go") or p.name.startswith("pass-")})
            for path in output.iterdir():
                if path.is_file():
                    if path.suffix == ".csv":
                        compress(path, report / (path.name + ".gz"))
                    else:
                        shutil.copyfile(path, report / path.name)
    remove_owned(output)
    if setting["mode"] == "managed":
        remove_owned(root)


def run_shared(count, backend, active_cluster=None, modes=None, reuse_frozen=False, repetitions=None):
    source = ROOT / f"source-{count}"
    frozen = ROOT / f"frozen-{backend}-{count}"
    if not reuse_frozen:
        command(f"convert-{backend}-{count}", [SHARED, "convert", source, frozen, backend, PD, PREFIX], 7200)
        compress(frozen / "postings.csv", HERE / f"inputs/postings-{backend}-{count}.csv.gz")
        if backend == "tikv":
            retire(f"import-{count}", (frozen / "namespace-identity").read_bytes(), 0)
            cluster_action(f"shared{count}", "stop")
    else:
        assert frozen.is_dir() and (frozen / "postings.csv").is_file()
        preparations = json.loads((HERE / "raw/preparation-commands.json").read_text())
        assert any(r["label"] == f"convert-{backend}-{count}" and r["returncode"] == 0
                   for r in preparations), "Never reuse an incomplete conversion"
    assert modes is None or set(modes) <= {"direct", "managed"}
    assert repetitions is None or set(repetitions) <= {0, 1, 2}
    if backend != "rocksdb":
        assert (frozen / "postings.csv").read_bytes() == (ROOT / f"frozen-rocksdb-{count}/postings.csv").read_bytes()
    original = tree(frozen)
    for repetition in range(3):
        if repetitions is not None and repetition not in repetitions:
            continue
        order = ["direct", "managed"] if repetition % 2 == 0 else ["managed", "direct"]
        for mode in order:
            if modes is not None and mode not in modes:
                continue
            setting = dict(name=f"{backend}-{mode}-{count}", backend=backend, mode=mode, tenants=count)
            jobs_path = HERE / "raw/jobs.json"
            label = f"r{repetition}-{setting['name']}"
            if jobs_path.exists() and any(j["label"] == label for j in json.loads(jobs_path.read_text())):
                continue
            root = frozen
            if mode == "managed":
                root = ROOT / ("node-" + label)
                command("clone-" + label, ["cp", "--reflink=auto", "-a", frozen, root])
                command("identity-" + label, [sys.executable,
                    HERE / "sources/renew_identity.py", root])
            if backend == "tikv":
                case = f"shared{count}-r{repetition}-{mode}"
                cluster_action(case, "create")
                try:
                    cluster_action(case, "start")
                    try:
                        measure(setting, repetition, root, select(case))
                    except BaseException:
                        try:
                            retire_failed_shared(setting, label, root, ROOT / ("output-" + label))
                        except Exception as cleanup_error:
                            save(HERE / "raw" / label / "scope-retirement-error.json",
                                 dict(error=repr(cleanup_error), time=time.time()))
                        raise
                finally:
                    cluster_action(case, "stop")
            else:
                measure(setting, repetition, root)
    assert original == tree(frozen)
    save(HERE / f"validation/frozen-{backend}-{count}-unchanged.json", original)


def native_prepare():
    rocks, fileio = ROOT / "native-rocksdb", ROOT / "native-fileio"
    clone = ROOT / "native-extraction-clone"
    if not clone.exists():
        clone.mkdir()
        source = ROOT / "source-1"
        for directory in (source / "recovery", checkpoint(source)):
            shutil.copytree(directory, clone / directory.name)
    command("extract-native-private", [REPO / "Release/tenantperf", "clone-private",
                                      clone, rocks, "tenant-000"], 7200)
    configure_native(rocks, "ROCKSDBIO")
    command("convert-native-fileio", [NATIVE, "convert-fileio", rocks, fileio,
                                      native_manifest("postings-native-fileio.csv")], 7200)
    command("verify-native-rocksdb", [HERE / "native-rocksdb-verify", rocks / "rocksdb_0",
                                    native_manifest("postings-native-fileio.csv"),
                                    native_manifest("postings-native-rocksdb.csv")], 7200)
    configure_native(fileio, "FILEIO")
    for name in ("postings-native-rocksdb.csv", "postings-native-fileio.csv"):
        archive_native_manifest(name)
    assert native_manifest("postings-native-rocksdb.csv").read_bytes() == native_manifest("postings-native-fileio.csv").read_bytes()
    with native_manifest("postings-native-rocksdb.csv").open() as stream:
        native = {int(r["key"]): (int(r["bytes"]), int(r["fnv64"])) for r in csv.DictReader(stream)}
    with (ROOT / "frozen-rocksdb-1/postings.csv").open() as stream:
        shared = {int(r["key"]): (int(r["bytes"]), int(r["fnv1a64"])) for r in csv.DictReader(stream)}
    assert native == shared
    save(HERE / "validation/native-shared-logical-parity.json", dict(postings=len(native),
         bytes=sum(v[0] for v in native.values()), exact=True))


def main():
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    assert (HERE / "configs/preparation-complete.json").exists(), "Do not overlap truth/build work with measurement"
    if not QUERY.exists():
        shutil.copyfile(HERE / "inputs/queries-10000.u8bin", QUERY)
    assert sha(QUERY) == sha(HERE / "inputs/queries-10000.u8bin")
    binaries = json.loads((HERE / "configs/binaries.json").read_text())
    assert all(sha(Path(path)) == checksum for path, checksum in binaries.items()), "Measured binary changed"
    subprocess.run(["bash", "-c", "date -u; uname -a; lscpu; free -b; df -B1 /datadisk; findmnt /datadisk"],
                   stdout=(HERE / "raw/host.txt").open("w"), check=True)
    settings = [dict(name=f"native-{backend}-1", backend=backend, mode="native", tenants=1)
                for backend in ("rocksdb", "fileio", "tikv")]
    settings += [dict(name=f"{b}-{m}-{n}", backend=b, mode=m, tenants=n)
                 for n in (1, 32) for b in ("rocksdb", "fileio", "tikv") for m in ("direct", "managed")]
    save(HERE / "configs/campaign.json", dict(settings=settings, queries=10000, total_vectors=10000000,
         threads=16, top_k=5, repetitions=3, passes=["warmup", "measured", "warmup", "measured"],
         query=str(QUERY), query_sha256=sha(QUERY),
         environment={k: ENV[k] for k in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS")},
         cpu=list(range(16)), nice=10, root=str(ROOT), namespace_prefix=PREFIX,
         schedule="serial; local shared1/shared32; native local; fresh TiKV cluster per shared queryprocess,conversionlayout,and native fixture"))
    original = {str(ROOT / f"source-{n}"): tree(ROOT / f"source-{n}") for n in (1, 32)}
    save(HERE / "configs/frozen-source-sha256.json", original)
    from capture_rpc import start_time
    observer_stop = HERE / "raw" / f"rpc-observer-stop-{os.getpid()}-{start_time(os.getpid())}"
    observer_log = (HERE / "rpc-observer-runner.log").open("a")
    observer = subprocess.Popen([sys.executable, HERE / "capture_rpc.py", str(os.getpid())],
                                env=ENV, stdout=observer_log, stderr=subprocess.STDOUT)
    stage_failures = []
    try:
        for count in (1, 32):
            for backend in ("rocksdb", "fileio"):
                run_shared(count, backend)
        native_prepare()
        before_native = native_frozen()
        save(HERE / "configs/native-pre-query-frozen.json", before_native)
        for repetition in range(3):
            for backend in (("rocksdb", "fileio") if repetition % 2 == 0 else ("fileio", "rocksdb")):
                measure(dict(name=f"native-{backend}-1", backend=backend, mode="native", tenants=1),
                        repetition, ROOT / ("native-" + backend))
        after_native = native_frozen()
        save(HERE / "validation/native-post-query-frozen.json", after_native)
        assert native_content(before_native) == native_content(after_native), \
            "Native graph/postings/mapping/blockpool bytes or logical sizes changed"
        command("verify-native-rocksdb-after", [HERE / "native-rocksdb-verify",
                                               ROOT / "native-rocksdb/rocksdb_0",
                                               native_manifest("postings-native-fileio.csv"),
                                               native_manifest("postings-native-rocksdb-after.csv")], 7200)
        archive_native_manifest("postings-native-rocksdb-after.csv")
        assert sha(native_manifest("postings-native-rocksdb-after.csv")) == sha(native_manifest("postings-native-rocksdb.csv"))
        for count in (1, 32):
            case = f"shared{count}"
            try:
                cluster_action(case, "create")
                try:
                    cluster_action(case, "start")
                    run_shared(count, "tikv", select(case))
                finally:
                    if any(row["State"]["Running"] for row in select(case).owned()):
                        cluster_action(case, "stop")
            except Exception as error:
                stage_failures.append(dict(stage=case, error=repr(error), time=time.time()))
                save(HERE / "raw/stage-failures.json", stage_failures)
                print("FAILED", case, repr(error), flush=True)
        native_created = False
        try:
            cluster_action("native", "create")
            native_created = True
            cluster_action("native", "start")
            target = ROOT / "native-tikv"
            target.mkdir()
            for p in (ROOT / "native-rocksdb").iterdir():
                if p.is_file():
                    shutil.copyfile(p, target / p.name)
                elif p.name == "HeadIndex":
                    shutil.copytree(p, target / p.name)
            configure_native(target, "TIKVIO")
            command("import-native-tikv", [NATIVE, "import-tikv", ROOT / "native-rocksdb/rocksdb_0", PD,
                                         PREFIX + "native", native_manifest("postings-native-tikv.csv")], 7200)
            command("import-native-distributed-versions", [NATIVE, "import-versions", ROOT / "native-rocksdb",
                    PD, PREFIX + "native", native_manifest("native-versions.csv")], 7200)
            for name in ("postings-native-tikv.csv", "native-versions.csv"):
                archive_native_manifest(name)
            assert native_manifest("postings-native-tikv.csv").read_bytes() == native_manifest("postings-native-rocksdb.csv").read_bytes()
            for repetition in range(3):
                measure(dict(name="native-tikv-1", backend="tikv", mode="native", tenants=1),
                        repetition, target, select("native"))
            command("verify-native-tikv-after", [NATIVE, "verify-tikv", ROOT / "native-rocksdb/rocksdb_0", PD,
                    PREFIX + "native", native_manifest("postings-native-tikv-after.csv")], 7200)
            archive_native_manifest("postings-native-tikv-after.csv")
            assert sha(native_manifest("postings-native-tikv-after.csv")) == sha(native_manifest("postings-native-tikv.csv"))
            command("verify-native-distributed-versions-after", [NATIVE, "verify-versions", ROOT / "native-rocksdb",
                    PD, PREFIX + "native", native_manifest("native-versions-after.csv")], 7200)
            archive_native_manifest("native-versions-after.csv")
            assert sha(native_manifest("native-versions.csv")) == sha(native_manifest("native-versions-after.csv"))
        except Exception as error:
            stage_failures.append(dict(stage="native-tikv", error=repr(error), time=time.time()))
            save(HERE / "raw/stage-failures.json", stage_failures)
            print("FAILED native-tikv", repr(error), flush=True)
        finally:
            if native_created:
                cluster_action("native", "stop")
        assert original == {path: tree(Path(path)) for path in original}
        save(HERE / "validation/source-unchanged.json", dict(all_sha256_match=True))
        if stage_failures:
            raise RuntimeError(f"Independent TiKV stages attempted; {len(stage_failures)} failed; no complete15-setting claim")
    finally:
        observer_stop.write_text(str(time.time()) + "\n")
        try:
            observer.wait(timeout=15)
        except subprocess.TimeoutExpired:
            observer.terminate()
            observer.wait(timeout=10)
        observer_log.close()
        records = json.loads((HERE / "raw/commands.json").read_text()) if (HERE / "raw/commands.json").exists() else []
        save(HERE / "failure-accounting.json", dict(expected_processes=45,
             complete_processes=sum(r["returncode"] == 0 and "error" not in r for r in records),
             failed_processes=[r for r in records if r["returncode"] != 0 or "error" in r],
             stage_failures=stage_failures,
             preparation_failures=[r for r in json.loads((HERE / "raw/preparation-commands.json").read_text()) if r["returncode"]],
             status_policy="Every search status fatal, every worker exception rethrown, native warnings fatal; no automatic query reruns"))


if __name__ == "__main__":
    main()
