#!/usr/bin/env python3
"""
Strict single-tenant SIFT1M native-vs-managed comparison:
- Native SPANN: pure upstream 62deacc6 (users/qiazh/pre-merge-tikv-bugfix, MULTITENANT=OFF)
- Managed SPANN: rebased PR #475 7b2d5aa1 (feature/single-node-multitenant-spann, MULTITENANT=ON)
Covers RocksDB, FILEIO, and live Docker TiKV (distributed TiKVVersionMap, zero local cache),
3 fresh-process repeats per backend, alternating order, 16 workers, 5s warmup + 15s measured window,
plus separate 10,000-query accuracy & 50,000 ordered Top-5 row equality verification.
"""

import configparser
import contextlib
import csv
import hashlib
import json
import os
import re
import shutil
import socket
import statistics
import subprocess
import time
import urllib.request
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
SESSION_FILES = Path("/home/baotonglu/.copilot/session-state/bdc176fc-dad0-4047-b20e-44617f35d16f/files")
CANDIDATE_DIR = SESSION_FILES / "pr-475-clean"
TIKV_EXP = SESSION_FILES / "tikv-rebased-exp1"

NATIVE_BIN = HERE / "nativebench_62deacc6"
CANDIDATE_BIN = CANDIDATE_DIR / "Release/tenantperf"
PREPARE_BIN = CANDIDATE_DIR / "Release/postingbackendperf"
NATIVE_IMPORT_BIN = TIKV_EXP / "native_import"

NVME = Path("/datadisk/sptag-backends-bdc176fc")
WORK_BASE = NVME / "st-62deacc6-work"
NATIVE_SEEDS = NVME / "native-1m-20261112"
SHARED_SEEDS = NVME / "matched-postings-20261111"
TIKV_SEED = TIKV_EXP / "seeds/equal1"

ARCHIVED = Path("/home/baotonglu/SPTAG/evaluation/2026-11-12-native-spann-10k")
QUERY = ARCHIVED / "inputs/queries-10000.u8bin"
VECTORS = SESSION_FILES / "serving-multitenant-20261110/input/sift-first-4m.u8bin"
TRUTH = ARCHIVED / "inputs/truth-1.npz"

IMAGES = (
    "pingcap/pd@sha256:2a79836fcfe4948103b9eed9f69cc664208c3e6d5bae5e12d0c01e29c3d1598e",
    "pingcap/tikv@sha256:b6893e84e1914cff9fd262daac479ab24ef07ad99b15fd2b33457d02cb9ee38a",
)


def sha256_file(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def check_free_space():
    free = shutil.disk_usage(NVME).free
    if free < (20 << 30):
        raise RuntimeError(f"NVMe free space below 20 GiB safety gate: {free}")


def clone_dir(src: Path, dst: Path):
    check_free_space()
    assert src.is_dir() and not dst.exists(), f"Bad clone {src} -> {dst}"
    dst.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["cp", "-aL", "--reflink=auto", "--sparse=always", str(src) + "/.", str(dst)], check=True)


def remove_owned(dst: Path):
    resolved = dst.resolve()
    assert resolved.is_relative_to(WORK_BASE.resolve()) and resolved != WORK_BASE.resolve()
    shutil.rmtree(resolved, ignore_errors=True)


def configure_native(root: Path, original: Path, pd: str, prefix: str):
    parser = configparser.ConfigParser()
    parser.optionxform = str
    parser.read(root / "indexloader.ini")
    for section in parser.sections():
        for key, value in list(parser[section].items()):
            if value.startswith(str(original)):
                parser[section][key] = str(root) + value[len(str(original)):]
    parser["Base"]["IndexDirectory"] = str(root)
    parser["BuildSSDIndex"]["TmpDir"] = str(root)
    parser["BuildSSDIndex"]["TiKVPDAddresses"] = pd
    parser["BuildSSDIndex"]["TiKVKeyPrefix"] = prefix
    assert parser["BuildSSDIndex"]["Layers"] == "2"
    assert parser["BuildSSDIndex"]["MaxCheck"] == "4096"
    assert parser["BuildSSDIndex"]["AsyncMergeInSearch"].lower() == "false"
    with (root / "indexloader.ini").open("w") as stream:
        parser.write(stream, space_around_delimiters=False)


def verify_accuracy(csv_path: Path):
    result = {}
    with csv_path.open() as stream:
        for row in csv.DictReader(stream):
            query, rank, vid = int(row["query"]), int(row["rank"]), int(row["id"])
            distance = float(row["distance"])
            assert 0 <= query < 10000 and 0 <= rank < 5 and 0 <= vid < 1000000
            assert 0 <= distance < float("inf") and (query, rank) not in result
            result[query, rank] = (vid, distance)
    assert len(result) == 50000
    queries = np.memmap(QUERY, dtype=np.uint8, mode="r", offset=8, shape=(10000, 128))
    vectors = np.memmap(VECTORS, dtype=np.uint8, mode="r", offset=8, shape=(4000000, 128))
    with np.load(TRUTH) as ground:
        truth_ids, truth_distances = ground["ids"].copy(), ground["distances"].copy()
    strict, tie_aware = 0, 0
    for q in range(10000):
        found = [result[q, r] for r in range(5)]
        assert len({vid for vid, _ in found}) == 5
        assert all(found[r][1] <= found[r + 1][1] for r in range(4))
        strict += len({vid for vid, _ in found} & set(truth_ids[q].tolist()))
        tie_aware += sum(dist <= truth_distances[q, 4] for _, dist in found)
        for vid, dist in found:
            delta = vectors[vid].astype(np.int32) - queries[q].astype(np.int32)
            assert int(np.dot(delta, delta)) == dist
    return result, {
        "queries": 10000,
        "exact_distance_rows": 50000,
        "strict_id_recall": strict / 50000.0,
        "tie_aware_recall": tie_aware / 50000.0,
    }


def verify_tikv_dist_vmap(log_path: Path):
    actual = set()
    local_vmap = False
    with log_path.open(errors="replace") as f:
        for line in f:
            if "Using local in-memory VersionMap" in line:
                local_vmap = True
            m = re.search(r"loaded per-VID metadata layer=(\d+) count=(\d+)", line)
            if m:
                actual.add((int(m.group(1)), int(m.group(2))))
            assert "mutation outcome unknown" not in line, line
    expected = {(0, 1000000), (1, 1000000)}
    assert not local_vmap and expected <= actual, f"Expected dist vmap {expected}, got local={local_vmap}, actual={actual}"


def run_cmd(label: str, args, out_dir: Path, env: dict, timeout=1800) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    log_path = out_dir / f"{label}.log"
    t0 = time.monotonic()
    with log_path.open("w") as f:
        proc = subprocess.run(["nice", "-n", "10", *map(str, args)], stdout=f, stderr=subprocess.STDOUT, env=env, timeout=timeout)
    elapsed = time.monotonic() - t0
    if proc.returncode != 0:
        raise RuntimeError(f"{label} failed with exit {proc.returncode} after {elapsed:.1f}s: see {log_path}")
    return log_path


@contextlib.contextmanager
def owned_tikv_cluster(repeat: int):
    check_free_space()
    cluster_dir = WORK_BASE / f"tikv-cluster-r{repeat}"
    cluster_dir.mkdir(parents=True, mode=0o700)
    for k in ("pd", "tikv"):
        (cluster_dir / k).mkdir()

    ports = []
    with contextlib.ExitStack() as stack:
        for _ in range(4):
            s = stack.enter_context(socket.socket())
            s.bind(("127.0.0.1", 0))
            ports.append(s.getsockname()[1])
    pd_port, peer_port, kv_port, status_port = ports

    label = f"st-62deacc6-r{repeat}"
    names = (f"{label}-pd", f"{label}-tikv")
    pd_cfg = cluster_dir / "pd.toml"
    pd_cfg.write_text("[replication]\nmax-replicas = 1\nenable-placement-rules = false\n")
    tikv_cfg = cluster_dir / "tikv.toml"
    tikv_cfg.write_text(
        'memory-usage-limit = "8GB"\n[server]\ngrpc-concurrency = 8\ngrpc-memory-pool-quota = "1GB"\n'
        '[raftstore]\napply-pool-size = 2\nstore-pool-size = 2\n[rocksdb]\nmax-background-jobs = 4\n'
        '[storage]\nreserve-space = "1GB"\n[storage.block-cache]\ncapacity = "3GB"\n'
        '[coprocessor]\nregion-max-size = "64MB"\nregion-split-size = "48MB"\n'
    )

    common = ["docker", "create", "--network", "host", "--label", f"sptag.run={label}"]
    cmds = [
        [*common, "--name", names[0], "--cpus", "2", "--memory", str(2 << 30),
         "-v", f"{cluster_dir / 'pd'}:/data", "-v", f"{pd_cfg}:/pd.toml:ro",
         IMAGES[0], f"--name={names[0]}", "--config=/pd.toml",
         f"--client-urls=http://127.0.0.1:{pd_port}", f"--advertise-client-urls=http://127.0.0.1:{pd_port}",
         f"--peer-urls=http://127.0.0.1:{peer_port}", f"--advertise-peer-urls=http://127.0.0.1:{peer_port}",
         "--data-dir=/data/pd", "--log-file=/data/pd.log"],
        [*common, "--name", names[1], "--cpus", "8", "--memory", str(12 << 30),
         "-v", f"{cluster_dir / 'tikv'}:/data", "-v", f"{tikv_cfg}:/config.toml:ro",
         IMAGES[1], f"--pd-endpoints=127.0.0.1:{pd_port}", f"--addr=127.0.0.1:{kv_port}",
         f"--advertise-addr=127.0.0.1:{kv_port}", f"--status-addr=127.0.0.1:{status_port}",
         "--data-dir=/data/tikv", "--log-file=/data/tikv.log", "--config=/config.toml"],
    ]

    def get_json(url):
        with urllib.request.urlopen(url, timeout=5) as r:
            return json.load(r)

    def wait_ready(fn):
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            try:
                if fn():
                    return
            except Exception:
                pass
            time.sleep(1)
        raise RuntimeError("TiKV cluster readiness timeout")

    created = []
    try:
        for c in cmds:
            created.append(subprocess.check_output(c, text=True).strip())
        subprocess.run(["docker", "start", created[0]], check=True)
        wait_ready(lambda: all(x["health"] for x in get_json(f"http://127.0.0.1:{pd_port}/pd/api/v1/health")))
        subprocess.run(["docker", "start", created[1]], check=True)
        wait_ready(lambda: any(x["store"]["state_name"] == "Up"
                               for x in get_json(f"http://127.0.0.1:{pd_port}/pd/api/v1/stores").get("stores", [])))
        wait_ready(lambda: urllib.request.urlopen(f"http://127.0.0.1:{status_port}/status", timeout=5).status == 200)
        yield f"127.0.0.1:{pd_port}"
    finally:
        for cid in reversed(created):
            subprocess.run(["docker", "stop", "-t", "30", cid], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            subprocess.run(["docker", "rm", "-f", cid], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(["docker", "run", "--rm", "--user", "0", "--entrypoint", "/bin/sh",
                        "-v", f"{cluster_dir}:/owned", IMAGES[0], "-c", "rm -rf /owned/pd /owned/tikv"],
                       check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        remove_owned(cluster_dir)


def parse_query_csv(csv_path: Path) -> dict:
    with csv_path.open() as f:
        for row in csv.reader(f):
            if row[:2] == ["query", "all"] and row[3] == "15":
                ops, errs = int(row[4]), int(row[5])
                assert ops > 0 and errs == 0, f"Unexpected ops/errs in {csv_path}: {row}"
                return {
                    "operations": ops,
                    "errors": errs,
                    "qps": float(row[6]),
                    "p50_ms": float(row[7]),
                    "p95_ms": float(row[8]),
                    "p99_ms": float(row[9]),
                }
    raise RuntimeError(f"Measured 15s row not found in {csv_path}")


def run_pair(backend: str, repeat: int, pd: str = "-") -> dict:
    pair_dir = HERE / "runs" / f"r{repeat}-{backend}"
    res_file = pair_dir / "result.json"
    if res_file.exists():
        cached = json.loads(res_file.read_text())
        if cached.get("ordered_top5_rows_equal") is True:
            print(f"[cached] backend={backend} repeat={repeat}: native={cached['native_62deacc6']['qps']:.1f} | managed={cached['managed_7b2d5aa1']['qps']:.1f}", flush=True)
            return cached
    shutil.rmtree(pair_dir, ignore_errors=True)
    pair_dir.mkdir(parents=True, exist_ok=True)
    print(f"[pair] backend={backend} repeat={repeat} ...", flush=True)
    prefix = f"rebased-exp1/st62-r{repeat}/"
    base_env = dict(
        os.environ,
        OMP_NUM_THREADS="2",
        OPENBLAS_NUM_THREADS="1",
        SPTAG_POSTING_STORAGE={"rocksdb": "ROCKSDBIO", "fileio": "FILEIO", "tikv": "TIKVIO"}[backend],
        SPTAG_TIKV_PD=pd,
        SPTAG_TIKV_PREFIX=prefix + "managed/",
        TENANT_PERF_CACHE_MIB="3072",
        TENANT_PERF_RESIDENT_BYTES=str(32 << 30),
    )

    native_root = WORK_BASE / f"r{repeat}-{backend}-native"
    managed_root = WORK_BASE / f"r{repeat}-{backend}-managed"
    native_src = NATIVE_SEEDS / ("tikv-distributed" if backend == "tikv" else backend)
    clone_dir(native_src, native_root)
    configure_native(native_root, native_src, pd, prefix + "native")

    if backend == "tikv":
        for f in native_root.glob("DeletedIDs.bin_*"):
            f.unlink()
        run_cmd("import-native", [
            NATIVE_IMPORT_BIN, pd, prefix + "native",
            TIKV_SEED / "checkpoint-16/posting-store/tikv-postings.bin"
        ], pair_dir, base_env)
        clone_dir(TIKV_SEED, managed_root)
    else:
        clone_dir(SHARED_SEEDS / f"frozen-{backend}-1", managed_root)

    run_cmd("prepare-managed", [PREPARE_BIN, "prepare", managed_root, backend, pd, prefix + "managed/"], pair_dir, base_env)

    order = ("native", "candidate") if repeat % 2 == 0 else ("candidate", "native")
    answers = {}
    acc_meta = {}
    timings = {}

    try:
        # 1. Separate fresh-process accuracy & exact-distance verification
        for variant in order:
            vdir = pair_dir / variant
            vdir.mkdir(parents=True, exist_ok=True)
            binary = NATIVE_BIN if variant == "native" else CANDIDATE_BIN
            mode = "legacy" if variant == "native" else "tenant"
            root = native_root if variant == "native" else managed_root
            acc_csv = vdir / "accuracy.csv"
            log = run_cmd("accuracy", [binary, "accuracy", mode, root, QUERY, acc_csv, "1", "tenant-000"], vdir, base_env)
            if backend == "tikv":
                verify_tikv_dist_vmap(log)
            ans, meta = verify_accuracy(acc_csv)
            answers[variant] = ans
            acc_meta[variant] = meta

        assert answers["native"] == answers["candidate"], f"Ordered Top-5 mismatch on {backend} repeat {repeat}!"

        # 2. Fresh-process 16-worker 5s-warmup + 15s-measured throughput & latency
        for variant in order:
            vdir = pair_dir / variant
            binary = NATIVE_BIN if variant == "native" else CANDIDATE_BIN
            mode = "legacy" if variant == "native" else "tenant"
            root = native_root if variant == "native" else managed_root
            env = dict(base_env, TENANT_PERF_RAW=str(vdir / "timings.csv"))
            q_csv = vdir / "query.csv"
            log = run_cmd("query", [binary, "query", mode, root, QUERY, q_csv, "1", "16", "15", "5", "uniform", "tenant-000"], vdir, env)
            if backend == "tikv":
                verify_tikv_dist_vmap(log)
            timings[variant] = parse_query_csv(q_csv)
            # Remove huge per-op raw timings.csv once summary is extracted
            (vdir / "timings.csv").unlink(missing_ok=True)
            (vdir / "accuracy.csv").unlink(missing_ok=True)
    finally:
        remove_owned(native_root)
        remove_owned(managed_root)

    res = {
        "backend": backend,
        "repeat": repeat,
        "order": list(order),
        "ordered_top5_rows_equal": True,
        "answer_rows": 50000,
        "recall": acc_meta["candidate"],
        "native_62deacc6": timings["native"],
        "managed_7b2d5aa1": timings["candidate"],
    }
    (pair_dir / "result.json").write_text(json.dumps(res, indent=2) + "\n")
    print(f"  -> {backend} r{repeat}: native={timings['native']['qps']:.1f} QPS (p99 {timings['native']['p99_ms']:.2f}ms) | "
          f"managed={timings['candidate']['qps']:.1f} QPS (p99 {timings['candidate']['p99_ms']:.2f}ms) | 50k rows EQUAL",
          flush=True)
    return res


def main():
    shutil.rmtree(WORK_BASE, ignore_errors=True)
    WORK_BASE.mkdir(parents=True, exist_ok=True)

    provenance = {
        "native_base_commit": "62deacc681cc3218fd3eaa377a07d35340850374",
        "candidate_pr_commit": subprocess.check_output(["git", "-C", str(CANDIDATE_DIR), "rev-parse", "HEAD"], text=True).strip(),
        "sha256": {
            "nativebench_62deacc6": sha256_file(NATIVE_BIN),
            "candidate_tenantperf": sha256_file(CANDIDATE_BIN),
            "candidate_postingbackendperf": sha256_file(PREPARE_BIN),
        },
    }
    (HERE / "provenance.json").write_text(json.dumps(provenance, indent=2) + "\n")

    all_results = []
    # 1. Local RocksDB & FILEIO interleaved across 3 repeats
    for r, pair_backends in enumerate([("rocksdb", "fileio"), ("fileio", "rocksdb"), ("rocksdb", "fileio")]):
        for b in pair_backends:
            all_results.append(run_pair(b, r))

    # 2. Live Docker TiKV across 3 fresh-cluster repeats
    for r in range(3):
        with owned_tikv_cluster(r) as pd_addr:
            all_results.append(run_pair("tikv", r, pd=pd_addr))

    shutil.rmtree(WORK_BASE, ignore_errors=True)

    # Compute medians & write summary.json + README.md
    summary = {}
    for b in ("rocksdb", "fileio", "tikv"):
        rows = [x for x in all_results if x["backend"] == b]
        nq = [x["native_62deacc6"]["qps"] for x in rows]
        mq = [x["managed_7b2d5aa1"]["qps"] for x in rows]
        np99 = [x["native_62deacc6"]["p99_ms"] for x in rows]
        mp99 = [x["managed_7b2d5aa1"]["p99_ms"] for x in rows]
        med_n, med_m = statistics.median(nq), statistics.median(mq)
        summary[b] = {
            "native_median_qps": round(med_n, 1),
            "native_qps_range": [round(min(nq), 1), round(max(nq), 1)],
            "managed_median_qps": round(med_m, 1),
            "managed_qps_range": [round(min(mq), 1), round(max(mq), 1)],
            "delta_pct": round((med_m - med_n) / med_n * 100.0, 2),
            "native_median_p99_ms": round(statistics.median(np99), 2),
            "managed_median_p99_ms": round(statistics.median(mp99), 2),
            "equal_ordered_pairs": f"{len(rows)}/{len(rows)}",
            "tie_aware_recall": rows[0]["recall"]["tie_aware_recall"],
        }

    out_obj = {"provenance": provenance, "summary": summary, "pairs": all_results}
    (HERE / "summary.json").write_text(json.dumps(out_obj, indent=2) + "\n")
    print("\n=== FINAL MEDIAN SUMMARY ===")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
