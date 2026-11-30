#!/usr/bin/env python3
"""Run SIFT10M 1024-tenant query benchmark matrix and summarize results."""
import csv
import os
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
BIN = HERE / "bench_1024"
ROOT = Path("/datadisk/sptag-backends-bdc176fc/sift10m-1024-20261127/skewed-1024-rocksdb")
VECTORS = Path("/datadisk/sptag-backends-bdc176fc/sift10m-all-20261112/sift-first-10m.u8bin")
QUERIES = Path("/datadisk/sptag-backends-bdc176fc/sift10m-all-20261112/queries-10000.u8bin")

# (label, active_tenants, max_resident, routing, preload, warmup, measure, rounds, verify_recall)
CASES = [
    # Exp 1: Homogeneous small-tenant scaling sweep (isolates 64-slot WorkSpace cliff)
    ("scale_small_16",   80,   1024, "small_only", 1, 5000, 10000, 2, 1),
    ("scale_small_32",   96,   1024, "small_only", 1, 5000, 10000, 2, 0),
    ("scale_small_64",   128,  1024, "small_only", 1, 5000, 10000, 2, 0),
    ("scale_small_128",  192,  1024, "small_only", 1, 5000, 10000, 2, 0),
    ("scale_small_256",  320,  1024, "small_only", 1, 5000, 10000, 2, 0),
    ("scale_small_512",  576,  1024, "small_only", 1, 5000, 10000, 2, 0),
    ("scale_small_960",  1024, 1024, "small_only", 1, 5000, 10000, 2, 1),

    # Exp 2: Full 1024-tenant all-resident workloads
    ("allres_1024_uniform",  1024, 1024, "uniform",    1, 5000, 10000, 2, 1),
    ("allres_1024_hot80_20", 1024, 1024, "hot80_20",   1, 5000, 10000, 2, 1),
    ("allres_1024_zipf1",    1024, 1024, "zipf1",      1, 5000, 10000, 2, 1),
    ("allres_large_8",       8,    1024, "large_only", 1, 5000, 10000, 2, 1),

    # Exp 3: LRU eviction pressure on 1024 tenants
    ("lru256_1024_zipf1",    1024, 256,  "zipf1",      0, 3000, 10000, 2, 0),
    ("lru256_1024_hot80_20", 1024, 256,  "hot80_20",   0, 3000, 10000, 2, 0),
    ("lru256_1024_uniform",  1024, 256,  "uniform",    0, 1000, 2000,  2, 0),
    ("lru64_1024_zipf1",     1024, 64,   "zipf1",      0, 2000, 5000,  2, 0),
    ("lru64_1024_hot80_20",  1024, 64,   "hot80_20",   0, 1000, 2000,  2, 0),
    ("lru64_1024_uniform",   1024, 64,   "uniform",    0, 500,  1000,  1, 0),
]

KV_RE = re.compile(r"(\w+)=([^\s]+)")


def parse_result_line(line: str) -> dict:
    return dict(KV_RE.findall(line))


def main():
    env = os.environ.copy()
    env["OMP_NUM_THREADS"] = "8"
    env["OPENBLAS_NUM_THREADS"] = "1"

    rows = []
    log_path = HERE / "query_runs.log"
    with open(log_path, "w") as logf:
        for label, active, max_res, routing, preload, warm, meas, rounds, verify in CASES:
            cmd = [
                "taskset", "-c", "0-15",
                str(BIN), "query",
                "--root", str(ROOT),
                "--queries", str(QUERIES),
                "--layout", "skewed",
                "--tenants", "1024",
                "--active-tenants", str(active),
                "--max-resident", str(max_res),
                "--cache-mib", "3072",
                "--threads", "16",
                "--warmup", str(warm),
                "--measure", str(meas),
                "--rounds", str(rounds),
                "--routing", routing,
                "--preload", str(preload),
                "--verify-recall", str(verify),
                "--backend", "rocksdb",
                "--label", label,
            ]
            if verify:
                cmd.extend(["--vectors", str(VECTORS)])
            print(f"[run] {label} (active={active}, max_res={max_res}, routing={routing}) ...", flush=True)
            proc = subprocess.run(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            logf.write(f"=== {label} (rc={proc.returncode}) ===\n")
            logf.write(proc.stdout)
            logf.flush()
            if proc.returncode != 0:
                print(f"[ERROR] {label} failed with rc={proc.returncode}", file=sys.stderr)
                continue
            for line in proc.stdout.splitlines():
                if line.startswith("QUERY_RESULT "):
                    d = parse_result_line(line[len("QUERY_RESULT "):])
                    rows.append(d)
                    print(
                        f"  r{d['round']}: QPS={d['qps']} p50={d['p50_ms']}ms p99={d['p99_ms']}ms "
                        f"recall5={d['recall5']} hit={d['hit_rate']} loads={d['dloads']} evicts={d['devicts']} "
                        f"rss={d['rss_end_mb']}MiB",
                        flush=True,
                    )

    if rows:
        csv_path = HERE / "query_summary.csv"
        fieldnames = list(rows[0].keys())
        with open(csv_path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(rows)
        print(f"\nSaved {len(rows)} rows to {csv_path}")


if __name__ == "__main__":
    main()
