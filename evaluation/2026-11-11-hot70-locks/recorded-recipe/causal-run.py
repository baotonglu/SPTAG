import csv
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).parent
B = ROOT / "hot70-investigation"
OLD = ROOT / "serving-multitenant-20261110"
os.nice(10)
os.sched_setaffinity(0, range(16))
base = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
            TENANT_PERF_CONFIG=str(OLD / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
            TENANT_PERF_RESIDENT_BYTES="0", TENANT_PERF_TRACE=str(OLD / "input/query-trace.i32"),
            HOT_QUERIES=str(OLD / "input/query.public.10K.u8bin"))
records = []
for repeat in range(3):
    cases = [("uniform", False), ("hot", False), ("hot", True), ("uniform", True)]
    if repeat % 2:
        cases.reverse()
    for mix, unlocked in cases:
        name = f"causal-{mix}-{'unlocked' if unlocked else 'locked'}-{repeat}"
        output = B / (name + ".csv")
        command = [str(B / "causal"), str(B / "node"), str(output), "16", mix,
                   "1500", "1", "1" if repeat == 0 else "0"]
        env = dict(base)
        if unlocked:
            env["HOT70_READONLY_UNLOCKED"] = "1"
        with (B / (name + ".log")).open("x") as log:
            subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=180)
        rows = list(csv.DictReader(output.open()))
        assert len(rows) == 24000 and all(int(row["postings"]) > 0 for row in rows)
        record = dict(name=name, command=command, unlocked=unlocked,
                      result=(B / (name + ".log")).read_text().splitlines()[-1])
        records.append(record)
        (B / "causal-records.json").write_text(json.dumps(records, indent=2) + "\n")
        print(name, record["result"], flush=True)
