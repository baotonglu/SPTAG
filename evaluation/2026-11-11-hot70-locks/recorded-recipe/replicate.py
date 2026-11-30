import csv
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).parent
OLD = ROOT / "serving-multitenant-20261110"
OUT = ROOT / "hot70-investigation"
OUT.mkdir(exist_ok=True)
NODE = OUT / "node"
os.nice(10)
os.sched_setaffinity(0, range(16))
if not NODE.exists():
    subprocess.run(["cp", "-a", "--reflink=auto", str(OLD / "nodes/4m-32-equal"), str(NODE)], check=True)
env = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(OLD / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
           TENANT_PERF_RESIDENT_BYTES="0", TENANT_PERF_TRACE=str(OLD / "input/query-trace.i32"))
records = []
for repeat in range(3):
    for mix in (("uniform", "hot") if repeat % 2 == 0 else ("hot", "uniform")):
        label = f"historical-{mix}-{repeat}"
        output = OUT / (label + ".csv")
        command = [str(OLD / "bin/servingperf"), "query", "tenant", str(NODE),
                   str(OLD / "input/query.public.10K.u8bin"), str(output),
                   "32", "16", "10", "5", mix, *[f"tenant-{i:03d}" for i in range(32)]]
        with (OUT / (label + ".log")).open("x") as log:
            subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=180)
        rows = list(csv.reader(output.open()))
        measured = rows[rows.index(["# measured"]) + 1:]
        row = next(r for r in measured if r[:2] == ["query", "all"])
        assert int(row[5]) == 0 and float(row[3]) == 10
        records.append(dict(name=label, command=command, row=row))
        (OUT / "replication.json").write_text(json.dumps(records, indent=2) + "\n")
        print(label, row, flush=True)
