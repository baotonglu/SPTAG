import csv
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess

ROOT = Path(__file__).resolve().parent
OLD = ROOT / "serving-multitenant-20261110"
OUT = ROOT / "worker-buffer-validation"
OUT.mkdir(exist_ok=True)
os.sched_setaffinity(0, list(range(16)))
os.nice(10)
env = dict(os.environ, OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="1",
           TENANT_PERF_CONFIG=str(OLD / "profile.ini"), TENANT_PERF_CACHE_MIB="3072",
           TENANT_PERF_RESIDENT_BYTES="0", TENANT_PERF_TRACE=str(OLD / "input/query-trace.i32"))
bins = {"before": ROOT / "worker-buffer-stage1-tenantperf",
        "after": Path("/home/baotonglu/SPTAG/Release/tenantperf")}
metadata = {"binary_sha256": {name: hashlib.sha256(path.read_bytes()).hexdigest()
                            for name, path in bins.items()},
            "profile_sha256": hashlib.sha256((OLD / "profile.ini").read_bytes()).hexdigest(),
            "query_trace_sha256": hashlib.sha256((OLD / "input/query-trace.i32").read_bytes()).hexdigest()}
(OUT / "run-inputs.json").write_text(json.dumps(metadata, indent=2) + "\n")
records = []
for count in (32, 128):
    case = f"1m-{count}-equal"
    node = OUT / case
    assert not node.exists(), node
    subprocess.run(["cp", "-a", "--reflink=auto", str(OLD / "nodes" / case), str(node)], check=True)
    names = [f"tenant-{i:03d}" for i in range(count)]
    accuracy = {}
    for version, binary in bins.items():
        output = OUT / f"{case}-{version}-accuracy.csv"
        command = [str(binary), "accuracy", "tenant", str(node),
                   str(OLD / "input/queries-200.u8bin"), str(output), str(count), *names]
        with (OUT / f"{case}-{version}-accuracy.log").open("x") as log:
            subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=300)
        data = output.read_bytes()
        assert data.count(b"\n") == count * 200 * 5 + 1
        accuracy[version] = hashlib.sha256(data).hexdigest()
    assert accuracy["before"] == accuracy["after"], (case, accuracy)
    print("ACCURACY", case, accuracy, flush=True)
    for repeat in range(3):
        order = ["before", "after"] if repeat % 2 == 0 else ["after", "before"]
        for version in order:
            label = f"{case}-{version}-{repeat}"
            output = OUT / f"{label}.csv"
            command = [str(bins[version]), "query", "tenant", str(node),
                       str(OLD / "input/query.public.10K.u8bin"), str(output),
                       str(count), "16", "8", "5", "uniform", *names]
            with (OUT / f"{label}.log").open("x") as log:
                subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT,
                               check=True, timeout=300)
            rows = list(csv.reader(output.open()))
            measured = rows[rows.index(["# measured"]) + 1:]
            row = next(row for row in measured if row[:2] == ["query", "all"])
            assert int(row[2]) == 16 and float(row[3]) == 8 and int(row[5]) == 0, row
            assert float(row[6]) == int(row[4]) / 8
            assert sum(int(r[4]) for r in measured if r and r[0] == "query" and r[1] != "all") == int(row[4])
            record = {"case": case, "version": version, "repeat": repeat, "command": command, "row": row}
            records.append(record)
            (OUT / "records.json").write_text(json.dumps(records, indent=2) + "\n")
            print(label, row, flush=True)
summary = {}
for count in (32, 128):
    case = f"1m-{count}-equal"
    summary[case] = {}
    for version in bins:
        rows = [r["row"] for r in records if r["case"] == case and r["version"] == version]
        assert len(rows) == 3
        summary[case][version] = {
            "qps": statistics.median(float(row[6]) for row in rows),
            "p95_ms": statistics.median(float(row[8]) for row in rows),
            "p99_ms": statistics.median(float(row[9]) for row in rows),
            "peak_rss_kib": statistics.median(int(row[12]) for row in rows),
        }
(OUT / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
assert metadata["binary_sha256"] == {name: hashlib.sha256(path.read_bytes()).hexdigest()
                                    for name, path in bins.items()}
print(json.dumps(summary, indent=2), flush=True)
