import csv
import gzip
import json
import os
import statistics
from pathlib import Path

HERE = Path(__file__).resolve().parent
PRIOR = Path(os.environ.get("PRESSURE_SOURCE_ROOT", HERE.parent / "serving-multitenant-20261110/jobs"))


def text(path):
    return path.read_text() if path.exists() else gzip.decompress(Path(str(path) + ".gz").read_bytes()).decode()


report = {}
for case in ("1m-32-equal", "4m-32-zipf"):
    for mix in ("uniform", "hot"):
        runs = []
        for repeat in (1, 2, 3):
            name = f"pressure-{case}-{mix}-r{repeat}-tenant"
            directory = PRIOR / name
            stats = [r for r in csv.reader(text(directory / "results.csv").splitlines())
                     if r[:2] == ["cache", "tenant-000"]]
            a, b = stats
            grouped = {True: [], False: []}
            for row in csv.DictReader(text(directory / "requests.csv").splitlines()):
                grouped[row["tenant"] == "tenant-000"].append(float(row["ms"]))
            hot, other = grouped[True], grouped[False]
            runs.append(dict(name=name, hits=float(b[2]) - float(a[2]), misses=float(b[3]) - float(a[3]),
                             loads=float(b[4]) - float(a[4]), evictions=float(b[5]) - float(a[5]),
                             last_load_ms=float(b[7]), hot_count=len(hot), other_count=len(other),
                             hot_mean_ms=statistics.mean(hot), other_mean_ms=statistics.mean(other),
                             hot_over100ms=sum(x > 100 for x in hot)))
        report[case + "-" + mix] = dict(
            runs=runs, median={k: statistics.median(r[k] for r in runs) for k in runs[0] if k != "name"})
Path(os.environ.get("PRESSURE_RESULT", HERE / "pressure-results.json")).write_text(json.dumps(report, indent=2) + "\n")
