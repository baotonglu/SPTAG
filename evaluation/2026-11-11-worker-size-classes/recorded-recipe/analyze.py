import csv
import gzip
import hashlib
import json
from pathlib import Path
import statistics
import sys

root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
results = json.loads((root / "results.json").read_text())
method = json.loads((root / "method.json").read_text())
summaries = {}
for record in results["records"]:
    label = f'{record["case"]}-{record["version"]}-{record["repeat"]}'
    with gzip.open(root / "jobs" / (label + ".csv.gz"), "rt") as source:
        rows = list(csv.reader(source))
    measured = rows[rows.index(["# measured"]) + 1:]
    row = next(r for r in measured if r[:2] == ["query", "all"])
    assert row == record["row"]
    assert int(row[2]) == 16 and float(row[3]) == 8 and int(row[5]) == 0
    assert float(row[6]) == int(row[4]) / float(row[3])
    assert sum(int(r[4]) for r in measured if r and r[0] == "query" and r[1] != "all") == int(row[4])
    summaries.setdefault(record["case"], {}).setdefault(record["version"], []).append(row)
for case, versions in summaries.items():
    for version, rows in versions.items():
        assert len(rows) == 3
        versions[version] = {
            "qps": statistics.median(float(row[6]) for row in rows),
            "p95_ms": statistics.median(float(row[8]) for row in rows),
            "p99_ms": statistics.median(float(row[9]) for row in rows),
            "peak_rss_kib": statistics.median(int(row[12]) for row in rows),
        }
    count = int(case.split("-")[1])
    hashes = []
    for version in versions:
        name = f"{case}-{version}-accuracy.csv"
        data = gzip.decompress((root / "jobs" / (name + ".gz")).read_bytes())
        assert data.count(b"\n") == count * 200 * 5 + 1
        digest = hashlib.sha256(data).hexdigest()
        assert digest == method["accuracy_sha256"][name]
        hashes.append(digest)
    assert len(set(hashes)) == 1
assert summaries == results["summary"]
print(json.dumps(summaries, indent=2))
