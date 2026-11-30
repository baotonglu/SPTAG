import bisect
import collections
import csv
import functools
import gzip
import json
import re
from pathlib import Path
import statistics
import subprocess
import sys

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent / "hot70-investigation"

def read(name):
    path = ROOT / name
    if path.exists():
        return path.read_text()
    return gzip.decompress((ROOT / "jobs" / (name + ".gz")).read_bytes()).decode()

def rows(name):
    return list(csv.DictReader(read(name).splitlines()))

def mean(data, field):
    return statistics.mean(float(row[field]) for row in data)

@functools.lru_cache(None)
def symbols(path):
    saved = ROOT / "symbols" / (Path(path).name + ".nm.gz")
    if saved.exists():
        data = gzip.decompress(saved.read_bytes()).decode()
    else:
        command = ["nm", "-n", "-S", "--defined-only", path]
        if ".so" in path:
            command.insert(1, "-D")
        data = subprocess.run(command, capture_output=True, text=True, check=True).stdout
    result = []
    for line in data.splitlines():
        fields = line.split()
        if len(fields) == 4 and fields[2] in "tTwWi":
            result.append((int(fields[0], 16), int(fields[1], 16), fields[3]))
    result.sort()
    return [record[0] for record in result], result

def samples(name):
    maps = []
    for line in read(name + ".maps").splitlines():
        fields = line.split()
        if len(fields) >= 6 and "x" in fields[1] and fields[5].startswith("/"):
            start, end = [int(value, 16) for value in fields[0].split("-")]
            maps.append((start, end, int(fields[2], 16), fields[5]))
    counts = collections.Counter()
    for row in rows(name + ".samples"):
        ip = int(row["ip"], 16)
        label = "unknown"
        for start, end, offset, path in maps:
            if start <= ip < end:
                # The diagnostic executable is deliberately linked non-PIE.
                address = ip if Path(path).name == "causal" else ip - start + offset
                addresses, table = symbols(path)
                index = bisect.bisect_right(addresses, address) - 1
                if index >= 0 and address < table[index][0] + table[index][1]:
                    label = table[index][2]
                else:
                    label = Path(path).name + ":unexported"
                break
        counts[label] += 1
    total = sum(counts.values())
    rw = sum(value for key, value in counts.items()
             if "pthread_rwlock_rdlock" in key or "pthread_rwlock_unlock" in key)
    return {"count": total, "rwlock_cpu_sample_percent": rw / total * 100,
            "top_symbols": [
                {"symbol": key, "samples": value, "percent": value / total * 100}
                for key, value in counts.most_common(24)]}

summary = {}
work = ("worker", "request", "tenant", "query", "scanned", "postings", "pages", "vectors", "hash")
checked_queries = 0
reference = {}
for mix in ("uniform", "hot"):
    for mode in ("locked", "unlocked"):
        group = []
        for repeat in range(3):
            name = f"causal-{mix}-{mode}-{repeat}.csv"
            data = rows(name)
            assert len(data) == 24000 and all(int(row["postings"]) == 128 for row in data)
            signature = [[row[key] for key in work] for row in data]
            if mix not in reference:
                reference[mix] = signature
            assert reference[mix] == signature, name
            if mode == "unlocked":
                checked_queries += len(data)
            group.append({key: mean(data, key) for key in (
                "cpu_ns", "wall_ns", "head_ms", "read_ms", "scan_ms", "setup_ms",
                "vectors", "postings", "fs_bytes", "db_mutex_ns")})
            match = re.search(r"completed=(\d+) seconds=([\d.]+) qps=([\d.]+)",
                              read(name.replace(".csv", ".log")))
            assert match and int(match[1]) == len(data)
            group[-1]["qps"] = float(match[3])
        summary[f"{mix}-{mode}"] = {
            "runs": group,
            "median": {key: statistics.median(row[key] for row in group) for key in group[0]},
        }
sample_summary = {}
for mix in ("uniform", "hot"):
    for mode in ("locked", "unlocked"):
        name = f"causal-{mix}-{mode}-0.csv"
        sample_summary[f"{mix}-{mode}"] = samples(name)

controls = {}
control_qps = {}
for mode in ("locked", "unlocked"):
    last = None
    for line in read(f"control-{mode}.log").splitlines():
        if line.startswith("completed="):
            last = re.search(r"completed=(\d+) seconds=([\d.]+) qps=([\d.]+)", line)
        if line.startswith("TRIAL "):
            assert last
            control_qps[Path(line.split(" ", 1)[1]).name] = float(last[3])
for threads in (1, 16):
    for mix in ("uniform", "hot"):
        for mode in ("locked", "unlocked"):
            group = []
            signatures = []
            for repeat in range(2):
                name = f"control-c{threads}-{mix}-{mode}-{repeat}.csv"
                data = rows(name)
                assert len(data) == threads * 1500
                group.append({key: mean(data, key) for key in ("cpu_ns", "wall_ns")})
                group[-1]["qps"] = control_qps[name]
                signatures.append([[row[key] for key in ("worker", "request", "tenant", "query", "scanned", "hash")]
                                   for row in data])
            reference_key = f"control-{threads}-{mix}"
            if reference_key not in reference:
                reference[reference_key] = signatures[0]
            assert all(signature == reference[reference_key] for signature in signatures)
            if mode == "unlocked":
                checked_queries += threads * 1500 * 2
            controls[f"c{threads}-{mix}-{mode}"] = {
                "runs": group,
                "median": {key: statistics.median(row[key] for row in group) for key in group[0]},
            }
result = {"stages": summary, "sampling": sample_summary, "without_stats_or_sampling": controls,
          "matched_counterfactual_queries": checked_queries,
          "result_validation": "Per-query ordered 64-bit hashes of five VID/float-distance bit pairs; matching tenant/query IDs, scanned counts and, when enabled, posting/page/vector counts. Not new exact recall."}
print(json.dumps(result, indent=2))
