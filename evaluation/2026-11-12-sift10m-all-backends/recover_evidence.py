#!/usr/bin/env python3
"""Preserve original failed-process markers and quantify evidence without certifying partial CSVs."""
import csv
from collections import Counter
import gzip
import json
import re

from prepare import HERE, ROOT, save
from run import loaded_files


def counters(text):
    return {key: int(value) for key, value in (line.split() for line in text.splitlines())}


def main():
    settings = {s["name"]: s for s in json.loads((HERE / "configs/campaign.json").read_text())["settings"]}
    failures = [r for r in json.loads((HERE / "raw/commands.json").read_text())
                if r["returncode"] != 0 or "error" in r]
    client_path = HERE / "raw/client-resource-samples.jsonl"
    client_rows = [json.loads(line) for line in client_path.read_text().splitlines()] if client_path.exists() else []
    evidence = {}
    for record in failures:
        label = record["label"]
        setting = settings[label.split("-", 1)[1]]
        report = HERE / "raw" / label
        output = ROOT / ("output-" + label)
        phases = {p.name: p.stat().st_mtime for p in output.iterdir()
                  if p.name in ("restore-ready", "measurement-go") or p.name.startswith("pass-")} if output.exists() else {}
        if phases:
            save(report / "phase-times.json", phases)
        row = dict(command=record, original_retained_output=str(output), phase_times=phases,
                   certified_query_rows=0, certified_answer_rows=0, partial_csv_rows={})
        row["csv_limit"] = ("The original harness checks status before serializing that query; a failed pass "
                            "retains only its successful prefix, not every worker status/answer. "
                            "No failed-pass throughput or recall is certified.")
        observed = [sample for sample in client_rows if sample["label"] == label]
        row["client_resource_samples"] = dict(
            samples=len(observed), scope="Late-added5s /proc observer for remaining managed attempts only; "
            "counters/HWM cumulative at sample time, final exit gap possible, not exact perpass or full-lifetime coverage")
        if observed:
            row["client_resource_samples"].update(
                first_time=observed[0]["time"], last_time=observed[-1]["time"],
                max_observed_hwm_kib=max(s["maxrss_kib"] for s in observed),
                last_cpu_seconds=observed[-1]["cpu_seconds"], last_io=observed[-1]["io"])
        for kind in ("queries", "answers", "batches"):
            path = report / (kind + ".csv.gz")
            if path.exists():
                with gzip.open(path, "rt", newline="") as stream:
                    row["partial_csv_rows"][kind] = sum(1 for _ in csv.DictReader(stream))
        query_path = report / "queries.csv.gz"
        if query_path.exists():
            with gzip.open(query_path, "rt", newline="") as stream:
                reader = csv.DictReader(stream)
                query_rows = list(reader)
                full_capture = "attempted" in (reader.fieldnames or [])
            row["capture_schema"] = "post-timer-all-existing-status-buffers" if full_capture else "original-status-before-CSV"
            row["raw_query_status_counts"] = dict(Counter(r["status"] for r in query_rows))
            row["raw_query_rows_per_pass"] = dict(Counter(r["pass"] for r in query_rows))
            if full_capture:
                row["attempted_query_slots"] = sum(int(r["attempted"]) for r in query_rows)
                row["unattempted_query_slots"] = sum(not int(r["attempted"]) for r in query_rows)
                row["attempted_status_counts"] = dict(Counter(r["status"] for r in query_rows if int(r["attempted"])))
                row["csv_limit"] = ("All existing status/result-buffer slots are serialized after timing, "
                                    "before fatal validation. Attempted/buffer-slot flags distinguish "
                                    "unattempted calls and missing managed results. Failed/default raw "
                                    "buffers are not certified answers or performance observations.")
        log = (report / "client.log").read_text()
        row["fatal_sptag_statuses"] = sorted(set(map(int, re.findall(r"SPTAG status\s*(\d+)", log))))
        row["raw_batch_exhausted_messages"] = len(
            re.findall(r"RawBatchGet exhausted(?: batch)? retries/deadline", log))
        if output.exists():
            native = setting["mode"] == "native"
            root = (ROOT / "native-tikv" if native else ROOT / ("node-" + label)
                    if setting["mode"] == "managed" else ROOT / f"frozen-tikv-{setting['tenants']}")
            try:
                files, configs = loaded_files(root, output, native)
                save(report / "failed-loaded-files.json", files)
                save(report / "failed-loaded-configs.json", configs)
                row["loaded_file_hashes_retained"] = True
            except AssertionError:
                row["loaded_file_hashes_retained"] = False
        samples = [json.loads(line) for line in (report / "server-samples.jsonl").read_text().splitlines()]
        go = phases.get("measurement-go")
        before = [s for s in samples if go is not None and s["time"] <= go]
        if before and samples:
            a, b = before[-1], samples[-1]
            row["resource_bracket"] = dict(before_go=a["time"], last_sample=b["time"], containers={})
            selected = [s for s in samples if s["time"] >= a["time"]]
            row["topology_changes_after_go"] = [
                dict(time=y["time"], before=x["topology_sha256"], after=y["topology_sha256"])
                for x, y in zip(selected, selected[1:]) if x["topology_sha256"] != y["topology_sha256"]]
            row["region_count_before_go"] = a["region_count"]
            row["region_count_last"] = b["region_count"]
            for name, end in b["containers"].items():
                start = a["containers"][name]
                events_a, events_b = counters(start["memory.events"]), counters(end["memory.events"])
                row["resource_bracket"]["containers"][name] = dict(
                    memory_before_go=int(start["memory.current"]), memory_last=int(end["memory.current"]),
                    memory_peak=int(end["memory.peak"]), memory_limit=int(end["memory.max"]),
                    memory_event_deltas={key: value-events_a.get(key, 0) for key, value in events_b.items()},
                    cpu_seconds=(counters(end["cpu.stat"])["usage_usec"] -
                                 counters(start["cpu.stat"])["usage_usec"]) / 1e6,
                    io_before=start["io.stat"], io_last=end["io.stat"])
        evidence[label] = row
    save(HERE / "validation/failed-query-evidence.json", evidence)
    print("Preserved evidence for", len(evidence), "fatal query attempts; no partial results certified.")


if __name__ == "__main__":
    main()
