#!/usr/bin/env python3
"""Time the actual SWIG Python client using persistent connections and worker threads."""

import csv
import os
from pathlib import Path
import resource
import struct
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent / "python"))
import SPTAGClient


def main():
    command, endpoint, query_file, output, tenant = sys.argv[1:6]
    host, port = endpoint.rsplit(":", 1)
    with open(query_file, "rb") as stream:
        count, dimension = struct.unpack("<ii", stream.read(8))
        assert dimension == 128
        queries = [stream.read(128) for _ in range(count)]
        assert len(queries[-1]) == 128 and not stream.read(1)
    client = SPTAGClient.AnnClient(host, port)
    deadline = time.monotonic() + 30
    while not client.IsConnected() and time.monotonic() < deadline:
        time.sleep(.02)
    if not client.IsConnected():
        raise RuntimeError("Python client connection failed")
    probe = client.SearchTenant(tenant, queries[0], 5, "UInt8")
    assert probe["status"] == 0 and len(probe["ids"]) == 5, probe
    if command == "accuracy":
        with open(output, "x") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(["tenant", "query", "rank", "id", "distance"])
            for q, query in enumerate(queries):
                result = client.SearchTenant(tenant, query, 5, "UInt8")
                assert result["status"] == 0 and len(result["ids"]) == 5, result
                for rank, (vid, distance) in enumerate(zip(result["ids"], result["distances"])):
                    writer.writerow([tenant, q, rank, vid, format(distance, ".10g")])
        return
    threads, seconds, warmup = int(sys.argv[6]), float(sys.argv[7]), float(sys.argv[8])
    with open(os.environ["TENANT_PERF_TRACE"], "rb") as stream:
        rows, length = struct.unpack("<ii", stream.read(8))
        trace = [struct.unpack("<" + "i" * length, stream.read(length * 4)) for _ in range(rows)]
    assert rows >= threads and all(0 <= q < count for row in trace for q in row)
    barrier = threading.Barrier(threads + 1, timeout=120)
    state = {"stop": 0.0}
    timings = [[[] for _ in range(threads)] for _ in range(2)]

    def worker(thread):
        try:
            for phase in range(2):
                barrier.wait()
                offset = 0
                while time.perf_counter() < state["stop"]:
                    query_id = trace[thread][offset % length]
                    offset += 1
                    query = queries[query_id]
                    start = time.perf_counter()
                    result = client.SearchTenant(tenant, query, 5, "UInt8")
                    success = result["status"] == 0
                    end = time.perf_counter()
                    timings[phase][thread].append((query_id, (end - start) * 1000, success, end <= state["stop"]))
                barrier.wait()
        except BaseException:
            barrier.abort()
            raise

    workers = [threading.Thread(target=worker, args=(t,)) for t in range(threads)]
    for thread in workers:
        thread.start()
    failed = False
    with open(output, "x") as stream:
        stream.write("# query,name,threads,seconds,completed_in_window,errors,qps,p50_ms,p95_ms,p99_ms,"
                     "elapsed_with_drain_s,cpu_cores,process_peak_rss_kib\n")
        for phase, duration in enumerate((warmup, seconds)):
            before = resource.getrusage(resource.RUSAGE_SELF)
            start = time.perf_counter()
            state["stop"] = start + duration
            barrier.wait()
            barrier.wait()
            elapsed = time.perf_counter() - start
            after = resource.getrusage(resource.RUSAGE_SELF)
            measured = [entry for row in timings[phase] for entry in row]
            latencies = sorted(entry[1] for entry in measured if entry[2])
            completed = sum(entry[2] and entry[3] for entry in measured)
            errors = sum(not entry[2] for entry in measured)
            failed |= errors != 0
            percentiles = [latencies[min(len(latencies) - 1, int(p * len(latencies)))] if latencies else -1
                           for p in (.5, .95, .99)]
            cores = (after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime) / elapsed
            stream.write("# warmup\n" if phase == 0 else "# measured\n")
            for name in ("all", tenant):
                writer = csv.writer(stream, lineterminator="\n")
                writer.writerow(["query", name, threads, duration, completed, errors, completed / duration,
                                 *percentiles, elapsed, cores, after.ru_maxrss])
            stream.flush()
            if phase == 0:
                timings[phase].clear()
        for thread in workers:
            thread.join()
    raw = os.environ.get("TENANT_PERF_RAW")
    if raw:
        with open(raw, "x") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(["thread", "tenant", "query", "ms", "success", "in_window"])
            for thread, entries in enumerate(timings[1]):
                for query_id, ms, success, in_window in entries:
                    writer.writerow([thread, tenant, query_id, ms, int(success), int(in_window)])
    if failed:
        raise RuntimeError("Python query errors")


if __name__ == "__main__":
    main()
