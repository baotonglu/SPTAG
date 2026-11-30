#!/usr/bin/env python3
"""Focused CLI error guards and protocol/statistics regression checks."""
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
BINARY = REPO / "Release/postingbackendperf"


def main():
    source = (REPO / "Test/posting_backend_perf.cpp").read_text()
    assert "SearchStats> stats" not in source and "->SearchIndex(results[q]);" in source
    assert 'std::string(argv[1]) == "run10k"' in source and "10000);" in source
    assert "pass < 4" in source and "count * 95 / 100" in source and "threads.reserve(16)" in source
    short = HERE.parent / "2026-11-11-pluggable-postings/inputs/queries-200.u8bin"
    output = HERE / "validation/reject-short"
    result = subprocess.run([str(BINARY), "run10k", "direct", "missing-root", str(short),
                             str(output), "rocksdb", "-", "-"], capture_output=True, text=True)
    assert result.returncode != 0 and "Expected exact 10000-query" in result.stderr
    result = subprocess.run([str(BINARY), "run10k", "direct", "missing-root", str(short),
                             str(output), "rocksdb", "-", "-"], capture_output=True, text=True)
    assert result.returncode != 0 and "Benchmark output must be new" in result.stderr
    result = subprocess.run([str(BINARY), "invalid"], capture_output=True, text=True)
    assert result.returncode != 0
    output.rmdir()
    print("PASS null stats parity, run10k dispatch/full passes/C16, short input fatal, existing output fatal, invalid CLI fatal")


if __name__ == "__main__":
    main()
