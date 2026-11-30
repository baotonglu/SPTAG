#!/usr/bin/env python3
"""Build isolated post-timer error-recording drivers; never change measured core libraries."""
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess

from prepare import HERE, REPO, SOURCE, ENV, command, save, sha


def timed_body(path):
    text = path.read_text()
    start = text.index("const auto start = Clock::now();")
    stop = text.index("const auto end = Clock::now();", start)
    return text[start:stop]


def main():
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    scratch = HERE / "build-scratch"
    scratch.mkdir(exist_ok=True)
    ENV["TMPDIR"] = str(scratch)
    original = HERE / "sources/posting_backend_perf.cpp"
    changed = HERE / "sources/posting_backend_perf_error_evidence.cpp"
    native_original = HERE / "sources/native-bench.cpp"
    native_changed = HERE / "sources/native-error-evidence/bench.cpp"
    assert timed_body(original) == timed_body(changed), "Timed shared worker/body changed"
    assert timed_body(native_original) == timed_body(native_changed), "Timed native worker/body changed"
    original_binaries = json.loads((HERE / "configs/binaries.json").read_text())
    assert all(sha(Path(path)) == checksum for path, checksum in original_binaries.items())
    build = SOURCE.parent / "backend-integration-build"
    compilation = json.loads(subprocess.check_output(["ninja", "-C", str(build), "-t", "compdb"], text=True))
    template = next(row["command"] for row in compilation if "posting_backend_perf.cpp" in row["file"])
    args = shlex.split(template)
    clean = [value for value in args[1:args.index("-o")] if value != "-MD"]
    for option in ("-MT", "-MF"):
        if option in clean:
            position = clean.index(option)
            del clean[position:position+2]
    obj = HERE / "sources/posting_backend_perf_error_evidence.o"
    command("compile-shared-error-evidence", [args[0], *clean, "-c", changed, "-o", obj], 600)
    links = subprocess.check_output(
        ["ninja", "-C", str(build), "-t", "commands", "postingbackendperf"], text=True).splitlines()
    link = shlex.split(next(row for row in reversed(links) if " -o " in row and "postingbackendperf" in row))
    if link[:2] == [":", "&&"]:
        link = link[2:]
    if "&&" in link:
        link = link[:link.index("&&")]
    link = [str(obj) if value.endswith("posting_backend_perf.cpp.o") else value for value in link]
    shared = HERE / "postingbackendperf-error-evidence"
    link[link.index("-o")+1] = str(shared)
    link = [str(build / value) if value.endswith(".a") and not Path(value).is_absolute() else value for value in link]
    libraries = {value: sha(Path(value)) for value in link if value.endswith(".a")}
    command("link-shared-error-evidence", link, 300)
    native = HERE / "nativebench-error-evidence"
    native_link = json.loads((HERE / "configs/native-link-command.json").read_text())
    old_bench = HERE.parent / "2026-11-12-native-spann-10k/bench.cpp"
    assert str(old_bench) in native_link
    native_link = [str(native_changed) if value == str(old_bench) else value for value in native_link]
    native_link[native_link.index("-o")+1] = str(native)
    libraries.update({value: sha(Path(value)) for value in native_link if value.endswith(".a")})
    command("build-native-error-evidence", native_link, 600)
    command("selftest-shared-error-evidence", [shared, "selftest-error-evidence",
            HERE / "validation/error-evidence-synthetic-unit-fixture"], 60)
    assert all(sha(Path(path)) == checksum for path, checksum in libraries.items())
    assert all(sha(Path(path)) == checksum for path, checksum in original_binaries.items())
    save(HERE / "configs/error-evidence-variants.json", dict(
        shared=str(shared), native=str(native),
        binaries={str(path): sha(path) for path in (shared, native)},
        original_binaries_unchanged=True, core_static_library_sha256=libraries,
        shared_timed_body_sha256=hashlib.sha256(timed_body(original).encode()).hexdigest(),
        native_timed_body_sha256=hashlib.sha256(timed_body(native_original).encode()).hexdigest(),
        timed_worker_bodies_byte_identical_source=True,
        changes="Only serialize existing status/result buffers after the timed interval before fatal validation; "
                "append attempted/buffer-slot flags. Shared namespace identity is recorded before restore. "
                "No production source/client/retry/deadline/core change; no extra query/priming pass.",
        scope="Remaining planned independent processes only; original query binaries and prior evidence retained. "
              "Synthetic serialization self-test is not a SIFT benchmark workload."))
    save(HERE / "configs/binaries.json", dict(original_binaries, **{str(path): sha(path) for path in (shared, native)}))


if __name__ == "__main__":
    main()
