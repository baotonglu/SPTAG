#!/usr/bin/env python3
"""Build only narrowly required benchmark/lifecycle helpers, retaining native artifacts."""
import json
import os
from pathlib import Path
import shutil
import subprocess

from prepare import HERE, REPO, SOURCE, command, save, sha


def main():
    scratch = HERE / "build-scratch"
    scratch.mkdir(exist_ok=True)
    os.environ["TMPDIR"] = str(scratch)
    from prepare import ENV
    ENV["TMPDIR"] = str(scratch)
    build = SOURCE.parent / "backend-integration-build"
    revision = sha(REPO / "Test/tenant_perf.cpp")[:12] + "-" + sha(REPO / "Test/posting_backend_perf.cpp")[:12]
    command("build-shared-harnesses-" + revision, ["cmake", "--build", build, "--target",
                                     "tenantperf", "postingbackendperf", "-j3"], 1200)
    compilation = json.loads(subprocess.check_output(
        ["ninja", "-C", str(build), "-t", "compdb"], text=True))
    template = next(row["command"] for row in compilation if "posting_backend_perf.cpp" in row["file"])
    import shlex
    args = shlex.split(template)
    # Compile/link with exactly the active build's definitions and dependency closure.
    # CMake's compile command has dependency arguments before -o; remove those pairs.
    clean = args[1:args.index("-o")]
    for option in ("-MD",):
        clean = [value for value in clean if value != option]
    for option in ("-MT", "-MF"):
        if option in clean:
            position = clean.index(option)
            del clean[position:position+2]
    command("compile-retirement-helper", [args[0], *clean, "-c", HERE / "sources/retire.cpp",
                                         "-o", HERE / "sources/retire.o"], 300)
    link_commands = subprocess.check_output(
        ["ninja", "-C", str(build), "-t", "commands", "postingbackendperf"], text=True).splitlines()
    link = shlex.split(next(row for row in reversed(link_commands) if " -o " in row and "postingbackendperf" in row))
    if link[:2] == [":", "&&"]:
        link = link[2:]
    if "&&" in link:
        link = link[:link.index("&&")]
    link = [str(HERE / "sources/retire.o") if value.endswith("posting_backend_perf.cpp.o") else value for value in link]
    link[link.index("-o")+1] = str(HERE / "retire")
    # Link paths in ninja commands are build-relative.
    link = [str(build / value) if value.endswith(".a") and not Path(value).is_absolute() else value for value in link]
    command("link-retirement-helper", link, 300)
    native = HERE.parent / "2026-11-12-native-spann-10k"
    shutil.copyfile(native / "cluster.py", HERE / "sources/native-cluster.py")
    shutil.copyfile(HERE.parent / "2026-11-12-pluggable-postings-10k/renew_identity.py",
                    HERE / "sources/renew_identity.py")
    shutil.copyfile(native / "nativebench", HERE / "nativebench")
    (HERE / "nativebench").chmod(0o755)
    for name in ("bench.cpp", "converter.h", "tikv-import.h", "version-import.h", "compatibility-complete.patch",
                 "source-original.tar.gz", "build.py"):
        shutil.copyfile(native / name, HERE / "sources" / ("native-" + name))
    for name in ("build-provenance.json", "configure-command.json", "link-command.json",
                 "source-choice.json", "source-modifications.json"):
        shutil.copyfile(native / "configs" / name, HERE / "configs" / ("native-" + name))
    verify_link = json.loads((HERE / "configs/native-link-command.json").read_text())
    verify_link = [str(HERE / "sources/native-rocksdb-verify.cpp") if value == str(native / "bench.cpp")
                   else value for value in verify_link]
    verify_link[verify_link.index("-o") + 1] = str(HERE / "native-rocksdb-verify")
    command("build-native-rocksdb-verifier", verify_link, 300)
    for name in ("tenant_perf.cpp", "posting_backend_perf.cpp"):
        shutil.copyfile(REPO / "Test" / name, HERE / "sources" / name)
    save(HERE / "configs/binaries.json", {str(path): sha(path) for path in
         (REPO / "Release/tenantperf", REPO / "Release/postingbackendperf", HERE / "nativebench",
          HERE / "native-rocksdb-verify", HERE / "retire")})
    save(HERE / "configs/native-source.json", dict(
        commit="539f6a60711c490d72902176cb0aad608bcb60e4",
        source_archive_sha256=sha(native / "source-original.tar.gz"),
        compatibility_patch_sha256=sha(native / "compatibility-complete.patch"),
        compiled_binary_sha256=sha(HERE / "nativebench"),
        original_build=str(native), links_new_adapters=False,
        native_tikv_connections=16, native_tikv_completion_queues=8))


if __name__ == "__main__":
    main()
