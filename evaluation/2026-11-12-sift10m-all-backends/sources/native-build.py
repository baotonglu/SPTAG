#!/usr/bin/env python3
"""Rebuild the pre-tenant implementation in a separate archived source tree."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
COMMIT = "539f6a60711c490d72902176cb0aad608bcb60e4"
ROOT = HERE / "source"
BUILD = HERE / "build"


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def sha(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 << 20), b""):
            h.update(block)
    return h.hexdigest()


def main():
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    scratch = HERE / "build-scratch"
    scratch.mkdir(exist_ok=True)
    os.environ["TMPDIR"] = str(scratch)
    ROOT.mkdir(exist_ok=True)
    converter = (REPO / "evaluation/2026-11-11-private-backends/recorded-recipe/native.cpp").read_text()
    (HERE / "converter.h").write_text(
        '#include "inc/Helper/SimpleIniReader.h"\n'
        '#include "inc/Core/SPANN/ExtraFileController.h"\n' +
        converter[converter.index("class ImportMerge"):converter.index("\nint main(")] +
        '\n#include "tikv-import.h"\n')
    archive = HERE / "source-original.tar.gz"
    if not archive.exists():
        subprocess.run(["git", "archive", "--format=tar.gz", "-o", str(archive), COMMIT],
                       cwd=REPO, check=True)
        with tarfile.open(archive) as source:
            source.extractall(ROOT)
    patch = HERE / "baseline-compatibility.patch"
    patch.write_bytes((REPO / "evaluation/2026-11-11-private-backends/recorded-recipe/baseline-compatibility.patch").read_bytes())
    if "const size_t existingSize" not in (ROOT / "AnnService/inc/Core/SPANN/ExtraRocksDBController.h").read_text():
        for name in ("AnnService/inc/Core/SPANN/ExtraRocksDBController.h",
                     "AnnService/inc/Core/SPANN/ExtraDynamicSearcher.h",
                     "AnnService/src/Core/SPANN/SPANNIndex.cpp"):
            (ROOT / name).write_bytes(subprocess.check_output(["git", "show", f"{COMMIT}:{name}"], cwd=REPO))
        subprocess.run(["patch", "-p1", "-i", str(patch)], cwd=ROOT, check=True)
        (HERE / "patch-applied").touch()
    # Include-order fix used by the already validated native baseline harness.
    cpp = ROOT / "AnnService/src/Core/SPANN/SPANNIndex.cpp"
    text = cpp.read_text()
    text = text.replace('#include "inc/Core/SPANN/ExtraDynamicSearcher.h"\n', "")
    text = text.replace('#include "inc/Core/SPANN/ExtraRocksDBController.h"\n', "")
    text = text.replace('#include "inc/Core/SPANN/ExtraStaticSearcher.h"',
                        '#include "inc/Core/SPANN/ExtraStaticSearcher.h"\n'
                        '#include "inc/Core/SPANN/ExtraRocksDBController.h"\n'
                        '#include "inc/Core/SPANN/ExtraDynamicSearcher.h"')
    if cpp.read_text() != text:
        cpp.write_text(text)
    if not (ROOT / "ThirdParty/zstd/build/cmake/CMakeLists.txt").exists():
        shutil.copytree(REPO / "ThirdParty/zstd", ROOT / "ThirdParty/zstd", dirs_exist_ok=True,
                        ignore=shutil.ignore_patterns(".git", "_build"))
    (HERE / "system-rocksdb.cmake").write_text(
        'find_package(zstd CONFIG REQUIRED)\n'
        'if(NOT TARGET zstd::zstd)\nadd_library(zstd::zstd INTERFACE IMPORTED)\n'
        'set_property(TARGET zstd::zstd PROPERTY INTERFACE_LINK_LIBRARIES zstd::libzstd_shared)\nendif()\n')
    command = ["cmake", "-S", str(ROOT), "-B", str(BUILD), "-G", "Ninja",
               "-DCMAKE_BUILD_TYPE=Release", "-DROCKSDB=ON", "-DTIKV=ON", "-DTBB=ON",
               "-DFOLLY=OFF", "-DLIBRARYONLY=ON",
               "-DCMAKE_PROJECT_INCLUDE=" + str(HERE / "system-rocksdb.cmake")]
    save(HERE / "configs/configure-command.json", command)
    with (HERE / "configure.log").open("a") as log:
        subprocess.run(command, check=True, stdout=log, stderr=subprocess.STDOUT)
    with (HERE / "build.log").open("a") as log:
        subprocess.run(["cmake", "--build", str(BUILD), "--target", "SPTAGLibStatic", "-j", "4"],
                       check=True, stdout=log, stderr=subprocess.STDOUT)
    command = ["g++", "-std=c++20", "-O3", "-DNDEBUG", "-fopenmp", "-fno-omit-frame-pointer",
               "-DTBB", "-DROCKSDB", "-DTIKV", "-DNUMA", "-I", str(ROOT / "AnnService"),
               "-I", str(ROOT / "ThirdParty/kvproto/generated"), str(HERE / "bench.cpp"),
               "-o", str(HERE / "nativebench"), str(ROOT / "Release/libSPTAGLibStatic.a"),
               str(ROOT / "Release/libDistanceUtils.a"), "-lrocksdb", "-lzstd",
               "-lboost_system", "-lboost_thread", "-lboost_serialization", "-lboost_wserialization",
               "-lboost_regex", "-lboost_filesystem", "-ltbb", "-lnuma", "-ldl", "-pthread", "-lrt", "-lm",
               *subprocess.check_output(["pkg-config", "--libs", "grpc++", "protobuf"], text=True).split()]
    save(HERE / "configs/link-command.json", command)
    with (HERE / "link.log").open("a") as log:
        subprocess.run(command, check=True, stdout=log, stderr=subprocess.STDOUT)
    originals = subprocess.check_output(["git", "ls-tree", "-r", "--name-only", COMMIT], cwd=REPO, text=True).splitlines()
    changes = {}
    for name in originals:
        path = ROOT / name
        if not path.is_file():
            continue
        before = subprocess.check_output(["git", "rev-parse", f"{COMMIT}:{name}"], cwd=REPO, text=True).strip()
        after = subprocess.check_output(["git", "hash-object", str(path)], cwd=REPO, text=True).strip()
        if before != after:
            changes[name] = sha(path)
    save(HERE / "configs/source-modifications.json", changes)
    with (HERE / "compatibility-complete.patch").open("w") as patchout:
        for name in changes:
            original = HERE / "original-file"
            original.write_bytes(subprocess.check_output(["git", "show", f"{COMMIT}:{name}"], cwd=REPO))
            result = subprocess.run(["diff", "-u", "--label", "a/" + name, "--label", "b/" + name,
                                     str(original), str(ROOT / name)], stdout=patchout)
            assert result.returncode == 1
            original.unlink()
    save(HERE / "configs/build-provenance.json", {
        "commit": COMMIT, "transport_optimization_ancestor": "95bcb20f48f7864072f9443ec91027875382b722",
        "source_archive_sha256": sha(archive), "binary_sha256": sha(HERE / "nativebench"),
        "native_archive_sha256": sha(ROOT / "Release/libSPTAGLibStatic.a"),
        "compatibility_patch_sha256": sha(HERE / "compatibility-complete.patch"),
        "implementation": "Original RocksDBIO, FileIO and TiKVIO; no shared posting adapters",
        "transport": "Unmodified historical 16 independent gRPC channels, 8 CompletionQueues",
    })


if __name__ == "__main__":
    main()
