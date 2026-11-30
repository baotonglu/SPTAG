#!/usr/bin/env python3
"""Relink only the diagnostic adapter object; leave production builds untouched."""
import json
from pathlib import Path
import shlex
import subprocess

import run

BUILD = Path("/home/baotonglu/.copilot/session-state/bdc176fc-dad0-4047-b20e-44617f35d16f/files/backend-integration-build")
commands = json.loads(subprocess.check_output(["ninja", "-C", BUILD, "-t", "compdb"], text=True))
row = next(r for r in commands if r["file"].endswith("/SharedRocksDB.cpp"))
compile = shlex.split(row["command"])
compile[compile.index("-o") + 1] = str(run.HERE / "cached_keys.o")
compile[-1] = str(run.HERE / "cached_keys.cpp")
for option in ("-MT", "-MF"):
    if option in compile:
        p = compile.index(option)
        del compile[p:p+2]
compile = [v for v in compile if v != "-MD"]
link = shlex.split(subprocess.check_output(
    ["ninja", "-C", BUILD, "-t", "commands", "postingbackendperf"], text=True).splitlines()[-1])
if link[:2] == [":", "&&"]:
    link = link[2:]
if "&&" in link:
    link = link[:link.index("&&")]
link[link.index("-o")+1] = str(run.HERE / "cached-key-bench")
link = [str(BUILD / v) if v.endswith((".o", ".a")) and not Path(v).is_absolute() else v for v in link]
p = next(i for i, v in enumerate(link) if v.endswith("/libSPTAGLibStatic.a"))
link.insert(p, str(run.HERE / "cached_keys.o"))
run.save(run.HERE / "cached-key-build.json", dict(compile=compile, link=link,
    source_sha256=run.sha(run.HERE / "cached_keys.cpp"),
    baseline_source_sha256=run.sha(run.REPO / "AnnService/src/Core/SPANN/SharedRocksDB.cpp")))
for command in (compile, link):
    subprocess.run(command, cwd=BUILD, check=True)
run.save(run.HERE / "cached-key-binary.json", dict(sha256=run.sha(run.HERE / "cached-key-bench")))
