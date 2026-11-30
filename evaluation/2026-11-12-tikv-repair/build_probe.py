#!/usr/bin/env python3
"""Use the existing benchmark's exact compiler/linker flags for a read-only diagnostic."""
import json
from pathlib import Path
import shlex
import subprocess
import sys

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
BUILD = Path("/home/baotonglu/.copilot/session-state/bdc176fc-dad0-4047-b20e-44617f35d16f/files/backend-integration-build")
label = sys.argv[1]
source = Path(sys.argv[2]).resolve()
assert source.is_file()
snapshot = HERE / (label + "-source.cpp")
assert not snapshot.exists()
snapshot.write_bytes(source.read_bytes())
source = snapshot
commands = subprocess.check_output(["ninja", "-C", BUILD, "-t", "commands", "postingbackendperf"], text=True).splitlines()
compile_line = next(line for line in commands if " -c " + str(REPO / "Test/posting_backend_perf.cpp") in line)
link_line = next(line for line in commands if " -o " + str(REPO / "Release/postingbackendperf") + " " in line)
compile_args = shlex.split(compile_line)
old_object = compile_args[compile_args.index("-o") + 1]
obj = HERE / (label + ".o")
compile_args[compile_args.index("-o") + 1] = str(obj)
compile_args[compile_args.index("-c") + 1] = str(HERE / "RetainedReadProbe.cpp")
compile_args.append('-DTIKV_PROBE_SOURCE="' + str(source) + '"')
compile_args.append("-I" + str(REPO))
compile_args.append("-I" + str(REPO / "Test"))
tokens = shlex.split(link_line)
assert tokens[:2] == [":", "&&"] and tokens[-2:] == ["&&", ":"]
link_args = tokens[2:-2]
link_args[link_args.index("-o") + 1] = str(HERE / label)
link_args[link_args.index(old_object)] = str(obj)
(HERE / (label + "-build.json")).write_text(json.dumps([compile_args, link_args], indent=2))
subprocess.run(compile_args, cwd=BUILD, check=True)
subprocess.run(link_args, cwd=BUILD, check=True)
obj.unlink()
