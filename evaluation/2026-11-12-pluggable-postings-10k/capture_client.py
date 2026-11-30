#!/usr/bin/env python3
"""Preserve the measured executable and exact local dependency identity after all timed work."""
import json
import platform
import re
import shutil
import subprocess
import sys
from pathlib import Path

import numpy as np

from run import HERE, digest, save


def main():
    config = json.loads((HERE / "configs/campaign.json").read_text())
    identity = json.loads((HERE / "configs/identity.json").read_text())
    binary = Path(config["binary"])
    assert digest(binary) == identity["binary_sha256"]
    target = HERE / "configs/postingbackendperf"
    if target.exists():
        assert digest(target) == identity["binary_sha256"]
    else:
        shutil.copy2(binary, target)
    dependencies = subprocess.check_output(["ldd", binary], text=True)
    libraries = {}
    for line in dependencies.splitlines():
        match = re.search(r"=> (/\S+)|^\s*(/\S+)", line)
        if match:
            path = Path(next(group for group in match.groups() if group))
            libraries[str(path)] = {"resolved": str(path.resolve()), "sha256": digest(path)}
    versions = {name: subprocess.check_output(command, text=True, stderr=subprocess.STDOUT)
                for name, command in {
                    "compiler": ["g++", "--version"], "cmake": ["cmake", "--version"],
                    "ninja": ["ninja", "--version"], "libc": ["ldd", "--version"]}.items()}
    save(HERE / "configs/client-environment.json", {
        "executable_sha256": identity["binary_sha256"],
        "preserved_executable": "configs/postingbackendperf",
        "dependency_ldd": dependencies, "dependency_sha256": libraries,
        "tool_versions": versions, "python": sys.version, "numpy": np.__version__,
        "platform": platform.uname()._asdict(),
        "selected_environment": config["environment"],
        "actual_runtime_nice_affinity": "raw/r*/client-runtime.json",
        "scope": "Capture after timing; executable hash must equal pre-campaign identity."})
    print(f"Preserved measured binary and SHA256 identity for {len(libraries)} linked libraries.")


if __name__ == "__main__":
    main()
