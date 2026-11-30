#!/usr/bin/env python3
"""Change only owned-copy posting representation, then verify every answer."""
import json
import subprocess

import run


def main():
    for kind in ("inline", "blob"):
        root = run.WORK / ("shared-" + kind)
        assert not root.exists()
        subprocess.run(["cp", "-a", "--reflink=auto", run.INPUT / "frozen-rocksdb-1", root], check=True)
        checkpoints = list(root.glob("checkpoint-*"))
        assert len(checkpoints) == 1
        log = run.HERE / ("compaction-" + kind + ".csv")
        command = ["nice", "-n", "10", "taskset", "-c", "0-3", run.HERE / "inspect",
                   "compact-inline" if kind == "inline" else "compact", checkpoints[0]]
        with log.open("x") as stream:
            subprocess.run(list(map(str, command)), stdout=stream, stderr=subprocess.STDOUT,
                           check=True, timeout=1800)
        digests = [line.split(",")[2:] for line in log.read_text().splitlines() if line.startswith("digest,")]
        assert len(digests) == 2 and digests[0] == digests[1], kind
    for repetition, kinds in enumerate((("original", "inline", "blob", "native"),
                                         ("native", "blob", "inline", "original"),
                                         ("inline", "original", "native", "blob"))):
        for kind in kinds:
            source = run.WORK / ("shared" if kind == "original" else "shared-" + kind)
            run.run(f"ab-r{repetition}-{kind}", "native" if kind == "native" else "direct", shared=source)
    for kind in ("inline", "blob"):
        run.run("profile-" + kind, "direct", profile=True, shared=run.WORK / ("shared-" + kind))
    after = run.frozen()
    before = json.loads((run.HERE / "frozen-before.json").read_text())
    assert before == after
    run.save(run.HERE / "frozen-after.json", after)
    run.save(run.HERE / "frozen-unchanged.json", dict(all_sha256_match=True, files=len(after)))


if __name__ == "__main__":
    main()
