import hashlib
import csv
import json
from pathlib import Path

import controls

HERE = Path(__file__).resolve().parent


def validate_controls(name, workers, pool, pinned):
    profile=HERE/("servers" if workers else "jobs")/name/"profile.csv"
    rows=list(csv.DictReader(profile.open()))
    w=[r for r in rows if r["kind"]=="W"]
    h=[r for r in rows if r["kind"]=="H"]
    assert w and h
    assert {int(r["resource"]) for r in w}=={int(pool in ("spann","both"))}
    assert {int(r["resource"]) for r in h}=={int(pool in ("head","both"))}
    if pool in ("spann","both"):
        assert len({r["t3"] for r in w})==1
    if pool in ("head","both"):
        assert len({r["t3"] for r in h})==1
    if pinned:
        assert {int(r["cpu"]) for r in rows if r["kind"]=="S"}=={2}
    print(name,"verified factories",pool or "TLS","SPANN workspaces",len({r["t3"] for r in w}),
          "head workspaces",len({r["t3"] for r in h}),flush=True)


def main():
    controls.BIN_PREFIX = "stage-"
    cases = [("inproc-tls", 0, "0-15", ""),
             ("rpc1-tls", 1, "0-15", ""),
             ("rpc16-tls", 16, "0-15", ""),
             ("rpc1-tls-cpu2", 1, "0-1,3-15", ""),
             ("rpc16-tls-cpu2", 16, "0-1,3-15", ""),
             ("rpc16-pool-spann", 16, "0-15", "spann"),
             ("rpc16-pool-head", 16, "0-15", "head"),
             ("rpc16-pool-both", 16, "0-15", "both"),
             ("rpc16-pool-both-cpu2", 16, "0-1,3-15", "both")]
    controls.save(HERE / "stage-method-v2.json", dict(cases=cases, repetitions=3, warmup_s=5, measurement_s=8,
         binaries={name: hashlib.sha256((HERE / f"bin/stage-{name}").read_bytes()).hexdigest()
                   for name in ("server", "driver")}, core_archive_sha256=hashlib.sha256(
                       (HERE / "libcore-stage.a").read_bytes()).hexdigest(),
         instrumentation="I: SPANN alloc/head/disk/finalization; W: workspace get/init/setup/reuse; L: layer MultiGet/compute",
         workspace_ablation="Existing SharedPoolWorkSpaceFactory, applied after posting-store injection; actual factory RTTI and pointer identities verified",
         affinity="cpu2 cases pin search workers only to CPU2; socket/client/startup threads exclude CPU2"))
    for repeat in range(1,4):
        order=cases[repeat-1:]+cases[:repeat-1]
        for label,workers,cpus,pool in order:
            name=f"stage2-{label}-r{repeat}"
            done=HERE/"jobs"/name/"record.json"
            if done.exists() and json.loads(done.read_text())["returncode"]==0:
                if not workers or json.loads((HERE/"servers"/name/"record.json").read_text())["returncode"]==0:
                    continue
                raise RuntimeError(name)
            controls.ENV["DIAG_WORKSPACE_POOL"]=pool
            controls.ENV.pop("DIAG_SEARCH_CPU",None)
            if label.endswith("-cpu2"):
                controls.ENV["DIAG_SEARCH_CPU"]="2"
            if workers:
                with controls.server(name,workers,cpus) as endpoint:
                    controls.query(name,endpoint,cpus,"client")
            else:
                controls.query(name,HERE/"node",cpus,"tenant")
            validate_controls(name,workers,pool,label.endswith("-cpu2"))
    controls.save(HERE/"stage-complete-v2.json",dict(windows=len(cases)*3))


if __name__=="__main__":
    main()
