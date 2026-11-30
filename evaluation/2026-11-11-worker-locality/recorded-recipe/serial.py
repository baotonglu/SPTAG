import csv
import hashlib
import json
from pathlib import Path

import controls

HERE=Path(__file__).resolve().parent


def main():
    controls.BIN_PREFIX="serial-"
    cases=[("serial1-tls",1,"0-15",""),("serial16-tls",16,"0-15",""),
           ("serial16-pool-both-cpu2",16,"0-1,3-15","both")]
    controls.save(HERE/"serial-method.json",dict(cases=cases,repetitions=3,warmup_s=5,measurement_s=8,
        binary_sha256=hashlib.sha256((HERE/"bin/serial-driver").read_bytes()).hexdigest(),
        transport="None. Caller posts one Manager::Search to an in-process boost::asio::thread_pool and synchronously waits on its future. C1 throughout."))
    for repeat in range(1,4):
        order=cases[repeat-1:]+cases[:repeat-1]
        for label,workers,cpus,pool in order:
            name=f"{label}-r{repeat}"
            controls.ENV["DIAG_SERIAL_WORKERS"]=str(workers)
            controls.ENV["DIAG_WORKSPACE_POOL"]=pool
            controls.ENV.pop("DIAG_SEARCH_CPU",None)
            if label.endswith("-cpu2"):
                controls.ENV["DIAG_SEARCH_CPU"]="2"
            controls.query(name,HERE/"node",cpus,"tenant")
            rows=list(csv.DictReader((HERE/"jobs"/name/"profile.csv").open()))
            x=[r for r in rows if r["kind"]=="X" and r["phase"]=="1"]
            assert x
            if label.endswith("-cpu2"):
                assert {r["cpu"] for r in x}=={"2"}
            assert {int(r["resource"]) for r in rows if r["kind"]=="W"}=={int(pool=="both")}
            print(name,"search threads",len({r["tid"] for r in x}),flush=True)
    controls.save(HERE/"serial-complete.json",dict(windows=len(cases)*3))


if __name__=="__main__":
    main()
