#!/usr/bin/env python3
"""Publish only a complete offline-verified campaign, separate server accounting and checksums."""
import json
import os
from collections import Counter
from pathlib import Path
import re
import subprocess
import socket
import time

from prepare import HERE, ROOT, REPO, ENV, save, sha


def cpu(value):
    return {key: int(number) for key, number in (row.split() for row in value.splitlines())}


def io_totals(text):
    values = Counter()
    for line in text.splitlines():
        for field in line.split()[1:]:
            key, value = field.split("=", 1)
            values[key] += int(value)
    return values


def archive_server_log(directory, case, kind, logfile):
    from cluster import select
    from run import compress
    target = directory / "raw" / (kind + ".log.gz")
    try:
        compress(logfile, target)
    except PermissionError:
        rows = [row for row in select(case).owned() if row["Name"].endswith("-" + kind)]
        assert len(rows) == 1 and not rows[0]["State"]["Running"]
        row = rows[0]
        mounts = [mount for mount in row["Mounts"]
                  if logfile.is_relative_to(Path(mount["Source"]))]
        assert len(mounts) == 1
        mount = mounts[0]
        inside = Path(mount["Destination"]) / logfile.relative_to(mount["Source"])
        copied = directory / "raw" / (kind + ".log-source-copy")
        assert not copied.exists()
        argv = ["docker", "cp", f"{row['Id']}:{inside}", str(copied)]
        subprocess.run(argv, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        assert copied.stat().st_uid == os.geteuid()
        compress(copied, target)
        copied.unlink()
        save(directory / "raw" / (kind + "-log-capture.json"),
             dict(time=time.time(), argv=argv, container_stopped=True,
                  reason="Owned bind-mounted server log not readable by host user; docker cp only, "
                         "no chmod/chown, service restart or data modification"))


def aggregate_container(lifecycles, name):
    pairs = [(row["start"]["containers"][name], row["end"]["containers"][name]) for row in lifecycles]
    is_tikv = name.endswith("-tikv")
    for initial, final in pairs:
        assert int(final["memory.max"]) == (12 if is_tikv else 2) << 30
        assert final["cpu.max"] == ("800000 100000" if is_tikv else "200000 100000")
        assert cpu(final["cpu.stat"])["usage_usec"] >= cpu(initial["cpu.stat"])["usage_usec"]
    events, io = Counter(), Counter()
    for initial, final in pairs:
        events.update(cpu(final["memory.events"]))
        before, after = io_totals(initial["io.stat"]), io_totals(final["io.stat"])
        delta = {key: value-before.get(key, 0) for key, value in after.items()}
        assert all(value >= 0 for value in delta.values())
        io.update(delta)
    return dict(
        memory_limit_bytes=int(pairs[-1][1]["memory.max"]), cpu_quota=pairs[-1][1]["cpu.max"],
        memory_peak_bytes=max(int(final["memory.peak"]) for _, final in pairs),
        memory_end_bytes=int(pairs[-1][1]["memory.current"]),
        memory_events="\n".join(f"{key} {value}" for key, value in sorted(events.items())),
        cpu_usage_seconds=sum(cpu(final["cpu.stat"])["usage_usec"]-cpu(initial["cpu.stat"])["usage_usec"]
                              for initial, final in pairs)/1e6,
        io_usage=dict(io), lifecycle_count=len(pairs),
        scope="Sums of individual server cgroup lifecycles, including excluded import/recovery/Close/"
              "retirement/verification; counters are never subtracted across restart resets. "
              "Complete per-lifecycle start/end and perphase5s samples retained.")


def write_manifest(include_finalizer=False):
    manifest = HERE / "artifacts.sha256"
    live = {HERE / "finalizer.log", HERE / "raw/finalizer-state.json"}
    manifest.write_text("".join(
        f"{sha(path)}  {path.relative_to(HERE)}\n" for path in sorted(HERE.rglob("*"))
        if path.is_file() and path != manifest and "__pycache__" not in path.parts
        and path.name != "campaign.log" and "build-scratch" not in path.parts
        and (include_finalizer or path not in live)))
    subprocess.run(["sha256sum", "--quiet", "-c", "artifacts.sha256"], cwd=HERE, check=True)


def rpc_accounting(allow_incomplete=False):
    samples, errors, runs = [], [], {}
    with (HERE / "raw/server-request-counters.jsonl").open() as stream:
        for line in stream:
            row = json.loads(line)
            if "observation_error" in row:
                errors.append(row)
            if "counters" not in row:
                continue
            samples.append(row)
            epoch = row["container_id"] + "@" + row.get("server_started_at", "legacy-primary")
            run = runs.setdefault(epoch, dict(
                case=row["case"], container_id=row["container_id"],
                server_started_at=row.get("server_started_at"),
                first_sample=row["time"], last_sample=row["time"], max_counters={}))
            run["last_sample"] = row["time"]
            for key, value in row["counters"].items():
                run["max_counters"][key] = max(run["max_counters"].get(key, 0), value)
    windows = {}
    for job in json.loads((HERE / "raw/jobs.json").read_text()):
        if job["backend"] != "tikv":
            continue
        case = ("native" if job["mode"] == "native" else
                f"shared{job['tenants']}-r{job['repetition']}-{job['mode']}")
        phases = json.loads((HERE / "raw" / job["label"] / "phase-times.json").read_text())
        applicable = [row for row in samples if row["case"] == case and "sample_end" in row]
        before = max((row for row in applicable if row["sample_end"] <= phases["pass-0-start"]),
                     key=lambda row: row["time"])
        after = min((row for row in applicable if row["time"] >= phases["pass-3-done"]),
                    key=lambda row: row["time"])
        assert before["container_id"] == after["container_id"]
        assert before.get("server_started_at") == after.get("server_started_at")
        keys = before["counters"].keys() | after["counters"].keys()
        differences = {key: after["counters"].get(key, 0) - before["counters"].get(key, 0) for key in keys}
        windows[job["label"]] = dict(
            case=case, container_id=before["container_id"], first_warmup=phases["pass-0-start"],
            last_measurement_end=phases["pass-3-done"], sample_before_end=before["sample_end"],
            sample_after_start=after["time"], sample_after_end=after["sample_end"],
            observed_counter_differences=differences,
            reset_or_disappeared_series={key: value for key, value in differences.items() if value < 0})
    expected = sum(job["backend"] == "tikv" for job in json.loads((HERE / "raw/jobs.json").read_text()))
    assert len(windows) == expected
    if not allow_incomplete:
        assert len(windows) == 15
    failed = [row for row in json.loads((HERE / "raw/commands.json").read_text())
              if row["returncode"] != 0 or "error" in row]
    save(HERE / "rpc-accounting.json", dict(
        scope="Owned-server per-process-epoch maximum RPC/error counters include observed import/recovery/query/Close/retirement. "
              "Windows bracket excluded warmups and measured passes at approximately5s cadence, may include "
              "adjacent excluded Close/checkpoint traffic and exporter lag; not exact client retry counts.",
        coverage=f"Capture began during excluded first conversion; {len(windows)} successful TiKV query processes "
                 "have complete bracketing samples. Failed attempts retain cumulative server counters, "
                 "raw phase markers and resource samples, but no certified complete query window.",
        runs=runs, query_process_windows=windows, failed_processes=failed, observation_errors=errors))


def accounting(allow_incomplete=False):
    from cluster import select
    owned = []
    for directory in sorted((HERE / "clusters").iterdir()):
        owned.extend(dict(id=row["Id"], name=row["Name"], running=row["State"]["Running"])
                     for row in select(directory.name).owned())
    assert not any(row["running"] for row in owned), "Owned services still running"
    ports = {}
    for port in (35391, 35401, 31761, 31781):
        with socket.socket() as test:
            test.settimeout(1)
            ports[str(port)] = test.connect_ex(("127.0.0.1", port)) != 0
    save(HERE / "validation/final-owned-services.json",
         dict(time=time.time(), containers=owned, ports_closed=ports, all_owned_stopped=True))
    assert all(ports.values()), "Dedicated ports not closed; do not modify any unrelated occupant"
    failure_path = HERE / "failure-accounting.json"
    failures = json.loads(failure_path.read_text())
    failures["preparation_failures"] = [
        r for r in json.loads((HERE / "raw/preparation-commands.json").read_text()) if r["returncode"]]
    failures["cluster_lifecycle_failures"] = [
        json.loads(path.read_text()) for path in (HERE / "clusters").glob("*/raw/initial-create-failure.json")]
    failures["excluded_orchestration_recoveries"] = {
        name: json.loads((HERE / "validation" / name).read_text())
        for name in ("native-verifier-preparation-recovery.json", "native-physical-allocation-delta.json")}
    failures["build_warning_logs"] = {
        str(path.relative_to(HERE)): dict(
            hash_table_growth_messages=path.read_text().count("Hash table is full!"),
            warning_error_lines=len(re.findall(r"^\[[345]\]", path.read_text(), re.M)))
        for path in (HERE / "raw").glob("build-managed-*-attempt*.log")}
    failures["build_warning_interpretation"] = (
        "Existing graph-build workspace hash tables can grow automatically; messages retained, "
        "no search/head/posting budgets changed. Query-process warnings remain fatal.")
    failures["query_process_completion_fraction"] = (
        failures["complete_processes"] / (failures["complete_processes"] + len(failures["failed_processes"])))
    save(failure_path, failures)
    servers = {}
    for directory in sorted((HERE / "clusters").iterdir()):
        case = directory.name
        stopped = json.loads((directory / "raw/cluster-stopped.json").read_text())
        assert stopped["ports_closed"] and not stopped["running"]
        end = json.loads((directory / "raw/cluster-final.json").read_text())
        start = json.loads((directory / "raw/cluster-start.json").read_text())
        history_path = directory / "raw/lifecycle-history.json"
        history = json.loads(history_path.read_text()) if history_path.exists() else []
        lifecycles = [dict(purpose=entry["purpose"], start=entry["files"]["cluster-start.json"],
                           end=entry["files"]["cluster-final.json"],
                           stopped=entry["files"]["cluster-stopped.json"]) for entry in history]
        purpose_path = directory / "raw/active-lifecycle-purpose.json"
        purpose = json.loads(purpose_path.read_text())["purpose"] if purpose_path.exists() else "primary-import-and-query"
        lifecycles.append(dict(purpose=purpose, start=start, end=end, stopped=stopped))
        assert all(life["stopped"]["ports_closed"] and not life["stopped"]["running"] for life in lifecycles)
        row = dict(region_count_start=lifecycles[0]["start"]["region_count"],
                   region_count_end=end["region_count"], stopped=stopped, containers={}, lifecycles=lifecycles)
        for name, value in end["containers"].items():
            row["containers"][name] = aggregate_container(lifecycles, name)
        servers[case] = row
        assert 'capacity = "3GB"' in (directory / "configs/tikv.toml").read_text()
        replication = json.loads((directory / "configs/pd-replication.json").read_text())["actual"]["replication"]
        assert replication["max-replicas"] == 1
        for kind in ("pd", "tikv"):
            logfile = ROOT / "clusters" / case / "cluster" / kind / f"{kind}.log"
            if logfile.exists():
                archive_server_log(directory, case, kind, logfile)
    save(HERE / "server-accounting.json", servers)
    pressure = {}
    for case, row in servers.items():
        pressure[case] = {name: dict(
            memory_peak_bytes=value["memory_peak_bytes"], memory_limit_bytes=value["memory_limit_bytes"],
            memory_events=value["memory_events"]) for name, value in row["containers"].items()}
        pressure[case]["individual_lifecycles"] = [
            dict(purpose=life["purpose"], containers={
                name: dict(memory_peak_bytes=int(value["memory.peak"]),
                           memory_limit_bytes=int(value["memory.max"]), memory_events=value["memory.events"])
                for name, value in life["end"]["containers"].items()}) for life in row["lifecycles"]]
    save(HERE / "memory-pressure.json", pressure)
    rpc_accounting(allow_incomplete)
    return servers


def main():
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    subprocess.run(["python3", HERE / "capture_sources.py"], env=ENV, check=True)
    subprocess.run(["python3", HERE / "analyze.py"], env=ENV, check=True)
    results = json.loads((HERE / "results.json").read_text())
    assert len(results["settings"]) == 15 and results["campaign_complete"]
    accounting()
    table = ["| Setting | Median QPS | Range (6 rounds) | Recall@5 | p99 ms |",
             "|---|---:|---:|---:|---:|"]
    order = [row["name"] for row in json.loads((HERE / "configs/campaign.json").read_text())["settings"]]
    for name in order:
        value = results["settings"][name]
        table.append(f"| {name} | {value['median_qps']:.1f} | {value['min_qps']:.1f}–{value['max_qps']:.1f} | "
                     f"{value['recall_at5']*100:.3f}% | {value['median_p99_ms']:.2f} |")
    rendered = "\n".join(table)
    readme = f"""# SIFT10M: all15 native/shared backend settings

Verified45 independent query processes,90 measured full10K rounds; each measured
pass preceded by a separate excluded full10K warmup. C16,TopK5,UInt8/128D,
squared-L2,two posting layers,4/4/4,MaxCheck4096. Total10M vectors in both layouts;
32 tenants have312500 vectors each. Real first10M SIFT,not generated data.

{rendered}

## Verification and limits

- **{results['verified_query_rows']:,} query rows and {results['verified_answer_rows']:,}
  answer rows** verified,including all warmups. Exact ordered VID/rank/float-distance
  bits match across every pass,rep,path and backend within each layout; native1
  matches shared1. Returned distances and frozen membership checked against input.
- Exhaustive AVX2 integer truth for all assigned queries; independent fullscan
  NumPy checks per partition. Recall uses distance-multiset intersection for ties;
  strict ID recall is also in `results.json` and `summary.csv`.
- Same frozen graphs/postings per layout,import/readback manifests match. Both
  local version-map layers and all loaded head/IDmap hashes match. No per-backend
  ANN rebuild. Fresh graph build/import/startup times are separate preparation
  records,not query timing. Current managed defaults/profile,**not full11-09
  reproduction**: historical10M MaxCheck8192 differs from this4096 protocol.
- Native is actual pre-tenant539f6a60 with archived compatibility patches,not
  the new adapter. TiKV uses intended **DistributedVersionMap=true**,exact
  imported/readback versions and16connections/8CQ. This adds remote version work
  versus shared local maps; the defective native local-map diagnostic was not run.
  The shared client is unchanged/unoptimized: this is not a client-pool-only
  or version-map-only experiment.
- An excluded preparation-verifier race between independent read-only/writable
  RocksDB instances was fixed in a standalone readback helper,not native query code.
  Complete native conversion/Get manifests match; failure and recovery evidence
  is in `validation/native-verifier-preparation-recovery.json`.
- Direct preallocation is outside timing; manager allocation/copy is inside its
  API call. All stats pointers null. In-process C++ query entrypoints,not
  network-service latency or isolated manager overhead.1vs32 uses different
  graphs/search work,not a scaling claim.
- Shared24vCPU/216GiB host; client CPUs0–15,nice10,OMP8/BLAS1 verified live.
  RocksDB3GiB cache+OS cache; FILEIO O_DIRECT,no application data cache.
  TiKV8CPU/12GiB hardcap/3GiB cache,PD2CPU/2GiB,replica1. No cacheflush or hosttuning.
  Fresh dedicated TiKV cluster per shared queryprocess/conversionlayout/native fixture. Owned generations retired after
  exit using ownership-checked scoped removal and second empty scan; portable
  immutable images retained. Fresh per-process stores also prevent cumulative
  empty-region/tombstone history; no duplicate10M namespaces.
- Strict zero compaction/flush/pending/immutable and stable region-epoch gate:
  TiKV12x5s and minimum90s after restore; full10K warmup then separately measured.
  All statuses/warnings fatal,no automatic search reruns. See
  `failure-accounting.json`,`memory-pressure.json`,and
  `validation/region-topology-changes.json` for actual errors/pressure/topology.
- `rpc-accounting.json` and raw5s owned-server request/error counters bracket all
  TiKV query processes. Counts include handled/internal activity,not just fatal
  API outcomes; adjacent excluded Close traffic/exporter lag preclude exact
  client-retry or perpass request counts.
- Client CPU/RSS/I/O is perbatch; server cgroup CPU/RSS/I/O separate5s samples
  and cumulative accounting (including startup,Close checkpoint,cleanup and
  verification outside query timing). Server I/O is not client I/O;5s sampling is not
  exact perpass device accounting. Native client write_bytes includes its4KiB
  pass-start evidence marker outside the wall timer,not posting maintenance.
  Native FILEIO's identical sparse-mapping rewrite allocated one extra4KiB
  outside timing; original/final content hashes and logical sizes still match.
  Short fixed10K serving comparison,not
  production capacity. Only exact owned containers stopped; portsclosed verified.

## Reproduce / retained artifacts

`python3 build.py; python3 prepare.py; python3 run.py; python3 analyze.py; python3 publish.py`

Run from this directory or pass repository-relative script paths. Independent
reruns need fresh campaignroot/containernames/ports; never overwrite existing
raw evidence. `analyze.py` verifies all45 processes offline without live servers.
`artifacts.sha256` covers scripts/config/sources/raw/analysis. Large immutable
fixtures and input partitions remain at `{ROOT}`; logical/hash manifests in
`inputs/`,`configs/`,`validation/`. No old fixtures were deleted.
"""
    (HERE / "README.md").write_text(readme)
    index = REPO / "evaluation/README.md"
    text = index.read_text()
    link = "2026-11-12-sift10m-all-backends"
    if link not in text:
        row = f"| [2026-11-12 SIFT10M ALL15 native/shared backends]({link}/README.md) | " \
              "Frozen total10M/1 and10M/32; native3 plus shared3×direct/managed×1/32; " \
              "full10K/C16/TopK5/two layers/4-4-4/MaxCheck4096 | " \
              "45 processes /90 measured passes;1.8M queries /9M exact answers; " \
              "within-layout ordered parity including native1/shared1; " \
              "native TiKV intended distributed versions; fixed-budget fresh clusters,owned services stopped |\n"
        anchor = "| --- | --- | --- |\n"
        assert anchor in text
        text = text.replace(anchor, anchor + row, 1)
        index.write_text(text)
    design = REPO / "docs/MultiTenantDesign.md"
    text = design.read_text()
    heading = "## SIFT10M ALL15 backend comparison (2026-11-12)"
    section = f"""{heading}

完整15设置：原始 pre-tenant native RocksDB/FILEIO/TiKV 各1个10M；
新 shared 三后端 direct/managed ×1/32 tenants。总量均10M，
32个分区各312500；原始完整10K查询、TopK5/C16、UInt8/128D squared-L2、
两层、4/4/4、MaxCheck4096，每设置3进程×2实测轮，每轮前单独排除10K warmup。
这是当前参数的只读冻结比较，不是历史MaxCheck8192的完整11-09复现。

{rendered}

全部45进程成功，{results['verified_query_rows']:,}查询行/
{results['verified_answer_rows']:,}答案行验证；同layout跨进程/轮次/路径/后端
有序VID及距离bits完全一致，native1与shared1一致。冻结graph、posting、
两层版本图一致；完整assigned-query exhaustive truth，另有NumPy独立全扫核对。
native TiKV使用原始预期DistributedVersionMap=true，额外远程版本检查，
16连接/8CQ；没有重复有缺陷的local-map诊断，也没修补native来美化结果。
shared client保持当前未优化实现，非单独client-pool/version-map变量实验。
direct预分配与manager内部allocation不同，只比较进程内C++ API end-to-end，非网络服务延迟；
1vs32搜索工作不同，不解释为纯overhead/scaling。
TiKV每shared查询进程及转换layout/native fixture独立fresh cluster，固定8CPU/12GiB/3GiB cache；
逐进程ownership-checked清理已登记无用generation，避免累积10M副本。
客户端和server资源分开记录，错误/内存压力/region epoch变化均保留，
最后仅停止本任务owned容器并验证端口关闭。共享宿主上的短10K对比不代表生产容量。

完整协议、6轮范围、raw答案/延迟、CPU/RSS/I/O、失败与资源限制、
offline analyzer及校验和见
[`evaluation/2026-11-12-sift10m-all-backends`](../evaluation/2026-11-12-sift10m-all-backends/README.md)。
"""
    if heading in text:
        start = text.index(heading)
        following = re.search(r"^## ", text[start + len(heading):], re.MULTILINE)
        end = start + len(heading) + following.start() if following else len(text)
        text = text[:start].rstrip() + "\n\n" + section + "\n" + text[end:]
    else:
        text += "\n\n" + section
    design.write_text(text)
    write_manifest()
    print("Published complete verified15-setting campaign; all ownedclusters stopped.")


if __name__ == "__main__":
    main()
