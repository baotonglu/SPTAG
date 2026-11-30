#!/usr/bin/env python3
"""Publish verified successes and explicit failures, never a successful ALL15 claim."""
import json
import os
import re
import subprocess
from datetime import datetime, timezone

from prepare import HERE, ROOT, REPO, ENV, save, sha
from publish import accounting, write_manifest


def main():
    os.sched_setaffinity(0, range(16))
    os.setpriority(os.PRIO_PROCESS, 0, 10)
    subprocess.run(["python3", HERE / "recover_evidence.py"], env=ENV, check=True)
    subprocess.run(["python3", HERE / "capture_sources.py"], env=ENV, check=True)
    subprocess.run(["python3", HERE / "analyze.py", "--allow-incomplete"], env=ENV, check=True)
    result = json.loads((HERE / "results.json").read_text())
    assert not result["campaign_complete"], "Use the strict complete publisher for a complete campaign"
    servers = accounting(allow_incomplete=True)
    save(HERE / "configs/publication.json", dict(
        published_at=datetime.now(timezone.utc).isoformat(), campaign_complete=False,
        complete_settings=result["complete_settings"], verified_processes=result["verified_processes"],
        attempted_processes=result["attempted_processes"],
        requested_all15_goal_unmet_for=result["requested_all15_goal_unmet_for"]))
    config = json.loads((HERE / "configs/campaign.json").read_text())
    table = ["| Setting | Status / verified rounds | Median QPS | Range | Recall@5 | p99 ms |",
             "|---|---|---:|---:|---:|---:|"]
    for setting in config["settings"]:
        name = setting["name"]
        row = result["settings"][name]
        if row["status"] == "complete":
            table.append(f"| {name} | complete 6/6 | {row['median_qps']:.1f} | "
                         f"{row['min_qps']:.1f}–{row['max_qps']:.1f} | "
                         f"{row['recall_at5']*100:.3f}% | {row['median_p99_ms']:.2f} |")
        else:
            table.append(f"| {name} | **{row['status']} {row['verified_rounds']}/6** | N/A | N/A | N/A | N/A |")
    rendered = "\n".join(table)
    evidence = json.loads((HERE / "validation/failed-query-evidence.json").read_text())
    failure_lines = []
    for label, row in evidence.items():
        phase = "warmup" if "pass-0-start" in row["phase_times"] else "startup/gate"
        regions = f"{row.get('region_count_before_go', 'N/A')}→{row.get('region_count_last', 'N/A')}"
        resources = row.get("resource_bracket", {}).get("containers", {})
        tikv = next((value for name, value in resources.items() if name.endswith("-tikv")), None)
        pressure = (f"TiKV memory at go {tikv['memory_before_go']/(1<<30):.3f} GiB, "
                    f"last {tikv['memory_last']/(1<<30):.3f} GiB, "
                    f"memory.max events +{tikv['memory_event_deltas'].get('max', 0)}, "
                    f"OOM kills +{tikv['memory_event_deltas'].get('oom_kill', 0)}"
                    if tikv else "no complete query resource bracket")
        failure_lines.append(f"- `{label}`: fatal {phase}, process exit {row['command']['returncode']}, "
                             f"SPTAG statuses {row['fatal_sptag_statuses']}; regions {regions}, "
                             f"{len(row.get('topology_changes_after_go', []))} observed post-go topology changes; "
                             f"{pressure}.")
    failure_text = "\n".join(failure_lines) or "- No fatal query process; see preparation failures for blocked startup."
    complete, processes = result["complete_settings"], result["verified_processes"]
    rounds = result["measured_rounds"]
    text = f"""# SIFT10M 15-setting campaign — incomplete

**{complete}/15 settings complete; {processes}/45 query processes and {rounds}/90 measured
full10K rounds verified.** Query processes were attempted for
{result['query_attempted_settings']}/15 settings. Missing/failed settings have **no
certified QPS or recall**. This is not a successful ALL15 result.

{rendered}

## Fatal attempts and fixed limits

{failure_text}

Failures are retained, not averaged away or silently rerun. Independent untried
managed/direct settings were attempted separately after a layout-stage failure;
`raw/independent-setting-decisions.json` records actual execution/skips.
Remaining originally planned repetitions were each attempted at most once;
no failed process label was rerun and no extra process beyond the planned45
was substituted for a failed one.
After a fatal profile failure, its remaining planned repetitions are explicitly
blocked rather than repeatedly restoring the same failing configuration.
The shared TiKV client retains its original four attempts and configured50ms
MultiGet budget. No production client fix, deadline/retry change, extra priming
pass or increased memory budget was used to obtain results. Reclaim pressure is
an observation, not proof of the precise transport failure cause. See
`validation/failed-query-evidence.json`, `failure-accounting.json`, raw client
logs, server request/error counters and region-epoch samples.
The original native TiKV setting completed under the same server cap; shared
client failures do not establish that the server cannot hold the10M fixture.

The original harness checks status before serializing that query: its failed
passes can retain only a successful CSV prefix, **not all worker statuses/answers**.
For remaining planned processes, isolated error-evidence drivers serialize all
existing status/result buffers after the timed interval, before fatal validation.
Attempted/buffer-slot flags distinguish unattempted queries or missing results;
raw failed/default buffers are not valid answers. Timed worker source and core
libraries are unchanged, verified in `configs/error-evidence-variants.json`.
No production client change. All incomplete/failed rows are excluded from metrics.
Full input queries, retained original failed outputs and all available raw
CSV/log/resource evidence remain available; no failed answers were fabricated.

## Protocol and verified scope

- Real first10M SIFT UInt8/128D, squared-L2, TopK5, C16, TWO posting layers,
 4/4/4, MaxCheck4096, SearchInternalResultNum64.32 contiguous312500-vector
 partitions total10M, not10M per tenant; query tenant=q%32. Current managed
 defaults, **not** historical10M/MaxCheck8192 full11-09 reproduction.
- Three processes × two measured passes per complete setting, each measured
 pass immediately preceded by a separate excluded full10K warmup. Stats null
 for all query APIs; direct preallocation outside timing vs manager
 allocation/copy inside. End-to-end in-process APIs, not pure manager overhead
 or network-service latency.1vs32 changes search work, not a scaling claim.
- **{result['verified_query_rows']:,} query rows / {result['verified_answer_rows']:,}
 answer rows** fully checked in completed processes, including warmups:
 exact ordered VID/rank/float-distance bits match within each layout across
 passes/repetitions/paths/backends. Native1/shared1 parity applies to completed
 processes only. Actual vector distances, membership, loaded graphs and BOTH
 local version layers checked. Failed settings have no corresponding parity claim.
- Full assigned-query exhaustive AVX2 integer truth for both layouts plus
 independent NumPy fullscans. Recall uses distance-multiset intersection for
 ties; strict VID recall and every individual measured round are retained in
 `results.json`/`summary.csv`.
- One frozen graph/posting set per layout, no backend-specific ANN rebuilding.
 Complete available import/readback manifests must match exactly; unavailable
 verification is explicitly marked. Native is actual archived pre-tenant
 539f6a60 code, not the shared adapter. Native TiKV uses intended
 DistributedVersionMap=true and16connections/8CQ, adding remote version work
 versus shared local maps. Import/post-query dense version verification is
 reported separately, never assumed from a query failure. No defective native
 local-map diagnostic was repeated.
- Excluded native preparation readback used one original RocksDBIO after a
 competing-reader/writer helper race;  Original native query binary retained unchanged. Native
 FILEIO's identical sparse-mapping rewrite allocated an extra4KiB outside
 timing, while logical sizes/content hashes remained equal. Both recoveries
 and original failures are retained under `validation/`.
- Shared24vCPU/216GiB host; client CPUs0–15, absolute nice10, OMP8/BLAS1 live
 checked. RocksDB3GiB cache+OS cache; FILEIO O_DIRECT/no app data cache.
 TiKV8CPU/12GiB hardcap/3GiB cache; PD2CPU/2GiB,replica1. No host tuning,
 cacheflush or unrelated service changes. Client perbatch CPU/RSS/I/O and
 server cgroup resources are separate;5s sampling is not exact perpass device I/O.
 A late-added owned-client `/proc` observer covers remaining managed attempts,
 including failed cases without batch CSVs; HWM/CPU/I/O counters and coverage
 gaps are explicit in `validation/failed-query-evidence.json`. Initial failed
 direct attempts have no completed client resource batch, not invented zeros.
- TiKV recovery/compaction/flush/pending/immutable metrics and region topology
 stable for12×5s and at least90s after load before full warmup. Fresh dedicated
 stores prevent cumulative namespaces. Known failed generations receive only
 ownership-checked scoped retirement plus repeated empty readback; see
 `validation/failed-generation-retirement.json`. Portable immutable images
 retained. Reopened cleanup/readback lifecycles have separate resource/RPC
 epochs, not reset counters presented as query totals.
- All {len(servers)} exact owned cluster cases stopped and ports closed,
 verified before publication. Shared-host short full10K results are not
 production capacity.

## Reproduction / evidence

`build.py`, `prepare.py`, `run.py` retain the original strict protocol.
`resume_independent.py <finished-controller-pid>` tries untried independent
settings and completes repetitions only while the profile remains successful;
failed profiles are blocked, never rerun. `recover_evidence.py` preserves failed markers;
 `cleanup_failed.py` only retires registered unused scopes / verifies native
 data. `analyze.py` remains strict by default and rejects incomplete campaigns;
 `analyze.py --allow-incomplete` explicitly verifies successful processes only.
`publish_incomplete.py` publishes this incomplete outcome.

Use fresh roots/names/ports for independent reruns; never overwrite existing
raw evidence. `artifacts.sha256` covers retained scripts, sources, configs,
inputs/manifests, raw records and offline analysis (live `campaign.log`,
pycache and build-scratch excluded). Large fixtures, original failed outputs,
real inputs and partitions remain at `{ROOT}`. No old campaign fixtures deleted.
"""
    (HERE / "README.md").write_text(text)
    index = REPO / "evaluation/README.md"
    existing = index.read_text()
    link = "2026-11-12-sift10m-all-backends"
    if link not in existing:
        line = f"| [2026-11-12 SIFT10M 15-setting campaign — incomplete]({link}/README.md) | " \
               "Frozen total10M/1 and10M/32; native3 + shared3×direct/managed×1/32; full10K/C16/TopK5/two layers/4-4-4/MaxCheck4096 | " \
               f"{complete}/15 complete settings; {processes}/45 processes, {rounds}/90 measured rounds; " \
               "fatal fixed-budget TiKV attempts retained, no QPS/recall for failed settings; owned services stopped |\n"
        anchor = "| --- | --- | --- |\n"
        assert anchor in existing
        index.write_text(existing.replace(anchor, anchor + line, 1))
    design = REPO / "docs/MultiTenantDesign.md"
    existing = design.read_text()
    heading = "## SIFT10M ALL15 backend comparison (2026-11-12)"
    section = f"""{heading}

目标15设置，当前仅 **{complete}/15设置完整成功**：{processes}/45进程、
{rounds}/90实测轮；失败/未完成的TiKV行不提供QPS或recall，不声称ALL15成功。
总10M，32分区各312500；完整10K查询，C16/TopK5/UInt8-128D squared-L2，
两层、4/4/4、MaxCheck4096；每实测轮前单独排除完整10K warmup。
这是当前参数的只读冻结比较，不是历史MaxCheck8192完整11-09复现。

{rendered}

已完成进程的{result['verified_query_rows']:,}查询行/
{result['verified_answer_rows']:,}答案行严格核验，同layout跨轮次/进程/路径/后端
有序VID与距离bits一致；失败进程不纳入该声明。完整exhaustive truth与NumPy
独立全扫核对，冻结graph/postings和两层local version map一致。
native TiKV使用预期DistributedVersionMap=true、16连接/8CQ，远程版本工作
与shared local map不同；没有重跑已知错误的native local-map诊断。
shared四次重试/50ms budget不变，未修补client、加大内存或额外预热来取得结果。
固定TiKV8CPU/12GiB/3GiB cache，PD2CPU/2GiB；实际失败、内存压力和region
epoch证据保留，不把reclaim观察当作已证实根因。只清理登记且已无用的owned
generation，所有本任务容器已停止、端口关闭。direct/managed是进程内API
end-to-end而非纯overhead；1vs32搜索工作不同，不作scaling声明。

完整协议、成功6轮范围、失败证据、client/server资源、offline analyzer和校验和见
[`evaluation/2026-11-12-sift10m-all-backends`](../evaluation/2026-11-12-sift10m-all-backends/README.md)。
"""
    if heading in existing:
        start = existing.index(heading)
        following = re.search(r"^## ", existing[start + len(heading):], re.M)
        end = start + len(heading) + following.start() if following else len(existing)
        existing = existing[:start].rstrip() + "\n\n" + section + "\n" + existing[end:]
    else:
        existing += "\n\n" + section
    design.write_text(existing)
    write_manifest()
    print(f"Published INCOMPLETE campaign: {complete}/15 settings; verified successes only; owned services stopped.")


if __name__ == "__main__":
    main()
