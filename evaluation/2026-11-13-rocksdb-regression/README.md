# SIFT10M RocksDB regression: storage representation and read-path allocation

## What this investigation establishes

The original native and shared checkpoints have identical logical postings and
ANN inputs, but **not the same RocksDB physical representation**. Matching the
open options, 3 GiB cache capacity and posting hashes was insufficient to make
the old throughput difference a pure multi-tenancy-overhead measurement.

| Posting representation | Native frozen DB | Original shared checkpoint | Shared, compacted inline | Shared, compacted blob |
| --- | ---: | ---: | ---: | ---: |
| SST files | 11 | 374 | 142 | 95 |
| SST entries | 2,391,170 | 2,391,170 | 2,391,170 | 2,391,170 |
| Unmaterialized merge operands | 0 | **2,391,170** | 0 | 0 |
| Blob files | 22 | **0** | 0 | 95 |
| Posting bytes stored in SST values | 25,347,697 | **12,142,785,354** | 12,142,785,354 | 23,873,760 |

The blob rows store references in SST values, not the whole posting payload.
Both original implementations enable blob files with a 64-byte threshold;
an existing merge operand does not thereby become an already-materialized
blob value. Enabling blob files on open does not rewrite the frozen SSTs.
There is one operand per logical key here, not a long accumulated merge chain:
the extra work is taking the merge-record read path rather than reading a
materialized value.
See `shared-layout.csv`, `native-layout.csv`, and `compaction-{inline,blob}.csv`.
The `tables` CSV fields are: stage, CF, SST files, blob files, blob bytes,
entries, merge operands, raw SST value bytes, data blocks, SST data bytes.

`clone-private` scans logical shared values and constructs another RocksDB
database using `RocksDBIO::MergeWithCAS`
(`Test/tenant_perf.cpp:297-313`); it does **not** copy the same SSTs.
The archived campaign driver uses that path in `run.py:native_prepare`.
The resulting key encoding, insertion/compaction history and representation
differ. This is not a newly discovered mismatch in configured cache capacity,
and is not evidence that native posting contents were different.

## Controlled measurements

Completed: **42 verified process invocations, 1,680,000 successful query rows
and 8,400,000 exact ordered answer rows**, including warmups and six successful
profiling runs. The 36 unprofiled processes supply 72 measured passes.
Original input trees, query SHA256 and both production binaries are unchanged.

The initial paired rerun reproduces the gap: native **1934.8 QPS**, shared direct
**1751.7**, managed **1746.3**. The following separate rotated/interleaved layout
batch demonstrates that the physical representation alone can remove the gap:

| Same layout-ablation batch | Median QPS | Range | CPU ms/query | Query RSS GiB |
| --- | ---: | ---: | ---: | ---: |
| Native reference | 1869.0 | 1855.6-1916.7 | 8.543 | 0.821 |
| Shared original merge records | 1758.7 | 1698.3-1820.2 | 8.822 | 4.078 |
| Shared materialized inline values | **1923.3** | 1846.4-2034.8 | **8.285** | **4.093** |
| Shared materialized blob values | 1841.6 | 1821.6-1918.9 | 8.655 | 1.002 |

Materialized inline values improve QPS by **9.36%** over the original shared
copy with the **same executable**, despite retaining the high RSS.
Blob conversion improves **4.71%**, not as much as inline materialization.
This identifies physical DB read state as the major avoidable difference;
it does not certify that the shared implementation is intrinsically faster
than native.

See [results.md](results.md) and `results.json` for all measured rounds, ranges,
CPU/query and **actual query-window RSS**, not just lifetime RSS high-water.
Unprofiled settings have three independent processes and six measured full10K
passes. Each measured pass follows its own excluded full10K warmup.
All runs retain C16, CPUs 0-15, nice 10, TopK5, two layers, MaxCheck4096,
4/4/4, null SearchStats and the original full query order.

The layout ablation uses the **same production shared benchmark binary** for
all three shared representations, without changing search parameters,
tenant keys, graph, version maps, logical posting values or cache capacity.
Only owned copies are compacted:

- `original`: unchanged merge-operand checkpoint.
- `inline`: force materialization while keeping values inline in SSTs.
  Blob extraction is disabled only while this diagnostic copy is rewritten;
  the ordinary production loader reopens it with its usual blob-enabled options.
- `blob`: force materialization with the original blob-enabled options.

Both compactions verify a complete, length-delimited key/value SHA256 stream
before and after: 2,391,170 keys and 12,142,785,354 posting bytes, digest
`e6c4a0a724c7cab59ab11559db498c9a3ec0661861839deba684d64155e4ee07`.
Compaction also changes SST boundaries/count, so this is a physical-layout
ablation, **not an isolation of the merge function alone**.
The head-snapshot CF is not rewritten. Loaded graph/map file hashes and every
ordered query answer are independently checked against the original campaign.

## Where the additional work occurs

Independent userspace CPU profiles locate the regression in the posting read
chain:

```text
PostingStore::MultiGet
  -> SharedRocksDB::MultiGet
     -> rocksdb::DBImpl::MultiGetCommon
        -> BlockBasedTable / GetContext
        -> merge operand handling / FullMerge
        -> allocation, copying and block-cache handling
```

In the original shared lifecycle profile, `PostingStore::MultiGet` accounts for
25.0% of CPU samples, DB `MultiGetCommon` 20.5%, and `malloc` 9.2%.
With materialized inline values these become 11.0%, 9.6% and 2.5%.
The native lifecycle profile has 13.2% in `RocksDBIO::MultiGet`.
These inclusive sample percentages overlap and **must not be added or treated
as precise per-query stage timers**. Different query/I/O timing also changes
version-map lock contention.

`LocalVersionMap::Deleted` and its reader lock remain the largest absolute CPU
hotspot in both native and materialized shared searches. They are not a
newly introduced Manager lock, and the largest existing hotspot is not
necessarily the cause of the native/shared difference.

`cached_keys.cpp` and `cached-key-bench` are an additional diagnostic-only
ablation: reuse per-thread encoded-key strings rather than allocate namespace
strings for each batch. `key-*` result rows quantify this separately on both
the original and blob layouts. No production source or Release binary is
modified. Do not silently substitute this binary into the published campaign.

| Separate paired key-allocation batch | Ordinary keys QPS | Reused keys QPS | Change |
| --- | ---: | ---: | ---: |
| Original merge-record layout | 1723.1 | 1750.8 | +1.61% |
| Materialized blob layout | 1882.8 | 1946.4 | +3.38% |

Key construction is a smaller measurable cost, not the main explanation of
the original drop. It interacts with the backend/layout and timing; do not
add these percentages to the layout-batch gain. The changes also alter binary
layout, and small effects should not be overinterpreted.

## Interpretation and limits

- The original RocksDB drop is a valid observation for those frozen physical
  databases, but **cannot be attributed entirely to multi-tenancy or Manager**.
- RSS is not itself a cause: the materialized inline control retains the large
  query RSS while reducing read-path work. Blob placement reduces process RSS,
  but adds blob-read/checksum work and is not automatically the fastest layout.
- Do not add mandatory full compaction to every checkpoint based on this
  read-only experiment. Its rewrite I/O, recovery cost, disk space, concurrent
  updates and crash consistency require a separate design/test decision.
- Compacted shared and native DBs still have different keys, SST/blob layouts
  and builds (shared statically links RocksDB; native dynamically links it).
  There is no claim of an exact pure-tenancy overhead percentage.
- Host resources are shared. Rotated/interleaved process orders reduce but do
  not eliminate drift; use the per-round ranges rather than adding percentage
  improvements from different experiment batches.

## Verification, profiling and reproduction

`analyze.py` independently rechecks every archived query status and all four
passes of ordered IDs/distance bits, plus loaded graph/map hashes for all
direct/native controls. The three managed baseline processes did not capture
per-process loaded-file hashes before manager work generations were reused;
this gap is explicit in `loaded-files-parity.json`, not invented coverage.
Their statuses/answers are fully verified. Warmups and
profiled queries count toward correctness totals, not throughput medians.
`frozen-before.json` / `frozen-after.json` verify the original input DB trees
were not modified. Query results also retain the original 94.958% Recall@5.

`perf` is denied at `perf_event_paranoid=4`. A session-local gperftools 2.15
profiler is used instead, with no global settings or allocator replacement.
Final lifecycle profiles include restore, warmups and CSV output; 96.8-98.8%
of the initial native/shared/inline/blob samples are under search.
Profiled QPS is excluded. Some stripped-library leaf names are nearest-symbol
aliases; interpret the enclosing read/merge/cache call chains, not an apparent
DNS or unrelated exported leaf symbol.

Initial signal-controlled profiling had a `.0` filename symbolization error
and then a stalled direct diagnostic after pass 1; its wait-channel evidence
and partial outputs are preserved under `profile-signal-failure.json` and
`raw/profile-direct`. It is not a production benchmark failure and is excluded
from verified totals. Automatic lifecycle profiling replaced that method.
See `profile-method.json`; verified queries were not repeated merely to repair
symbolization. `method.json` retains the initial launch plan; the final automatic
profiling scope is recorded in `profile-method.json`. The 42 correctness totals
include the earlier successful native signal-window run.

All enumerated owned scratch DBs and output copies have been retired after
verification (`temporary-data-retirement.json`); the original frozen datasets
remain. Offline `analyze.py` uses the captured loaded-file hashes after that
retirement, as opposed to claiming to reread deleted materialized graph files.
The exact shared production binary is retained compressed, and the standalone
cached-key diagnostic binary and build recipe are retained for symbolization.
`artifact-sha256.json` seals the final report and raw evidence.

Host-specific reconstruction commands:

```sh
python3 evaluation/2026-11-13-rocksdb-regression/run.py prepare
python3 evaluation/2026-11-13-rocksdb-regression/run.py baseline
python3 evaluation/2026-11-13-rocksdb-regression/run.py profile
g++ -std=c++20 -O2 -Wno-deprecated-declarations \
  evaluation/2026-11-13-rocksdb-regression/inspect.cpp \
  -o evaluation/2026-11-13-rocksdb-regression/inspect -lrocksdb -lcrypto
python3 evaluation/2026-11-13-rocksdb-regression/ablation.py
python3 evaluation/2026-11-13-rocksdb-regression/build_cached.py
python3 evaluation/2026-11-13-rocksdb-regression/key_ablation.py
python3 evaluation/2026-11-13-rocksdb-regression/analyze.py
```

Use fresh owned work/report names. The scripts intentionally refuse to
overwrite outputs. The session-local profiler path and original frozen
datasets are external prerequisites, not bundled dependencies.
