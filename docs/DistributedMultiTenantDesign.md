# Distributed Multi-Tenant SPANN — Phase-1 Technical Design Specification

> **Status**: Draft for Review (2026-11-28)  
> **Base Branch**: `feature/single-node-multitenant-spann` (`microsoft/SPTAG#475`, commit `6d09db33`)  
> **Merged Peer Primitives**: `users/zhangt/merge-distributed-to-tikv` (`microsoft/SPTAG#448`, commit `9cce5fd8`)  
> **Scope**: Phase-1 Stateless Distributed Multi-Tenant SPANN over standard RawKV TiKV (zero TiKV server changes).

---

## 1. Design Goals & Non-Goals

### 1.1 Goals
1. **100% Stateless Compute Nodes**: Move all durable tenant state (Global Tenant Catalog, 1 MiB Head Snapshots, Recovery WAL, and `HeadSyncLog` deltas) to shared TiKV. Local NVMe/tmpfs is used strictly as an ephemeral staging cache; killing or replacing any compute VM loses **zero** committed vectors.
2. **Hotness-Driven Elastic Compute Width (`W = 0 / 1 / K`)**:
   - **`W = 0` (Cold / Idle)**: `0 B` compute RAM; state rests purely in TiKV; cold-loaded on demand.
   - **`W = 1` (Warm & Large-Cool — ~99% of active tenants)**: Pinned to 1 compute node using `#475`'s zero-hop local fast path (`0` cross-node RPCs, `0` `HeadSyncLog` overhead, even for 100 GB low-QPS tenants).
   - **`W = K` (Super-Hot — ~1% of active tenants)**: Assigned a **`K`-node Tenant Sub-Ring** using `#448`'s `ConsistentHashRing(HeadID)` single-writer routing, batched remote appends, and TiKV `HeadSyncLog` replication.
3. **Request Router, Hotness Load Balancer & Auto-Failover**: Provide a cluster routing layer (`TenantRouter`) and lease-based `PlacementController` that monitor per-tenant QPS/insert rate and per-node `ResidentMemory` / CPU, scale `W` dynamically (`0 <-> 1 <-> K`), and fail over crashed nodes automatically within one lease TTL.
4. **Clean `#475 × #448` Code & Protocol Unification**: Preserve 100% backward compatibility with `#475` client APIs (`TenantRequest = 0x04`, Python `SPTAGClient`, `tenanttool`), reuse `#475`'s high-throughput `ManagedRawClient` + `TiKVPostingBackend` + `ResidentMemory` + `ReadEpoch`, and wrap `#448`'s `Distributed/*` coordination safely above `TenantIndexManager`.

### 1.2 Explicit Phase-1 Non-Goals (Deferred to Phase 2)
- Custom TiKV server/Coprocessor plugins for near-data `Top-M` distance pushdown.
- `<10K`-vector flat-scan indexless tier and 3–4 layer SPIRE trees.
- Randomized `<partition_id, tenant_id, ...>` posting key scattering across TiKV stores.

---

## 2. Cluster Architecture & Component Roles

```text
                        Client SDK / Python SPTAGClient
                                      │
                   (TenantRequest 0x04: Create/Search/Insert/Delete)
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  1. TenantRouter (Stateless Gateway — standalone or co-located on nodes)    │
│     • Caches PlacementTable (subscribes / refreshes on EpochMismatch)       │
│     • W=0 -> asks PlacementController to assign 1 healthy node              │
│     • W=1 -> forwards directly to sole Owner Node                           │
│     • W=K -> round-robins Search/Insert across K Sub-Ring Worker Nodes      │
└───────────────────┬─────────────────────────────────────┬───────────────────┘
                    │                                     │
                    ▼                                     ▼
┌───────────────────────────────────────┐ ┌───────────────────────────────────┐
│  2. PlacementController (Leader-      │ │  3. Stateless Compute Nodes 1..M  │
│     elected via TiKV CAS Lease)       │ │     • TenantIndexManager (#475)   │
│  • Tracks Node Heartbeat Leases       │ │       - 32 GiB ResidentMemory LRU │
│  • Collects per-tenant QPS / CPU      │ │       - Lock-free ReadEpoch       │
│  • Updates TenantPlacement (W=0/1/K)  │ │     • MultiTenantWorkerRouter     │
│  • Bumps monotonic placementEpoch     │ │       - Per-tenant Sub-Ring (#448)│
│  • Drives 2-phase scale & failover    │ │       - Per-tenant Fair Queues    │
└───────────────────┬───────────────────┘ └───────────────┬───────────────────┘
                    │                                     │
                    └──────────────────┬──────────────────┘
                                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  4. Shared TiKV Cluster (Accessed via #475 ManagedRawClient + RawCAS)       │
│     [c/*] Cluster Leases & Placement   [t/*] Global Catalog & VID Allocator │
│     [h/*] 1 MiB Remote Head Snapshots  [l/*] Per-Tenant WAL & HeadSyncLog   │
│     [v*]  Shared Postings & Distributed per-VID TiKVVersionMap (unchanged)  │
└─────────────────────────────────────────────────────────────────────────────┘
```

*Deployment flexibility*: `TenantRouter` and `PlacementController` can run either as lightweight standalone processes or embedded inside every `server` binary (one elected leader controller via TiKV CAS lease; every node capable of routing client requests with at most 1 hop).

---

## 3. Unified TiKV Key-Value Schema & CAS Fencing

All keys live under a configurable `<cluster_prefix>` (e.g., `"sptag-mt/"`). Multi-byte integers in keys use **8-byte big-endian** (`Number(uint64_t)`) so lexicographical `RawScan` order matches numeric order. `<TNS>` denotes the canonical tenant namespace `Number(tenantName.size()) + tenantName + Number(generation)` (matching `#475`).

| Keyspace | Exact Key Layout (after `<cluster_prefix>`) | Value / Wire Contents | Atomic / Consistency Primitive |
| :--- | :--- | :--- | :--- |
| **Cluster Marker** | `"o"` | `"SPTAG-dist-mt-rawkv-v1"` | Written via `RawCAS(absent=true)` on cluster init |
| **Controller Lease** | `"c/leader"` | `{controllerId, hostPort, leaseSeq, expireUnixMs}` | `RawCAS` leader election & TTL renewal (e.g., 5s renew / 15s TTL) |
| **Node Heartbeat** | `"c/nodes/" + Number(nodeId)` | `{nodeId, rpcAddr, residentBytes, maxBytes, qps, cpuLoad, expireUnixMs}` | Periodic `Put` by worker (2s); expired `expireUnixMs` triggers failover |
| **Placement Epoch** | `"c/placement_epoch"` | `uint64_t globalPlacementEpoch` | Incremented via `RawCAS` by leader controller on any placement change |
| **Tenant Placement** | `"c/placement/" + Number(len) + tenantName` | `{generation, placementEpoch, ownerEpoch, mode (W0/W1/WK), vector<uint32_t> ringNodes, transitionState}` | Updated via `RawCAS` by controller; cached by routers & workers |
| **Tenant ID Seq** | `"t/next_generation"` | `uint64_t nextGeneration` | `RawCAS` monotonic counter on `CreateTenant` (never reused after `DeleteTenant`) |
| **Tenant Catalog** | `"t/cat/" + Number(len) + tenantName` | `{state (Creating/Active/Deleting), generation, valueType, dim, metric, layers, latestCkptId, ckptW1Seq, map<shard,uint64> ckptHsVer}` | `RawCAS` state machine transitions; single source of truth for tenant existence |
| **VID Allocator** | `"t/vid/" + <TNS>` | `uint64_t nextVID` | `RawCAS` block reservation (`+count` for `W=1`, or `+blockSize` e.g. `256` for `W=K` workers) |
| **Head Snapshot Manifest** | `"h/" + <TNS> + "/ckpt/" + Number(ckptId) + "/m"` | `#475` `SnapshotManifest` (`count + [len, filename, byteSize, sha256]...`) | Written **after** all chunks succeed; published by `RawCAS` on `t/cat/<tenant>` |
| **Head Snapshot Chunk** | `"h/" + <TNS> + "/ckpt/" + Number(ckptId) + "/f/" + Number(flen) + file + Number(chunkIdx)` | Raw `<= 1 MiB` chunk bytes (content-addressed or copied-by-reference for unchanged chunks) | Immutable per `ckptId`; batched via `#475` `ManagedRawClient::BatchPut` |
| **W=1 Recovery WAL** | `"l/" + <TNS> + "/w1/" + Number(seq)` | `{ownerEpoch, op (Insert/Delete), firstVID, count, payloadBytes}` | Appended before index mutation; fenced by `ownerEpoch` check |
| **W=K HeadSync Log** | `"l/" + <TNS> + "/hs/e/" + Number(shard) + "/" + Number(ver)`<br>`"l/" + <TNS> + "/hs/v/" + Number(shard)`<br>`"l/" + <TNS> + "/hs/c/" + Number(nodeId) + "/" + Number(shard)` | `#448` `HeadSyncEntry` (`Add/Delete`, `layer`, `headVID`, `headVec`, `ownerEpoch`) | Tenant-scoped port of `#448` `HeadSyncLog`; single writer per `(tenant, shard)` |
| **W=K Split & Batch WAL** | `"l/" + <TNS> + "/swal/" + ...`<br>`"l/" + <TNS> + "/bwal/" + Number(nodeId) + "/" + Number(batchId)` | `#448` `SplitWAL::Record` & `BatchAppendWAL` payload | Tenant-scoped port of `#448` crash recovery logs |
| **Shared Postings & VersionMap** | `"v" + Number(len) + tenantName + Number(gen) + {\x00, \x01, \x02}` | **Exact `#475` `TiKVPostingBackend` & `TiKVVersionMap` layout** | **Zero changes required** — already supports multi-node concurrent `BatchGet`/`Merge`/`CAS` |

### Why Zombie Writers Cannot Corrupt State (Fencing Guarantee)
Because TiKV RawKV has single-key `RawCompareAndSwap` (`CAS`) rather than multi-key transactions, we enforce **Owner Epoch Fencing**:
1. Every placement assignment increments `ownerEpoch` in `c/placement/<tenant>`.
2. Before publishing a new Head Checkpoint (`t/cat/<tenant>`) or `W=1` WAL replay, the worker verifies via `RawCAS` that `ownerEpoch` has not advanced.
3. For `W=K` cross-node structural ops, `RemoteLeaseTable` tokens incorporate `(placementEpoch, localSeq)`, so stale split/merge RPCs from a previous ring epoch are rejected immediately.

---

## 4. Stateless Tenant Lifecycle & Checkpoint / Cold-Load Protocol

### 4.1 `CreateTenant`
1. Allocate unique `generation` via `RawCAS` on `"t/next_generation"`.
2. Insert `"t/cat/<tenant>"` with `state = Creating, generation = G` via `RawCAS(absent=true)`.
3. Build initial SPANN head + write postings & `TiKVVersionMap` to `"v..."` (on the handling worker's ephemeral staging dir `/tmp/sptag-stage/<nodeId>/<TNS>`).
4. Upload initial `1 MiB` head snapshot chunks (`ckptId = 1`) via `ManagedRawClient::BatchPut` to `"h/<TNS>/ckpt/1/..."`, initialize `"t/vid/<TNS>" = initialCount`.
5. Publish `"t/cat/<tenant>"` `Creating -> Active(ckptId = 1)` via `RawCAS`, register `W = 1` placement on the building worker, and delete local staging files once evicted.

### 4.2 Stateless Cold Load (`W = 0 -> 1` or New Replica Joining `W = K`)
When Compute Node $X$ needs to load `(tenant, generation)` with zero local files:
1. Read `"t/cat/<tenant>"` $\to$ obtain `latestCkptId`, `ckptW1Seq`, and `ckptHsVer[shard]`.
2. Reserve memory in `#475` `ResidentMemory` (evicting cold local `W=1` tenants via LRU + `ReadEpoch` if needed).
3. Fetch `"h/<TNS>/ckpt/<latestCkptId>/m"` and parallel `BatchGet` all `1 MiB` chunks into `/tmp/sptag-stage/<X>/<TNS>`, then call `VectorIndex::LoadIndex(..., m_postings->View(tenant, generation))`.
4. **Incremental Catch-Up**:
   - Replay any `"l/<TNS>/w1/<seq>"` entries with `seq > ckptW1Seq` (covers uncheckpointed `W=1` mutations).
   - For each shard in `"l/<TNS>/hs/v/<shard>"`, replay `"l/<TNS>/hs/e/<shard>/<ver>"` for `ver > ckptHsVer[shard]` (covers uncheckpointed `W=K` head splits/merges) and initialize local reconciler cursors.
5. Atomically publish `tenant.readIndex` for lock-free `ReadEpoch` searches and delete temporary staging files on eviction.

### 4.3 Incremental Remote Checkpointing
- Unchanged `1 MiB` head files reuse their chunk digests (or copy only dirty `1 MiB` chunks to `ckptId + 1`), then atomically advance `latestCkptId` in `"t/cat/<tenant>"` via `RawCAS`, followed by async `BatchDelete` of `ckptId` chunks and covered `"l/<TNS>/w1/*"` / `"hs/e/*"` log prefixes.

---

## 5. Elastic `W = 0 / 1 / K` Routing, Scaling & Failover

### 5.1 Three Operating Modes
| Mode | Condition (Driven by Live QPS / Insert Rate) | Search Path | Insert / Delete Path | Coordination Cost |
| :--- | :--- | :--- | :--- | :--- |
| **`W = 0`** | Idle beyond LRU window / evicted | Router asks Controller to assign 1 node $\to$ transitions to `W = 1` & cold-loads | Same as Search | `0` RAM, `0` CPU |
| **`W = 1`** | Default for new, warm, and **large-but-cool** tenants (`QPS < θ_split`, e.g. `< 1,500 QPS`) | Router sends directly to Owner Node $\to$ `#475` `ReadEpoch` + `TiKVPostingBackend` | Owner allocates VID locally (or cached block), appends `w1` WAL, mutates local head + TiKV postings | **`0` cross-node RPCs, `0` `HeadSyncLog`** |
| **`W = K`** | Hot tenant (`QPS >= θ_split` or `Insert CPU >= 70%` on 1 node) | Router load-balances across all $K$ nodes in `ringNodes`; every node has replicated head + queries TiKV directly (**0-hop worker search**) | Any of $K$ nodes accepts `Insert`, pops VIDs from pre-allocated `t/vid/<TNS>` block (`CAS` per 256 VIDs), searches local head for `HeadID`, routes append/split via `subRing.GetOwner(HeadID)` (`#448`), syncs splits via `HeadSyncLog` | Paid **only** by the ~1% super-hot tenants |

### 5.2 Smooth Two-Phase Transitions (`1 -> K`, `K -> 1`, Rebalance)
1. **Scale-Out (`W = 1 -> K`, e.g. Node A $\to$ `{Node A, Node B}`)**:
   - **Phase 1 (Warmup)**: Controller sets `transitionState = Warming{target={A,B}}`. Node A flushes a fresh TiKV Checkpoint (`ckptId+1`); Node B cold-loads `ckptId+1` + starts `HeadSyncLog` reconciler in background while Node A continues serving `W=1` traffic with zero downtime.
   - **Phase 2 (Cutover)**: Once Node B reports `Ready`, Controller briefly freezes writes on Node A (`~5–20 ms` drain of in-flight `mutationMutex` + `w1` WAL), advances `placementEpoch` via `RawCAS` to `WK{ringNodes={A,B}}`, and pushes `DistPlacementUpdate` to Routers & `{A, B}`.
2. **Scale-In (`W = K -> 1`) & LRU Pinning Rule**:
   - While a tenant is in **`W = K` (`K > 1`)**, member nodes mark the tenant **`pinnedInSubRing = true`** so a single node's local LRU **cannot unilaterally evict** its head and break peer `BatchAppend` routing.
   - When QPS drops below `θ_merge` for a cooldown window, Controller drains remote queues across the $K$ nodes, writes a consolidated checkpoint on the surviving node, downgrades placement to `W = 1`, and unpins LRU.
3. **Node Crash Auto-Failover**:
   - When Node $X$'s heartbeat `"c/nodes/<X>"` expires (`> 15s`):
     - For every **`W = 1`** tenant owned by $X$: Controller bumps `placementEpoch` & `ownerEpoch` to a healthy node $Y$ (with lowest `residentBytes / maxBytes`); $Y$ cold-loads from TiKV Checkpoint + `w1` WAL on first request.
     - For every **`W = K`** tenant containing $X$: Controller removes $X$ from `ringNodes`, bumps `placementEpoch`, and surviving `K-1` nodes recover orphaned cross-owner splits/batches via `SplitWAL` + `BatchAppendWAL` + expired `RemoteLeaseTable` TTLs (`30s`).

---

## 6. Wire Protocol & `#475 × #448` Code Merge Blueprint

### 6.1 Resolving `Socket::PacketType` Enum Assignment (`AnnService/inc/Socket/Packet.h`)
`#475` already shipped `TenantRequest = 0x04`, which collided with `#448`'s `AppendRequest = 0x04`. We preserve `0x01–0x04` untouched and place all cluster-internal RPCs in **`0x20–0x27`**:

```cpp
enum class PacketType : std::uint8_t
{
    Undefined               = 0x00,
    HeartbeatRequest        = 0x01,
    RegisterRequest         = 0x02,
    SearchRequest           = 0x03,
    TenantRequest           = 0x04, // #475 Client <-> Router/Server (UNCHANGED)

    // Distributed Multi-Tenant Cluster RPCs (0x20..0x27)
    DistAppendRequest       = 0x20,
    DistBatchAppendRequest  = 0x21,
    DistHeadSyncRequest     = 0x22,
    DistRemoteLockRequest   = 0x23,
    DistMergeHintRequest    = 0x24, // Fire-and-forget (no response mask)
    DistNodeRegisterRequest = 0x25,
    DistPlacementUpdate     = 0x26,
    DistPlacementAck        = 0x27,

    ResponseMask            = 0x80,
    // ... corresponding | ResponseMask entries ...
};
```

### 6.2 Multi-Tenant Envelope (`TenantRouteHeader`) for All `#448` Messages
Every worker-to-worker RPC (`RemoteAppendRequest`, `BatchRemoteAppendRequest`, `HeadSyncRequest`, `RemoteLockRequest`, `BatchRemoteMergeRequest`) prepends a unified 28+ byte header:

```cpp
struct TenantRouteHeader {
    std::uint16_t protocolVersion = 1;
    std::string   tenantName;      // UTF-8 tenant identifier
    std::uint64_t generation = 0;  // Prevents ABA across DeleteTenant + CreateTenant
    std::uint64_t placementEpoch = 0; // Rejects stale-ring RPCs -> sender refreshes placement
};
```

**Receiver-side safety contract (`MultiTenantWorkerRouter` -> `TenantIndexManager`)**:
1. Look up `(tenantName, generation)` in `TenantIndexManager`. If `generation` mismatches $\to$ return `StaleGeneration`.
2. Compare `header.placementEpoch` against local cached `placementEpoch`:
   - If `header.placementEpoch < localEpoch` $\to$ return `EpochMismatch(localEpoch)` so sender refreshes its sub-ring and re-routes.
   - If `header.placementEpoch > localEpoch` $\to$ pull latest `"c/placement/<tenant>"` from TiKV before handling.
3. Acquire a **`TenantIndexManager::Lease`** (or `ReadEpoch::Guard` for lock/hint probes) — **never** bind raw `ExtraDynamicSearcher*` pointers into `WorkerNode`! Inside `Tenant` we attach a per-tenant `DistributedTenantContext` holding its own `ConsistentHashRing`, `HeadSyncLog`, `SplitWAL`, and `RemoteLeaseTable(4096)`.

### 6.3 Storage & QoS Unification Rules
- **Single TiKV Client Stack**: Drop `#448`'s legacy `ExtraTiKVController` modifications in favor of `#475`'s `ManagedRawClient` + `TiKVPostingBackend` (keeping binary-search region routing, thread-local `CompletionQueue`s, `RawBatchPut`/`RawBatchDelete`, and `RawCAS`). Expose a thin `KeyValueIO` / `ClusterKVStore` adapter over `ManagedRawClient` so `HeadSyncLog`, `SplitWAL`, `BatchAppendWAL`, and `RemoteCheckpointStore` share the exact same connection pool and region cache.
- **Noisy-Neighbor Isolation (Per-Tenant Fair Queuing)**:
  - Replace `#448`'s single FIFO remote-append queue and global split pool with a **Deficit Round-Robin (DRR) per-tenant scheduler** plus `maxInflightRemoteBytesPerTenant` (e.g., `64 MiB`). If one tenant floods inserts, only that tenant receives `ErrorCode::CapacityTimeout` / backpressure while other tenants' searches and appends proceed unblocked.

---

## 7. Incremental 4-PR Implementation & Test Plan

Each milestone is a self-contained PR stacked on `#475` (`6d09db33`), verified with automated C++ & live-Docker-TiKV tests:

| Milestone | Deliverable | Key Files Added / Modified | Acceptance Verification |
| :--- | :--- | :--- | :--- |
| **PR-D1: Stateless TiKV Tenant Store** | Move Tenant Catalog, 1 MiB Head Checkpoints, `w1` Recovery WAL & `ownerEpoch` CAS fencing to TiKV (`ClusterKVStore` reusing `ManagedRawClient`). | `ClusterKVStore.{h,cpp}`, `RemoteSnapshotStore.{h,cpp}`, `TenantIndexManager.{h,cpp}` | Node B (empty disk) cold-loads, searches, mutates, and recovers 100% of tenants created on crashed Node A (`SIGKILL` + live TiKV split test). |
| **PR-D2: Placement Controller, Router & `W=0/1` Auto-Failover** | Leader-elected `PlacementController`, `TenantRouter` (client transparent proxy), node heartbeat leases, hotness metrics, and `W=0/1` rebalance + crash failover. | `PlacementController.{h,cpp}`, `TenantRouter.{h,cpp}`, `Server/SearchService.cpp` | 3-node cluster test: 64 warm tenants balanced across 3 nodes; `SIGKILL` Node 2 $\to$ automatic failover & zero-loss search/insert within 1 lease TTL. |
| **PR-D3: Multi-Tenant `#448` Merge (`W=K` Sub-Rings)** | Port `#448` `ConsistentHashRing`, `HeadSyncLog`, `SplitWAL`, `BatchAppendWAL`, `RemoteLeaseTable` & `0x20–0x27` RPCs with `TenantRouteHeader` + `t/vid` block CAS allocator. | `AnnService/inc/Core/SPANN/Distributed/*`, `ExtraDynamicSearcher.h`, `Socket/Packet.h` | Hot tenant (`W=2` and `W=4`) concurrent search + insert + cross-node split/merge parity test (`0` lost VIDs, near-linear QPS scaling) while coexisting with `W=1` tenants on the same nodes. |
| **PR-D4: Online `1 <-> K` Elasticity & Fair-Queue QoS** | Two-phase warmup/cutover (`W: 1 -> K` and `K -> 1`), `pinnedInSubRing` LRU coordination, and DRR per-tenant fair queuing / throttling. | `MultiTenantWorkerRouter.{h,cpp}`, `PlacementController.cpp` | Live QPS spike triggers `W: 1 -> 3` with zero failed queries; noisy writer flood on Tenant H leaves Tenant A p99 latency unaffected. |
