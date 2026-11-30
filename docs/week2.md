# Week 2：单节点 Multi-Tenant 周报

截至 2026-11-12。**完成多租户功能闭环、worker workspace 复用、三种 posting backend 接入及进程崩溃恢复验证。**

## 1. 关键设计与实现

| 方向 | 本周完成 |
|---|---|
| Multi-tenant | 每个 tenant 独立 ANN 索引，节点共享存储；支持创建/删除 tenant、向量增删查、同 tenant 并发读写、按需加载和 LRU 安全卸载 |
| Workspace 复用 | worker 内按 size class 跨 tenant 复用 head scratch、查重表、posting page/decompression buffer；借用独占，I/O ID、回调和实例生命周期保持隔离 |
| 可替换 postings | 节点级 owner＋tenant/index view；已实现 **RocksDB / FILEIO / TiKV**，卸载单个 tenant 不关闭共享引擎 |
| 恢复介质分离 | **应用 WAL：Recovery RocksDB；head/版本/删除状态快照：State RocksDB；postings：可替换 backend**。新 backend 必须满足 checkpoint/恢复契约，不是任意 DB 接入即可自动一致 |

## 2. Crash consistency：协议与验证

**先记录逻辑 Insert/Delete → 执行更新并排空维护 → 制作同代 head＋posting checkpoint → 发布恢复点 → 清理已覆盖日志。**

崩溃后从不可变 checkpoint＋后续 WAL 恢复，每次使用新工作代次；不能将旧 head 配最新在线 postings。
FILEIO 使用完整校验 image，TiKV 全量导出/新 namespace 导入；不依赖跨引擎事务。

**原 SPANN 为什么不能保证整体 crash consistency？** 改造前版本的应用 WAL 默认关闭；
即使开启，head/版本文件与 postings 也是分别保存，没有完整恢复点的原子发布，
且专用 checkpoint 路径可能先清理应用日志、再保存 head。此时崩溃可能留下
“旧/不完整 head＋新 postings”，又缺少补齐状态的日志。RocksDB 内部 WAL 只能恢复其 KV，
不能保证整套 ANN 状态一致。**问题不是 head 存文件，而是缺少同代快照、原子发布和延后清日志协议。**

**63 个测试 / 8,878 条断言全部通过**：覆盖 checkpoint 发布边界崩溃、重放中再次崩溃、
实际 split/reassignment 后恢复、owner-backed merge、损坏快照拒绝、隔离及独立进程重开。
另通过真实 TiKV 跨 Region 导出/恢复和 CQ buffer 生命周期 ASan 验证。
**保证范围是进程崩溃、OS/存储正常，不承诺掉电恢复；不承诺重放后的 ANN 图逐字节一致。**

**当前 limitation：尚无按时间或 WAL 大小自动触发 checkpoint 的策略。**
目前依靠显式调用、tenant 创建/删除及健康节点正常 Close 触发；持续写入而不触发时，
应用 WAL 会持续增长，增加磁盘占用和崩溃后的重放时间。后续需补自动触发及磁盘压力下的写入背压；
FILEIO/TiKV 为全量 posting 快照，需权衡 checkpoint 成本与恢复时间。

## 3. 之前的 multi-tenant / workspace 优化结果

### 3.1 单 tenant：管理层开销与 private DB 对照

此前 **5s 预热＋8s 窗口、C16** 的 1M/1 基线：shared direct **2,333 QPS**，
Manager **2,304 QPS**（**−1.24%**），Manager p99 **12.78 ms**。
这是同 shared 索引上的管理层对照，不能替代 private DB 对照。

下面另用**历史 first200＋批次计时**，对比原生 private 与最新 shared/managed：
同一 1M/1 冻结图、两个 posting layers、C16、TopK5，NVMe；均为六批中位数。

| Backend | 原生 private QPS | 最新 shared direct QPS | 最新 Managed 1 tenant QPS |
|---|---:|---:|---:|
| RocksDB，3 GiB block cache＋允许 OS cache | **2,031** | 2,083 | **2,059** |
| FILEIO，O_DIRECT、无应用数据缓存 | **1,721** | 1,799 | **1,830** |

**讨论结论：目前单 tenant 未观察到明显吞吐退化，不能宣称 multi-tenant 让原生 DB 加速。**
两组是不同时间执行的独立 campaign，代码/adapter 和启动路径不同；共享 FILEIO 还是新格式，
不是原生 FILEIO 加一个 tenant lookup。查询/计时已对齐，不能将小幅差异当作严格配对优化收益。
各组 Recall@5 均 **97.70%**；这里不采用禁用缓存的 RocksDB 诊断组作为正式 baseline。
来源：[private 基线](evaluation/2026-11-11-matched-query-cache/results.json)、
[方法](evaluation/2026-11-11-matched-query-cache/method.json)及第 4 节 shared 实验。

### 3.2 多 tenant：workspace 优化收益

总计 **SIFT1M、C16、全驻留、等分、均匀请求**；RocksDB 进程内 Manager，预热 5s＋测量 8s，三轮中位数。

| 配置 | 优化后 QPS | p99 | 峰值 RSS |
|---|---:|---:|---:|
| 32 tenants | **6,773** | **3.02 ms** | **1.98 GiB** |
| 128 tenants | **8,918** | **2.33 ms** | **3.67 GiB** |

- 第一阶段 head/查重 scratch 复用：32/128 tenants 的 QPS 分别 **+6.2% / +44.7%**，峰值 RSS **约减半**。
- 第二阶段 page/decompression buffer 复用：再分别 **+3.7% / +4.9% QPS**，峰值 RSS **−21.7% / −24.6%**；两阶段分别为独立配对实验。
- 优化前后每版本 **16 万条 ID/距离结果逐字节一致**。此前全驻留统一流量基线的 Manager/direct QPS 差为 **−1.24%～+0.66%**，不是 shared/private DB 对照。

## 4. 最新三后端统一实验

**SIFT1M、两个 posting layers、C16、TopK5**；同一 layout 的冻结图/postings 跨后端一致。
使用历史 first200 queries 和线程创建/join 计时，三个进程共六个 measured batches，以下为中位 QPS。

| Posting backend | Direct 1 tenant | Managed 1 tenant | Direct 32 tenants | Managed 32 tenants |
|---|---:|---:|---:|---:|
| RocksDB，3 GiB block cache | 2,083 | **2,059** | 5,572 | **6,223** |
| 共享 FILEIO，O_DIRECT/AIO | 1,799 | **1,830** | 1,956 | **2,130** |
| 共享 TiKV，单机 RPC | 860 | **910** | 1,538 | **1,672** |

含预热共 **28,800 条查询 / 144,000 条答案精确一致**；Recall@5：1 tenant **97.70%**、32 tenants **99.80%**。
Direct 指新共享 adapter，**不是原生 private backend**；direct/managed instrumentation 不同，不能由本表推导纯管理层开销。
1/32 均总计 1M，但图和搜索工作量不同；本表的短批次计时与上一节 8s 窗口不同，QPS 不直接混比。

## 5. 结论与下一步

**结论：多租户可以共享存储而保留独立索引/生命周期；workspace 复用明显降低内存；恢复协议已跨三种 posting backend 验证。**

TiKV 当前结果尚未对齐原生优化 client：下一步补独立连接池、持久 CQ，并在后台工作平稳时复测。
本轮 TiKV 触及 12 GiB 内存限额、无 OOM，不能视为稳态容量结论。后续还需优化驻留压力/热点锁争用；
本周范围不含认证授权、完整资源治理或分布式多写者。

证据：[设计与实验总文档](docs/MultiTenantDesign.md) ·
[workspace 阶段一](evaluation/2026-11-11-worker-size-classes/results.json) /
[阶段二](evaluation/2026-11-11-worker-buffers/results.json) ·
[三后端报告与恢复验收](evaluation/2026-11-11-pluggable-postings/README.md)
