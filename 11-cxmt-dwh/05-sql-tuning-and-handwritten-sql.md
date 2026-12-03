---
id: "cxmt-dwh-05-sql-tuning-and-handwritten-sql"
title: "SQL 调优与半导体场景手写 SQL：从执行计划到良率计算"
module: "11-cxmt-dwh"
category: "SQL调优与实战"
version_target: "StarRocks 3.3+/3.5 / Apache Doris 2.1/3.x / Spark 3.5+ / Hive 3.x / MaxCompute"
doc_status: "已完成"
learning_status: "未学习"
importance: "P0"
last_reviewed: "2026-12-03"
tags: ["SQL调优", "StarRocks", "Spark SQL", "Query Profile", "半导体数仓", "手写SQL", "良率分析"]
---

# SQL 调优与半导体场景手写 SQL：从执行计划到良率计算

> **学习目标定位**：面向长鑫存储等半导体制造企业资深数仓工程师/数仓负责人岗位，系统打通 **StarRocks/Doris + Spark SQL + Hive/MaxCompute** 跨引擎 SQL 性能调优方法论、高并发/高吞吐瓶颈排障决策树，并通过 **11 道可运行核验的半导体场景手写 SQL 真题**，完成从通用大数据调优能力到 DRAM 制造良率、Cycle Time、SPC、共性分析与拉链表场景的实战迁移。

---

## 1. 知识概述与业务价值

### 1.1 为什么 SQL 调优与业务 SQL 是半导体数仓的核心基本功

在 DRAM 制造数仓中，数据量级与查询复杂度天然处于高压状态：前道工艺机台（EAP/FDC）每秒产生高频传感器时序，中测（CP, Chip Probing）与终测（FT）按 Wafer 和 Die 粒度产出十亿级测试明细，MES 系统记录每个 Lot 在数百道工艺站点（Step）的进出站轨迹。与此同时，业务端存在两类极端负载：

1. **高并发短查询（BI 看板与产线大屏）**：晨会或交接班时段，工艺、良率（YE）、设备（EE）、生产计划（PC）工程师同时刷新看板，要求秒级响应、高 QPS 稳定不抖动。
2. **复杂多表关联与窗口分析（Ad-hoc 根因排查）**：当某批次产品 CP 良率突降时，良率工程师需要把低良率 Wafer 关联回前道数百道 Step 的机台、腔室（Chamber）、WAT 电性参数做共性分析（Commonality Analysis），动辄扫描数十亿行并涉及多表 Join 与窗口排序。

如果只懂写通逻辑而不懂执行计划与引擎机制，轻则报表超时拖垮业务决策，重则一条“笛卡尔积”或“全表扫描”慢 SQL 在高峰期打满集群 CPU/内存，引发全厂 BI 看板雪崩。

### 1.2 通用 SQL 调优六步框架

无论底层引擎是 StarRocks、Doris、Spark SQL 还是 Hive/MaxCompute，所有 SQL 调优都遵循同一条“由表及里、从源头截流到架构治理”的六步链路：

1. **看计划与 Profile（拿证据）**：严禁盲猜。先看 `EXPLAIN`（逻辑与物理计划是否符合预期）和 `Query Profile` / Spark UI（真实耗时、行数、内存与网络到底卡在哪个算子）。
2. **减少扫描（Scan 阶段截流）**：分区裁剪（Partition Pruning）、分桶裁剪（Bucket Pruning）、列裁剪（只查必要列）、前缀索引/倒排索引/ZoneMap 下推，把亿级扫描压到百万级。
3. **减少 Shuffle（网络传输减负）**：能 Map 端局部预聚合就不要拉明细再聚；能 Broadcast 小表或 Colocate 本地 Join 就不要全量 Hash Shuffle；尽早过滤谓词（Predicate Pushdown）。
4. **解决倾斜（消除长尾木桶效应）**：识别 99% Task 秒完、1% Task 卡半小时的长尾现象，通过过滤脏 Key、加盐两阶段聚合、Skew Join 拆分或调整分桶键彻底打散热点。
5. **预计算（以空间换时间）**：对高频固定口径的指标（如按工厂日、产品、站点的良率/产能/Uptime），通过 DWS 汇总层或异步物化视图（Materialized View）固化，避免每次现场重算十亿级明细。
6. **资源与并发治理（系统级兜底）**：通过 Resource Group / Workload Group、读写隔离、并发队列与查询超时熔断，防止单个重查询或高吞吐写入击穿核心看板 SLA。

### 1.3 候选人能力迁移与事实边界

- **优势迁移路径**：候选人具备长期 Spark、Hive 与 Apache Doris 生产落地经验（参见 [PROFILE_FACTS.md](../PROFILE_FACTS.md)）。StarRocks 与 Doris 同源演进，在 MPP 向量化执行、CBO 优化器、分区分桶裁剪、Query Profile 定位思路上高度相通；差异主要集中在 StarRocks 3.x 的 Pipeline 执行引擎细节、Shared-Data 存算分离架构、异步物化视图透明改写与 Resource Group 机制。
- **面试表达原则**：回答时坦诚说明自己以 Doris + Spark + Paimon 生产调优经验为基础，系统梳理并对比了 StarRocks 3.x 的机制差异，绝不将未实际运维过的 StarRocks 集群或半导体产线案例包装为个人过往经历。

---

## 2. 核心概念与关系

### 2.1 SQL 调优核心概念全景表

| 概念名称 | 英文术语 | 核心定义与工程职责 | 所属引擎 / 层面 |
| :--- | :--- | :--- | :--- |
| 执行计划 | EXPLAIN / Physical Plan | 优化器根据表结构与统计信息生成的算子树，展示扫描、过滤、Join 策略与数据分发方式 | 全引擎通用 |
| 查询画像 | Query Profile / Spark UI | 记录一次**真实执行**中每个 Fragment/Operator/Stage 的耗时、输入输出行数、内存与网络字节 | StarRocks / Doris / Spark |
| 基于代价的优化器 | CBO (Cost-Based Optimizer) | 结合表行数、NDV、直方图等统计信息，评估不同 Join 顺序与物理实现成本，选出最优计划 | StarRocks / Doris / Spark |
| 运行时过滤 | Runtime Filter | Join Build 端（右表）构建哈希表时生成 MinMax/IN/Bloom Filter，动态下推到 Probe 端（左表）ScanNode 提前过滤 | StarRocks / Doris / Spark |
| 本地共置关联 | Colocate Join | 两张表共享相同的 Colocate Group、分桶列类型与桶数，保证相同 Key 落在同一节点，实现零网络 Shuffle Join | StarRocks / Doris |
| 自适应查询执行 | AQE (Adaptive Query Execution) | Spark 3.x 在运行时根据实际 Shuffle 统计动态合并小分区、切换 Broadcast Join、自动拆分倾斜分区 | Spark SQL 3.x |
| 动态分区裁剪 | DPP (Dynamic Partition Pruning) | Spark 在运行期利用维度表过滤结果动态裁剪事实表的 Hive/湖表分区，避免全分区扫描 | Spark SQL 3.x |
| 异步物化视图 | Async Materialized View | 后台按定时或触发策略刷新预计算结果，并支持 CBO 对原始明细查询进行**透明改写**命中 | StarRocks 3.x / Doris |
| 资源组隔离 | Resource Group / Workload Group | 按用户、角色或查询类型切分 CPU、内存、并发上限与队列，实现看板高优保障与大查询限流 | StarRocks / Doris |

### 2.2 StarRocks 与 Spark SQL 查询执行链路对比拓扑

```mermaid
flowchart LR
    SQL["业务 SQL"] --> Parser["解析与绑定 (SQL Parser / Analyzer)"]
    Parser --> CBO["CBO 优化 (统计信息 + Join Reorder + 物化视图改写)"]

    subgraph SR["StarRocks 3.x MPP Pipeline 执行"]
        direction TB
        FE["FE 拆分为 Plan Fragment"] --> ScanSR["BE/CN ScanNode (分区/分桶/ZoneMap/RF下推)"]
        ScanSR --> Pipe["Pipeline 向量化算子 (Local Agg / HashJoin)"]
        Pipe --> Exch["ExchangeNode (Shuffle / Broadcast)"]
        Exch --> SinkSR["ResultSink 返回客户端"]
    end

    subgraph SP["Spark SQL 3.5 DAG + AQE 执行"]
        direction TB
        Driver["Driver 生成 DAG 与 Shuffle Stage"] --> ScanSP["Executor Scan (DPP裁剪 / Parquet列裁剪)"]
        ScanSP --> Shuffle["Shuffle Write/Read (落盘换取容错)"]
        Shuffle --> AQE["AQE 运行时重优化 (合并分区 / 切Broadcast / 拆倾斜)"]
        AQE --> SinkSP["写出湖仓或返回 Driver"]
    end

    CBO -->|"低延迟高并发 OLAP"| FE
    CBO -->|"海量离线批处理 / ETL"| Driver
```

---

## 3. 底层工作机制与设计哲学

### 3.1 StarRocks / Doris 查询调优深度机制

#### 3.1.1 `EXPLAIN` 读法：三层递进看懂执行计划

StarRocks 提供多级 `EXPLAIN` 能力，排查时应按需选用：
- `EXPLAIN <SQL>`：看逻辑结构、Join 类型（`BROADCAST` / `PARTITIONED` / `BUCKET_SHUFFLE` / `COLOCATE`）、分区裁剪命中数（`partitions=7/365`）与分桶裁剪（`tablet=12/32`）。
- `EXPLAIN COSTS <SQL>`：核心排查 CBO 估算是否失真！重点看每个算子的 `cardinality`（估算行数）和 `column statistics` 是否出现 `ESTIMATE` 或 `UNKNOWN`（若缺失统计信息，CBO 极易把大表当小表做 Broadcast）。
- `EXPLAIN ANALYZE <SQL>`（StarRocks 3.x 利器）：**直接执行 SQL 并输出带真实耗时、真实行数、内存占用的算子树**，免去翻找冗长文本 Profile 的麻烦，适合开发自测与单条慢 SQL 精确定位。

阅读计划口诀：**从下往上看（先看底层 ScanNode），从右往左看（HashJoin 默认右表是 Build 端建哈希表，左表是 Probe 端探测）**。如果右表比左表大得多，说明 Join 顺序翻转，往往是统计信息缺失或过期。

#### 3.1.2 Query Profile 关键指标拆解

当单条 SQL 线上变慢或出现长尾时，在 FE Web UI（或 `GET_QUERY_PROFILE`）中重点抓 6 组黄金指标：

| Profile 指标项 | 关注字段 | 异常表现与根因判断 |
| :--- | :--- | :--- |
| **扫描效率** | `ScanTime`、`RowsRead` vs `RowsReturned`、`IOTime`、`PushdownPredicates` | `RowsRead` 远大于 `RowsReturned`（如读 1 亿行只返 1 万行），说明分区裁剪、前缀索引或倒排索引未命中；`IOTime` 高说明磁盘 IO 瓶颈或冷数据击穿缓存 |
| **算子真实耗时** | `OperatorTotalTime`（区分 Max 与 Min/Avg） | 若同一 Fragment 下不同 BE/CN 或不同 Pipeline Driver 的 `OperatorTotalTime` Max 远大于 Avg（如 10 倍以上），直接锁定**数据倾斜**或单节点硬件/GC 抖动 |
| **网络交换** | `Exchange`（`Sender` 的 `SerializeChunkTime`、`NetworkTime`；`Receiver` 的 `WaitTime`） | `Receiver` 等待时间长，说明上游算子慢或 Shuffle 数据量过大（应考虑 Colocate / Bucket Shuffle / 提前过滤聚合）；网络带宽打满常见于无过滤的大宽表 Shuffle |
| **Join 哈希表** | `JoinBuildTime`、`JoinProbeTime`、`BuildHashTableTime`、`HashTableMemoryUsage` | `BuildHashTableTime` 高且内存暴涨，说明 Build 端（右表）过大或估算失误；`ProbeTime` 高说明左表数据未提前过滤或存在大量 Hash 冲突（如 Join Key 含大量 NULL/空串） |
| **运行时过滤** | `RuntimeFilter`（`JoinRuntimeFilterEvaluate`、`JoinRuntimeFilterInputRows`、`JoinRuntimeFilterOutputRows`） | 检查 Runtime Filter 是否成功下推到左表 `OlapScanNode`；若 `RF` 过滤率接近 0%，说明右表过滤性差或类型不匹配导致 RF 未生效 |
| **Pipeline 调度** | `PendingTime`、`ScheduleTime`、`ActiveTime` | `PendingTime` 占比极高说明不是算子慢，而是**集群 CPU 线程池打满或 Resource Group 排队** |

#### 3.1.3 统计信息、CBO 与 Join Reorder

StarRocks 与 Doris 2.1+ 均采用 Cascades 框架的 CBO 优化器：
- **统计信息采集**：依赖后台自动或手动 `ANALYZE TABLE <tbl>` 收集表行数、列 NDV（不同值个数）、NULL 比例、Min/Max 及数据倾斜场景下的直方图（`ANALYZE TABLE ... UPDATE HISTOGRAM`）。
- **Join Reorder 决策**：CBO 根据过滤后的基数估算，优先将过滤后最小的表放到 Join 右侧作为 Build 端，并按成本从低到高选择执行策略：**Colocate Join（零 Shuffle） > Bucket Shuffle Join（仅左表或右表单边 Shuffle） > Broadcast Join（小表广播到全节点，内存敏感） > Shuffle/Partitioned Join（双边按 Key Hash 重分布）**。
- **典型隐患**：当某张半导体大表（如当日新导入的 `dwd_cp_die_test`）刚完成批量写入而统计信息尚未更新，CBO 可能误判其行数为 0 或极小，将其作为 Broadcast 右表广播给全集群 BE，瞬间触发全节点 OOM。生产上需开启自动统计信息采集（并在关键 ETL 结束后显式触发 `ANALYZE`），对极端场景可用 `/*+ SET_VAR(...) */` 或 Join Hint（`[broadcast]` / `[shuffle]` / `[colocate]`）临时兜底。

#### 3.1.4 StarRocks / Doris 常见 SQL 反模式（10 大高频坑）

1. **分区列套函数或运算**：如 `WHERE DATE_FORMAT(fab_date, '%Y-%m') = '2026-12'` 或 `WHERE fab_date + INTERVAL 1 DAY = ...`，直接导致分区裁剪失效，触发全历史分区扫描。
2. **Join Key 或过滤列发生隐式类型转换**：如事实表 `wafer_id` 是 `VARCHAR`，维表是 `BIGINT`，关联时引擎自动 `CAST(wafer_id AS DOUBLE/BIGINT)`，导致前缀索引失效、Runtime Filter 无法下推，甚至精度丢失。
3. **过滤条件未命中前缀索引（Short Key Index）**：StarRocks/Doris 按 `DUPLICATE/AGGREGATE/PRIMARY KEY` 前 36 字节构建稀疏前缀索引；若建表键为 `(product_id, fab_date, lot_id)` 而查询只按 `lot_id` 过滤且未建 BloomFilter/Bitmap/倒排索引，只能全 Tablet 扫列。
4. **宽表 `SELECT *` 或无意义大字段拉取**：列存引擎的优势在于列裁剪；在含上百列参数的 WAT/Inline 宽表上写 `SELECT *`，会让磁盘 IO 与网络反序列化开销暴涨 5~10 倍。
5. **全局 `ORDER BY` 不带 `LIMIT`**：MPP 引擎执行全局排序必须把所有数据汇集到单个 BE/CN 节点归并，无 `LIMIT` 时不仅丧失 Top-N 堆排序剪枝，还极易打爆单节点内存。
6. **高基数精确去重 `COUNT(DISTINCT)` 未做优化**：对亿级 `die_id` 直接 `COUNT(DISTINCT)` 会导致全局 Shuffle 且内存膨胀；应结合业务容忍度选用 `APPROX_COUNT_DISTINCT`（HLL），精确去重则优先转为整数型 `BITMAP_UNION_COUNT`（RoaringBitmap）或拆两阶段聚合。
7. **相关子查询与超大 `IN` 列表**：在 `WHERE` 中嵌套相关子查询或拼接数万个 `lot_id` 的 `IN (...)` 列表，会使 FE 解析与计划生成耗时飙升（秒级甚至十秒级），应改写为临时表/CTE 的 `LEFT SEMI JOIN`。
8. **非等值 Join（`OR` 条件 / 范围区间 Join）退化为 NestLoopJoin**：如 `ON a.ts BETWEEN b.start_ts AND b.end_ts` 无等值键，会退化为全量广播嵌套循环（$O(M \times N)$）。优化手段是增加粗粒度等值键（如 `a.eqp_id = b.eqp_id AND a.fab_date = b.fab_date`）先走 HashJoin，再在 Join 内过滤时间区间。
9. **分桶键选择不当引发存储与计算双倾斜**：例如按 `product_id`（基数仅几十个且主力产品占 70%）或含大量 `NULL`/默认值的字段分桶，导致单 Tablet 膨胀至数十 GB，扫描和聚合永远卡在同一个 BE。
10. **把 OLAP 表当 OLTP 做高频单行 `INSERT` / `UPDATE`**：每秒多次小批次提交产生海量 Rowset 版本，迅速触发 Compaction 滞后甚至 `-235`（`Too many versions`）报错，同时拖垮所有并发读查询。

---

### 3.2 Spark SQL 3.5+ 调优深度机制

Spark SQL 主导离线 T+1/小时级 ETL 与大规模回溯重算，其核心矛盾集中在 **Shuffle 落盘 IO、内存管理（堆内 + 堆外）与数据倾斜**。

#### 3.2.1 AQE（Adaptive Query Execution）三大自适应能力

Spark 3.x 默认开启 `spark.sql.adaptive.enabled=true`，它在每个 Shuffle Stage 结束后依据**真实落盘的 MapOutputStatistics** 动态重写后续物理计划：
1. **动态合并 Shuffle 小分区（Coalesce Post-Shuffle Partitions）**：把默认 `200` 或手动调大后的大量空分区/KB 级小分区自动合并，消除海量小 Task 调度开销与输出小文件。
2. **动态切换 Broadcast Join**：如果某侧大表经过前置过滤后实际体积小于 `spark.sql.adaptive.autoBroadcastJoinThreshold`（默认 10MB，生产常调至 32MB~64MB），运行时自动将 SortMergeJoin 降级为 BroadcastHashJoin，彻底免除双边 Shuffle。
3. **动态拆分倾斜分区（Optimize Skewed Join）**：当某个分区大小超过中位数的 `skewedPartitionFactor`（默认 5 倍）且大于 `skewedPartitionThresholdInBytes`（默认 256MB）时，AQE 自动将该倾斜分区切分成多个子分区，同时复制另一侧对应分区并行 Join。

> [!WARNING] 待核实：Spark 3.5.x 中 `spark.sql.adaptive.autoBroadcastJoinThreshold` 与 `spark.sql.adaptive.advisoryPartitionSizeInBytes` 的精确默认值在不同发行版（开源版 vs 云厂商 EMR/CDP）可能存在定制差异，上线前需以集群实际 `SET -v` 输出为准。

#### 3.2.2 DPP（Dynamic Partition Pruning）动态分区裁剪

当事实表（按 `fab_date` 分区）与维度表（过滤出某周或某工艺批次对应的 `fab_date`）做 Equi-Join 时，Spark 会在运行时先把维度表过滤结果广播给事实表 Scan 节点，**跳过无关分区文件的读取**。
- **DPP 常见失效场景**：① 维度表过滤后体积超过 Broadcast 阈值，未触发 BroadcastHashJoin；② 分区列参与了函数计算或类型隐式转换；③ 事实表与维度表的关联键不是分区列本身；④ 外连接（Left Join 过滤条件错写在 `WHERE` 或右表作为主驱动表）。

#### 3.2.3 `shuffle.partitions` 与 Broadcast 阈值设定原则

- **`spark.sql.shuffle.partitions`**：默认 200 对百 GB/TB 级半导体 CP 明细远远不够（单分区超 2GB 极易 OOM 溢写），但盲目设为 5000 又会产生大量小任务。最佳实践：**开启 AQE 合并的前提下，将初始值按“Shuffle 数据总量 / 128MB~256MB”设为略大（如 800~2000）**，让 AQE 向下合并，既避免单 Task OOM 又避免小文件。
- **`spark.sql.autoBroadcastJoinThreshold`**：默认 10MB。在 Executor 内存 ≥ 8GB、Driver 内存 ≥ 4GB 时，可安全上调至 `32MB~64MB`；但严禁盲目调到数百 MB，否则多路并发 Broadcast 会直接打爆 Driver 内存或触发 Executor 堆外 OOM。

#### 3.2.4 数据倾斜治理六法（按实施成本从低到高）

1. **过滤异常脏 Key**：排查是否因大量 `NULL`、空字符串 `""` 或默认占位符 `'UNKNOWN'` 导致单点倾斜；若是，在 Join/Group By 前过滤或赋予随机后缀 `CONCAT('NULL_', CAST(RAND()*100 AS INT))` 打散。
2. **转为 Broadcast Join**：将小表广播，直接消灭大表 Shuffle（倾斜只在 Shuffle 后爆发）。
3. **开启 AQE Skew Join**：依赖 Spark 3.x 自动拆分 SortMergeJoin 中的倾斜分区（注意：AQE Skew Join 仅对 SortMergeJoin 生效，对 `GROUP BY` 倾斜无效）。
4. **两阶段加盐聚合（解决 `GROUP BY` / `COUNT DISTINCT` 倾斜）**：第一阶段给 Key 拼上 `0~N-1` 随机盐值做局部聚合，把单个热 Key 拆成 N 个 Task 并行；第二阶段去掉盐值做全局二次聚合。
5. **倾斜 Key 拆分单独 Join**：先抽样找出 Top 热 Key，将大表拆分为“热 Key 子集”与“正常 Key 子集”；热 Key 子集与小表过滤出的对应记录走 Broadcast Join，正常子集走常规 Shuffle Join，最后 `UNION ALL`。
6. **扩容打散大表 Join**：若两个大表均无法广播且存在少量共同热 Key，将一侧热 Key 拼随机盐 `0~K-1`，另一侧热 Key 通过 `EXPLODE(ARRAY(0..K-1))` 扩容 K 倍后并行 Join。

#### 3.2.5 小文件治理与 OOM / Exit Code 137 排查

- **小文件治理**：
  - 写入端：`INSERT INTO ... DISTRIBUTE BY fab_date, CAST(RAND() * N AS INT)` 控制每个分区输出文件数；或开启 AQE `advisoryPartitionSizeInBytes=128MB`。`coalesce(N)` 用于无 Shuffle 减少分区，但可能引发上游并行度被压扁，大作业合并推荐带 Shuffle 的 `repartition(N, partition_col)`。
  - 湖表侧：使用 Paimon / Iceberg 时，通过独立的异步 Compaction 作业定期合并小文件，严禁让流/批写入端同步背负重 Compaction。
- **OOM 与 Exit Code 137 定位**：
  - **Driver OOM**：常见于 `collect()` 拉回全量结果、多表 Broadcast 超过 Driver 堆内存、或 Spark 历史分区元数据过多。
  - **Executor 堆内 OOM（`Java heap space` / `GC overhead limit exceeded`）**：单 Task 处理倾斜分区、聚合哈希表过大、`spark.memory.fraction` 紧张；解决思路是查倾斜、增加分区数、调大 `executor-memory` 并降低单 Executor Core 数（提高单 Core 可用内存比，推荐每 Core 3~4GB）。
  - **Exit Code 137（被 Linux OOM-Killer / YARN / K8s 强杀）**：**核心信号是堆外内存超限**！Spark 的堆外内存（Netty Shuffle 缓冲、DirectByteBuffer、向量化 Parquet/ORC 读取缓存、PySpark Python 进程）消耗计入 `spark.executor.memoryOverhead`（默认约 `max(384MB, 0.1 * executorMemory)`）。排查时看 YARN/K8s 容器日志确认 `Container killed by YARN for exceeding memory limits`，调大 `memoryOverhead`（生产常设至 `executorMemory` 的 20%~25%）或降低并发读取列数。

---

### 3.3 Hive / MaxCompute 侧核心调优要点

- **Hive（3.x on Tez/Spark）**：
  - **MapJoin**：开启 `hive.auto.convert.join=true` 与 `hive.mapjoin.smalltable.filesize`（默认 25MB），优先消除 Reduce 阶段。
  - **分区与列裁剪**：必须开启 `hive.optimize.ppd=true`（谓词下推），禁止分区表无条件全扫（建议开 `strict` 拦截模式）。
  - **小文件合并**：输入侧配置 `CombineHiveInputFormat`，输出侧开启 `hive.merge.mapfiles=true` / `hive.merge.mapredfiles=true` 及 `hive.merge.size.per.task=256MB`。
- **MaxCompute（ODPS）关键差异**：
  - **无传统 B+Tree/倒排索引**：加速主要依靠**分区裁剪（Partition）+ Hash Clustering（聚簇表，类似分桶）+ Range Clustering**；全表扫描默认被安全策略禁止。
  - **显式 Hint 常用**：除自动优化外，复杂大表关联常显式使用 `/*+ MAPJOIN(dim_tbl) */` 和 `/*+ SKEWJOIN(fact_tbl(lot_id)) */` 应对倾斜。
  - **小文件与 Tunnel**：高频 Tunnel 写入易产生海量小文件，需定期执行 `ALTER TABLE <tbl> PARTITION(...) MERGE SMALLFILES` 合并，否则计费与 I/O 扫描开销都会显著放大。

---

## 4. 高频复杂业务场景实操与落地

### 4.1 半导体场景“慢 SQL 改写前后”六大实战案例

以下 6 个改写案例均基于典型 DRAM 数仓模型（`dwd_cp_die_test` CP 明细表、`dwd_mes_lot_move` MES 过站表、`dim_equipment` 设备维表、`dwd_wat_param` WAT 电性测试表），直击线上最常见的性能杀手。

#### 案例 1：分区列套函数导致分区裁剪失效（全表扫描）
- **原 SQL（慢）**：
```sql
SELECT product_id, COUNT(*) AS total_die
FROM dwd_cp_die_test
WHERE DATE_FORMAT(fab_date, '%Y-%m') = '2026-11'
GROUP BY product_id;
```
- **问题定位**：`EXPLAIN` 显示 `partitions=365/365`。对分区列 `fab_date` 使用 `DATE_FORMAT` 函数，导致优化器无法推导分区边界，退化为扫描全年 365 个分区。
- **改写 SQL（快）**：
```sql
SELECT product_id, COUNT(*) AS total_die
FROM dwd_cp_die_test
WHERE fab_date >= '2026-11-01' AND fab_date < '2026-12-01'
GROUP BY product_id;
```
- **底层原理**：将谓词改写为分区列的裸范围比较，FE 在规划阶段即可完成 Partition Pruning（`partitions=30/365`），直接砍掉 90%+ 的磁盘 I/O。

#### 案例 2：隐式类型转换破坏前缀索引与 Runtime Filter
- **原 SQL（慢）**：
```sql
-- 假设 dwd_mes_lot_move.eqp_id 为 VARCHAR，dim_equipment.eqp_id 为 BIGINT
SELECT m.lot_id, e.bay_name, m.move_in_time
FROM dwd_mes_lot_move m
JOIN dim_equipment e ON m.eqp_id = e.eqp_id
WHERE m.fab_date = '2026-12-01' AND m.eqp_id = 100235;
```
- **问题定位**：`m.eqp_id` 为 `VARCHAR`，与整型 `100235` 和 `BIGINT` 维表关联时，引擎被迫执行 `CAST(m.eqp_id AS DOUBLE/BIGINT)`，导致 `m.eqp_id` 上的前缀索引/倒排索引完全失效，且 Runtime Filter 无法下推。
- **改写 SQL（快）**：
```sql
SELECT m.lot_id, e.bay_name, m.move_in_time
FROM dwd_mes_lot_move m
JOIN dim_equipment e ON m.eqp_id = CAST(e.eqp_id AS VARCHAR)
WHERE m.fab_date = '2026-12-01' AND m.eqp_id = '100235';
```
- **底层原理**：把类型转换推到**小表（维度表）侧或常量侧**，保持大表（事实表）列原始类型不变，使大表前缀索引与 Bloom/MinMax Runtime Filter 全部生效。治本方案是在建模规范中强制统一全仓主键类型。

#### 案例 3：十亿级明细大表直接 Join 大表 → 先聚合/先裁剪再关联
- **原 SQL（慢）**：
```sql
-- 先把十亿级 Die 明细与千万级过站明细直接 Join，再算每台机台的良率
SELECT m.eqp_id,
       SUM(CASE WHEN c.bin_code = 1 THEN 1 ELSE 0 END) * 1.0 / COUNT(*) AS cp_yield
FROM dwd_cp_die_test c
JOIN dwd_mes_lot_move m
  ON c.lot_id = m.lot_id AND c.wafer_id = m.wafer_id
WHERE c.fab_date = '2026-12-01' AND m.step_id = 'LITHO_01'
GROUP BY m.eqp_id;
```
- **问题定位**：`dwd_cp_die_test` 是 Die 粒度（每片 Wafer 上千个 Die），直接按 `wafer_id` Join 会把十亿行数据全量送入 HashJoin 和 Shuffle，网络与内存开销巨大。
- **改写 SQL（快）**：
```sql
WITH wafer_yield_agg AS (
    SELECT lot_id, wafer_id,
           SUM(CASE WHEN bin_code = 1 THEN 1 ELSE 0 END) AS pass_cnt,
           COUNT(*) AS total_cnt
    FROM dwd_cp_die_test
    WHERE fab_date = '2026-12-01'
    GROUP BY lot_id, wafer_id
)
SELECT m.eqp_id,
       SUM(w.pass_cnt) * 1.0 / SUM(w.total_cnt) AS cp_yield
FROM wafer_yield_agg w
JOIN (
    SELECT lot_id, wafer_id, eqp_id
    FROM dwd_mes_lot_move
    WHERE fab_date >= '2026-11-25' AND step_id = 'LITHO_01'
) m ON w.lot_id = m.lot_id AND w.wafer_id = m.wafer_id
GROUP BY m.eqp_id;
```
- **底层原理**：利用**聚合下推（Aggregation Pushdown）**先将 Die 粒度压薄 1000 倍至 Wafer 粒度，再与过站表关联，Shuffle 数据量下降三个数量级；同时给 `dwd_mes_lot_move` 补上合理的 `fab_date` 窗口裁剪。若两表在 StarRocks 中均按 `wafer_id` 做 Colocate 分桶，还可进一步消灭网络 Shuffle。

#### 案例 4：高基数精确去重 `COUNT(DISTINCT)` 改写为两阶段聚合 / Bitmap
- **原 SQL（慢）**：
```sql
SELECT product_id, COUNT(DISTINCT wafer_die_key) AS tested_die_cnt
FROM dwd_cp_die_test
WHERE fab_date BETWEEN '2026-11-01' AND '2026-11-30'
GROUP BY product_id;
```
- **问题定位**：`product_id` 基数极低（主力产品仅十余款），`COUNT(DISTINCT)` 会把数亿个字符串 `wafer_die_key` 按 `product_id` Shuffle 到寥寥几个节点做单点去重，极易 OOM 且长尾严重。
- **改写 SQL（快）**：
```sql
-- 方案 A（通用两阶段去重，打散 product_id 热点）
SELECT product_id, COUNT(*) AS tested_die_cnt
FROM (
    SELECT product_id, wafer_die_key
    FROM dwd_cp_die_test
    WHERE fab_date BETWEEN '2026-11-01' AND '2026-11-30'
    GROUP BY product_id, wafer_die_key
) t
GROUP BY product_id;
-- 方案 B（StarRocks/Doris 进阶）：建表或物化视图预存整数编码的 BITMAP 列，查询直接用 BITMAP_UNION_COUNT(die_bitmap)
```
- **底层原理**：将单阶段低基数 Key 的全局去重拆分为“按高基数 `(product_id, wafer_die_key)` 并行局部去重 + 按 `product_id` 轻量计数”，彻底消除单节点内存瓶颈；在 StarRocks/Doris 中若进一步结合 RoaringBitmap，可将分钟级去重压至百毫秒级。

#### 案例 5：窗口函数 `ROW_NUMBER()` 全局排序去重 → 精准分区裁剪 / 聚合替代
- **原 SQL（慢）**：
```sql
-- 取每片 Wafer 最晚一次 CP 测试良率，但直接对全表做窗口排序
SELECT wafer_id, yield_rate
FROM (
    SELECT wafer_id, yield_rate,
           ROW_NUMBER() OVER (PARTITION BY wafer_id ORDER BY test_time DESC) AS rn
    FROM dwd_cp_wafer_summary
) t
WHERE rn = 1;
```
- **问题定位**：未加时间分区过滤，且把整张表所有列拖入窗口排序缓冲；若业务只需取最新值，窗口排序的内存与 CPU 开销远高于直接聚合。
- **改写 SQL（快）**：
```sql
-- StarRocks/Doris 可用 MAX_BY(yield_rate, test_time) 直接聚合，无需排序
SELECT wafer_id, MAX_BY(yield_rate, test_time) AS yield_rate
FROM dwd_cp_wafer_summary
WHERE fab_date >= '2026-11-01'
GROUP BY wafer_id;
```
- **底层原理**：`MAX_BY`（Spark SQL 中亦支持 `max_by(x, y)`）只需在哈希聚合状态中维护当前最大 `test_time` 对应的 `yield_rate`，时间复杂度从 $O(N \log N)$ 排序降至 $O(N)$ 线性扫描，内存占用大幅下降。

#### 案例 6：相关子查询 / 超大 `IN` 改写为 `LEFT SEMI JOIN`
- **原 SQL（慢）**：
```sql
-- 查询存在 WAT 异常告警的 Wafer 的 CP 明细
SELECT c.wafer_id, c.bin_code
FROM dwd_cp_die_test c
WHERE c.fab_date = '2026-12-01'
  AND EXISTS (
      SELECT 1 FROM dwd_wat_param w
      WHERE w.wafer_id = c.wafer_id AND w.is_oos = 1
        AND w.fab_date >= '2026-11-25'
  )
  AND c.lot_id IN ('L001', 'L002', /* ... 此处拼接 10000 个 lot_id ... */ 'L10000');
```
- **问题定位**：超长 `IN` 列表导致 FE SQL 解析与表达式求值极慢；若优化器未能将相关子查询解关联（Decorrelation），还会引发灾难性重复扫描。
- **改写 SQL（快）**：
```sql
WITH oos_wafers AS (
    SELECT DISTINCT wafer_id
    FROM dwd_wat_param
    WHERE fab_date >= '2026-11-25' AND is_oos = 1
)
SELECT c.wafer_id, c.bin_code
FROM dwd_cp_die_test c
LEFT SEMI JOIN oos_wafers w ON c.wafer_id = w.wafer_id
LEFT SEMI JOIN tmp_target_lots l ON c.lot_id = l.lot_id
WHERE c.fab_date = '2026-12-01';
```
- **底层原理**：将大 `IN` 列表落为轻量临时表/维表，并与去重后的 CTE 走 `LEFT SEMI JOIN`，既避免 FE 语法树膨胀，又能借助 HashJoin + Runtime Filter 将符合条件的 `wafer_id` 提前下推到 `dwd_cp_die_test` 的扫描阶段。

---

### 4.2 高并发 BI 看板 QPS 优化策略

半导体产线晨会看板通常呈现“**固定 SQL 模板 + 高并发（数百 QPS）+ 毫秒/秒级响应**”特征，优化必须打组合拳：
1. **DWS 轻度汇总 + 异步物化视图（首选）**：将良率、OEE、WIP 趋势等高频指标下沉为按 `(fab_date, product_id, step_id)` 预聚合的 DWS 表或 StarRocks 异步物化视图（支持分区级增量刷新与查询透明改写），直接将单次扫描从亿级降到万级。
2. **开启 Query Cache / Page Cache**：StarRocks 3.x 支持 BE 侧单节点计算结果缓存（`enable_query_cache = true`），对同一天高频重复刷新的汇总查询可实现亚百毫秒命中；配合操作系统与 BE Storage Page Cache 锁住热分区索引与数据页。
3. **Colocate Table 消灭网络开销**：高并发多表关联查询最怕集群内部网络 RPC 放大；将核心事实表与常用维表绑定同一 Colocate Group，把跨节点 Shuffle 降为零。
4. **控制分桶数避免单查询并发过高**：高并发短查询切忌单表建几百个 Tablet（每条查询起几百个扫描线程，瞬间打爆 BE CPU 上下文切换）；热点日分区按数据量合理设桶（单 Tablet 控制在 100MB~1GB，高频点查表可用少量分桶 + 精确分桶裁剪）。
5. **应用层缓存与防穿透**：BI 平台（如 Superset / FineBI / 自研看板）对 T+1 或 5 分钟刷新的指标加 Redis/本地缓存，避免 200 人同时点开首页把 200 条完全相同的 SQL 直接打到 OLAP 引擎。

### 4.3 高吞吐写入对查询性能的影响与治理

产线 FDC/EAP/CP 数据通过 Flink Sink、Routine Load 或 Stream Load 持续高吞吐写入 StarRocks/Doris 时，常出现“写入一涨，查询 P99 翻倍”的现象：
- **核心干扰源**：
  1. **Tablet 版本堆积与 Compaction 风暴**：写入批次过小、频率过高（如每 1~2 秒提交一次），生成大量小 Rowset，查询需要实时做多版本 Merge-on-Read，同时后台 Base/Cumulative Compaction 抢占大量磁盘 IOPS 与 CPU。
  2. **内存与网络带宽争抢**：MemTable 刷盘与高并发查询争抢 BE 内存上限，触发内存淘汰甚至查询 OOM。
- **系统治理手段**：
  1. **微批攒批写入**：Flink Sink / Stream Load 将提交间隔拉长至 `10s~30s` 或单批 `50MB~200MB`（按业务时效要求折中），从源头减少 Rowset 数量。
  2. **优化 Compaction 并发与磁盘隔离**：为 BE 配置高速 NVMe SSD 盘，合理限制 Compaction 线程数（避免吃满磁盘 IO），对 Primary Key 表利用 Delete-and-Insert 机制减少读时合并代价。
  3. **物理读写隔离（终极解法）**：在 StarRocks 3.x Shared-Data（存算分离）架构下，为写入任务分配独立的 **Import Warehouse（CN 计算组）**，为 BI 看板分配独立的 **Query Warehouse（CN 计算组）**，共享底层对象存储、计算资源与本地缓存完全隔离；在存算一体集群中，则可通过 Resource Group 严格限制写入/ETL 并发，或采用多副本读写分离/主从集群拆分。

---

## 5. 生产异常故障深度排查与根因分析

### 5.1 性能瓶颈排查决策树

```mermaid
flowchart TD
    Start["告警: SQL 变慢 / QPS 暴跌 / 作业失败"] --> Q1{"先区分: 排队慢 还是 执行慢?"}
    Q1 -->|"PendingTime 高 / 长期 Queue"| Queue["查集群并发与资源组"]
    Queue --> Q_Act["定位大查询抢占 / 扩并发配额 / 拆分 Resource Group"]

    Q1 -->|"ActiveTime 高 (真正执行慢)"| Q2{"看 Profile: 耗时集中在哪个阶段?"}
    Q2 -->|"ScanTime / IOTime 占比最高"| Scan{"检查 RowsRead vs RowsReturned"}
    Scan -->|"过滤率极低 (全表扫)"| Scan_Act1["查分区裁剪失效 / 隐式转换 / 补前缀或倒排索引"]
    Scan -->|"版本多 / Compaction 滞后"| Scan_Act2["查高吞吐小批次写入 / 调大攒批 / 隔离写入 Warehouse"]

    Q2 -->|"Exchange / NetworkTime 占比最高"| Exch{"检查 Shuffle 数据量与 Join 类型"}
    Exch -->|"大表 Shuffle 或误 Broadcast"| Exch_Act["刷新 ANALYZE 统计信息 / 改 Colocate 或先聚合后 Join"]

    Q2 -->|"OperatorTotalTime Max 远大于 Avg"| Skew["锁定数据倾斜 (长尾 Task / Driver)"]
    Skew --> Skew_Act["查 NULL 或热点 Key / 改分桶键 / Spark 加盐或 AQE SkewJoin"]

    Q2 -->|"频繁 OOM 或 Exit Code 137"| Mem{"区分堆内 OOM 与 137 强杀"}
    Mem -->|"堆内 OOM / HashTable 暴涨"| Mem_Act1["改两阶段去重 / 限全局排序 / 调大分区数"]
    Mem -->|"Exit Code 137 (堆外超限)"| Mem_Act2["调大 Spark memoryOverhead / 降单核并发 / 查 PySpark 内存"]
```

### 5.2 典型生产事故实战复盘

> [!NOTE] 案例性质说明：以下三个故障复盘为面向半导体数仓场景构造的“教学推演案例”，用于演练从告警现象、Profile/日志取证到止血根治的完整排查链条，文中所涉数值与场景不代表作者过往任职企业的真实生产记录。

#### 事故一：晨会 BI 良率看板雪崩（CBO 误判 Broadcast + 并发堆积）
- **现象**：早 8:30 产线晨会，全厂良率大屏 P99 从 1.2s 飙升至 30s 超时，BE 节点内存使用率瞬间冲高至 92% 并伴随部分查询报 `Memory limit exceeded`。
- **取证与根因**：
  1. 抓一条超时 SQL 的 `EXPLAIN COSTS`，发现当日新入库的 `dwd_cp_die_test` 分区统计信息显示 `UNKNOWN`，CBO 误估其只有几万行，将其作为右表执行 `BROADCAST` Join 广播到全部 BE 节点。
  2. 200 个晨会并发同时触发该 SQL，多份 GB 级广播哈希表叠加撑爆 BE 内存，导致后续查询全部阻塞在 Pipeline 队列。
- **止血与根治**：
  - **5 分钟止血**：立即对 `dwd_cp_die_test` 执行 `ANALYZE TABLE`，并 Kill 掉堆积的异常长查询；BI 看板开启 3 分钟应用层结果缓存。
  - **根治**：在每日 ETL 写入完成后置节点增加自动 `ANALYZE` 校验；将晨会高频指标下沉为 StarRocks 异步物化视图；为 BI 看板配置高优先级独立 Resource Group，对 Ad-hoc 账号限制单查询内存上限（`exec_mem_limit`）与并发上限。

#### 事故二：Spark 离线 CP 汇总任务 Exit Code 137 反复重试失败
- **现象**：凌晨 2:00 的 CP 良率汇总 Spark 作业在 Stage 4 卡死 40 分钟（199/200 Task 已完成，最后 1 个 Task 持续运行），随后 Executor 被 YARN 强杀报错 `Container exited with a non-zero exit code 137`。
- **取证与根因**：
  1. 打开 Spark UI 查看 Stage 4 Task 分布：中位数 Shuffle Read 为 85MB，Max Task 达到 18.6GB，典型数据倾斜。
  2. 抽样源表发现上游测试机台异常产生了 3 亿条 `wafer_id = ''`（空字符串）的脏记录，全量落入同一个 Reduce 分区，且向量化解压与 Netty 缓冲耗尽了 `memoryOverhead`。
- **止血与根治**：
  - **止血**：在作业入口过滤并旁路隔离 `wafer_id IS NULL OR wafer_id = ''` 的脏数据写入异常隔离表并告警；临时将 `spark.executor.memoryOverhead` 从 10% 上调至 25%。
  - **根治**：在数据接入质量门禁（DQC）中增加 `wafer_id` 非空率硬校验；Spark 作业统一开启 AQE 倾斜优化与两阶段加盐模板。

#### 事故三：StarRocks 实时写入暴涨引发查询 P99 翻倍
- **现象**：产线新增一批 FDC 机台接入，Flink 每 2 秒向 StarRocks Primary Key 表提交一次 Stream Load，1 小时后该表及同集群其他看板查询 P99 延迟从 500ms 恶化至 4s，部分写入报错 `-235 (Too many versions)`。
- **取证与根因**：
  1. 查 `SHOW PROC '/backends'` 与 `SHOW TABLETS FROM ...`，发现热点分区的 Tablet `VersionCount` 飙升至 800+，远超健康阈值（通常 < 100）。
  2. BE 监控显示磁盘 IOPS 打满，大量 Cumulative Compaction 线程与并发查询读盘互相踩踏。
- **止血与根治**：
  - **止血**：将 Flink StarRocks Sink 的攒批间隔从 2s 调整为 20s、单批大小调至 128MB，立即将每分钟 Rowset 生成量降低 10 倍；适当调大 Compaction 并发帮助消化积压版本。
  - **根治**：制定写入规范（严禁亚秒/秒级高频小批次直接灌 OLAP 表）；规划向 StarRocks Shared-Data 存算分离架构演进，将写入与查询拆分到独立 Warehouse 计算组。

---

## 6. 技术选型对比、架构演进与成本ROI

### 6.1 多引擎 SQL 调优机制与适用场景对比

| 维度 | StarRocks 3.x | Apache Doris 2.1/3.x | Spark SQL 3.5+ | Hive / MaxCompute |
| :--- | :--- | :--- | :--- | :--- |
| **核心定位** | 高并发低延迟 OLAP、实时/近实时看板、湖仓加速查询 | 高并发低延迟 OLAP、日志/宽表检索与实时分析 | TB/PB 级离线 ETL、复杂窗口与回溯重算 | 超大规模离线数仓存储与批处理（MaxCompute 偏全托管云上） |
| **核心加速武器** | CBO + Pipeline 向量化 + Colocate + 异步物化视图透明改写 + Query Cache | CBO + Nereids 优化器 + 倒排索引 + Colocate + 异步物化视图 | AQE + DPP + Catalyst/Tungsten 全阶段代码生成 | 分区裁剪 + MapJoin + 聚簇表（MaxCompute） |
| **倾斜治理主手段** | 合理选高基数分桶键 + Random 分桶（Duplicate 表）+ 改写两阶段聚合 | 同 StarRocks（分桶键优化 + 两阶段聚合） | AQE Skew Join + 加盐两阶段聚合 + 热 Key 拆分 | `SKEWJOIN` Hint（MaxCompute）+ 随机数打散 |
| **资源隔离机制** | Resource Group / 存算分离 Warehouse 物理隔离 | Workload Group / 存算分离 Compute Group | YARN 队列 / K8s Namespace + Quota | Quota 组 / 队列隔离 |
| **典型反模式** | 高频小批次写入、大表无分区全扫、全局无 Limit 排序 | 同 StarRocks | 海量小文件、Driver `collect()`、低估 `memoryOverhead` | 分区表漏写分区条件、小文件未合并导致任务膨胀 |

### 6.2 预计算（物化视图 / DWS）vs 现场实时计算 ROI 权衡

在半导体数仓中，切忌走两个极端（全靠明细现场硬算，或者每个临时需求都建一张汇总表）：
- **什么时候必须预计算（建 DWS 或异步物化视图）**：日均查询次数 > 100 次（如晨会看板、管理层驾驶舱）、单次扫描超 5000 万行、口径稳定且能覆盖多个下游指标（如按 `fab_date + product_id + step_id + eqp_id` 汇总的中间宽表）。此时多付出 10%~20% 的存储成本，可换回 80% 以上的集群 CPU 算力节省，ROI 极高。
- **什么时候保留现场明细直查**：良率工程师的临时根因探索（每次筛选条件高度随机，如临时按 Die 坐标、特定参数区间下钻）。此时应依靠**分区裁剪 + 前缀/倒排索引 + 列存压缩 + 独立 Ad-hoc 资源组**兜底，避免建大量“只用一次的僵尸物化视图”徒增刷新开销。

---

## 7. 技术经理与架构师实战管控（SOP与规范）

### 7.1 多租户与读写资源隔离规范

- **底座隔离**：在 StarRocks 存算一体集群中，必须强制划分至少 3 个 Resource Group：`rg_bi_high`（核心看板，CPU 权重 60%、高并发、超时 30s）、`rg_etl_load`（定时汇总与写入，CPU 权重 25%）、`rg_adhoc`（工程师自助探索，CPU 权重 15%、限制单查询内存与并发数、超时 120s）。若采用 Shared-Data 存算分离，直接将 BI 读与 ETL 写部署在独立 CN Warehouse，实现彻底物理防踩踏。
- **Doris 对标迁移**：对应配置 Workload Group（CPU Soft/Hard Limit + Memory Limit + Scan Thread Limit），原理与治理思路完全一致。

### 7.2 SQL 上线评审红线与自动化门禁

1. **开发与 PR 阶段静态拦截**：通过 SQL 审核工具（或 DolphinScheduler 前置校验脚本）拦截 5 类红线：① 分区表未带分区列过滤条件；② 分区列参与函数计算；③ `SELECT *` 用于生产调度 SQL；④ `JOIN` 缺失 `ON` 条件或关联键类型不一致；⑤ 同步写入任务单批提交间隔低于 10s。
2. **运行态慢查询巡检与熔断**：开启 StarRocks 审计日志（`fe.audit.log` 入表分析）与慢查询告警，每日自动推送 Top 10 慢 SQL 与扫描行数 Top 10 SQL 给对应责任人；对单次扫描超阈值且无业务报备的 Ad-hoc 查询自动 Kill 并提示改写建议。
3. **统计信息与小文件定时巡检**：将 `ANALYZE TABLE` 健康度、Tablet `VersionCount`、Spark/Paimon 分区文件数纳入日常运维大盘，做到“指标先于用户报警”。

### 7.3 高峰期防雪崩降级预案

- **一级降级（负载 > 75%）**：自动收紧 `rg_adhoc` 并发上限至 2，大报表全量导出转为异步离线排队，禁止在早 8:00~10:00 晨会高峰执行非核心重算回刷。
- **二级降级（负载 > 90% 或出现连续超时）**：BI 应用层切换至“展示最近一次成功缓存快照 + 页面标注刷新时间”，保护底层 OLAP 集群快速恢复水位，再按 Profile 定位罪魁 SQL 精准治理。

---

## 8. 互联网大厂高频面试真题库

以下 8 道高频面试题结合大厂公开面经考点与半导体数仓/StarRocks 岗位要求设计，覆盖执行计划排障、CBO、高并发看板、高吞吐写入隔离、Spark AQE/DPP、倾斜与 OOM、跨引擎差异及团队治理。

1. **Q1**：（公开面经考点）StarRocks/Doris 中一条线上查询突然变慢，你会如何通过 `EXPLAIN` 和 `Query Profile` 一步步定位瓶颈？
2. **Q2**：（延伸题·本库设计）StarRocks 3.x 的 CBO 优化器是如何选择 Join 顺序和 Join 策略（Broadcast / Shuffle / Bucket Shuffle / Colocate）的？统计信息过期会导致什么生产事故？
3. **Q3**：（公开面经考点）高并发 BI 看板场景下（如产线晨会数百人同时刷良率大屏），除了加机器，从数据建模到 OLAP 引擎层有哪些系统性 QPS 优化手段？
4. **Q4**：（延伸题·本库设计）半导体产线 CP/FDC 实时高吞吐写入的同时，业务方也在高频查询同一张表，如何排查和治理写入对查询性能的拖累？
5. **Q5**：（公开面经考点）Spark SQL 3.5 的 AQE（自适应查询执行）和 DPP（动态分区裁剪）分别解决什么问题？在什么场景下它们会失效？
6. **Q6**：（公开面经考点）Spark 离线作业出现严重数据倾斜或频繁报 Exit Code 137，你的系统化排查步骤和六种治理方案是什么？
7. **Q7**：（延伸题·本库设计）在 MaxCompute 或 Hive 与 StarRocks 混用的数仓体系中，同样做 SQL 调优，两者的核心关注点有哪些本质差异？
8. **Q8**：（延伸题·本库设计）作为数仓负责人，如何建立团队级 SQL 质量与慢查询治理体系，避免“天天救火改慢 SQL”？

---

## 9. 结构化深度参考答案

### 题目1　StarRocks/Doris 慢查询如何通过 EXPLAIN 与 Query Profile 定位瓶颈？

#### 简洁回答

核心原则是**先分清“排队慢”还是“执行慢”，再用 Profile 抓耗时最高的算子和长尾节点**。第一步看 `PendingTime` 判断是不是并发打满在排队；第二步看 `EXPLAIN` 确认分区裁剪和 Join 策略是否合理；第三步在 Query Profile 里沿“Scan（扫了多少）→ Exchange（传了多少）→ Join/Agg（算了多久、有没有长尾倾斜）”逐层定位根因。

#### 深入回答

1. **先看 `EXPLAIN` 与 `EXPLAIN COSTS`**：从下往上查 `OlapScanNode` 的 `partitions` 和 `tablet` 裁剪比例，核对谓词是否因函数或隐式类型转换没下推；从右往左看 `HashJoinNode`（右表是 Build 端），检查是否存在大表被误当小表做 `BROADCAST`，并检查 `cardinality` 是否出现 `UNKNOWN`。
2. **再看 Query Profile（或 `EXPLAIN ANALYZE`）四大关键段**：
   - **调度段**：`PendingTime` 占比高说明是 BE 线程池打满或 Resource Group 队列阻塞，此时改单条 SQL 收益有限，要先查集群并发。
   - **扫描段**：对比 `RowsRead` 和 `RowsReturned`。若读 1 亿返 1 万，说明前缀索引/倒排索引或 Runtime Filter 没生效；若 `IOTime` 占比极高，查磁盘 IO 或 Tablet 版本过多（Compaction 滞后）。
   - **网络段**：看 `Exchange` 的 `NetworkTime` 和 `Receiver WaitTime`，数据量过大通常要通过提前聚合、Colocate Join 或 Bucket Shuffle 压低网络传输。
   - **算子长尾段**：对比同一算子在各 BE/Driver 的 `OperatorTotalTime` Max 与 Avg；若 Max 远超 Avg，直接判定为分桶倾斜或单节点热点。

#### 架构师/技术管理视角

在过往基于 Doris 的数仓运维中，我习惯把审计日志（`fe.audit.log`）实时接入内部监控表，按“总耗时 Top、扫描行数 Top、内存峰值 Top”三张榜单每天自动巡检，而不是等业务报慢才人工翻 Profile。对高频慢 SQL 区分“写法问题（走规范改写）”与“架构问题（补索引、改分桶或建异步物化视图）”，让排障经验沉淀为团队可复用的诊断 Checklist。

---

### 题目2　StarRocks CBO 如何决定 Join 顺序与策略？统计信息过期有何风险？

#### 简洁回答

StarRocks 3.x 的 CBO 基于 Cascades 框架，利用表行数、列 NDV、NULL 比例和直方图估算每个算子的中间结果基数，优先把**过滤后最小的表放到右表（Build 端）**，并在 Colocate > Bucket Shuffle > Broadcast > Shuffle 之间选总代价（CPU + 内存 + 网络）最低的物理策略。统计信息过期会导致基数严重误估，最常见灾难是把亿级大表当小表做 Broadcast Join，瞬间打爆全集群 BE 内存。

#### 深入回答

1. **Join 策略成本排序与触发前提**：
   - **Colocate Join**：两表同属一个 Colocate Group、分桶列类型与顺序及桶数一致且分布健康，直接本地哈希连接，零网络开销。
   - **Bucket Shuffle Join**：左表按 Join Key 分桶且单分区命中，只需将右表按左表分桶规则单边 Shuffle，省去大表网络传输。
   - **Broadcast Join**：右表过滤后体量极小，直接全量广播到左表所在所有 BE，适合星型模型“大事实表 Join 小维表”。
   - **Shuffle（Partitioned）Join**：两张大表且不满足本地/单边分桶条件，双方按 Join Key Hash 重分布。
2. **Runtime Filter 联动**：HashJoin 构建完右表哈希表后，会动态生成 MinMax/IN/Bloom Filter 下推给左表 `OlapScanNode` 提前过滤无效行；若 Join 顺序选反，Runtime Filter 不仅无法下推，反而变成大表建哈希表拖垮内存。
3. **统计信息失效的连锁反应**：在半导体数仓中，每日凌晨批量灌入的新分区若未及时触发 `ANALYZE`，CBO 可能误估行数为极小值，进而选错 Join Reorder 顺序并触发大表 Broadcast，造成全节点 OOM 或查询超时雪崩。

#### 架构师/技术管理视角

治理 CBO 稳定性不能靠人肉加 Hint（Hint 是临时止血药，数据分布一变反而变成性能毒药）。标准工程管控是：① 开启自动统计信息采集（Full + Sample 结合），并在核心大表 ETL 写入后置节点强制挂接 `ANALYZE` 任务；② 对存在严重倾斜的维度列（如主力 `product_id`）补充直方图统计；③ 监控 `EXPLAIN COSTS` 中出现 `UNKNOWN` 统计信息的查询并告警。

---

### 题目3　高并发 BI 看板场景下的系统性 QPS 优化手段？

#### 简洁回答

高并发看板的核心矛盾是“**重复计算亿级明细 + 并发线程争抢**”。系统性优化分四层：① **模型层**把高频指标下沉为 DWS 汇总表或 StarRocks 异步物化视图；② **物理设计层**控制单表分桶数（防线程爆炸）并用 Colocate 消灭网络 Shuffle；③ **引擎缓存层**开启 Query Cache 与 Page Cache；④ **应用与隔离层**在 BI 侧加短时结果缓存，并用 Resource Group 隔离看板与 Ad-hoc 查询。

#### 深入回答

1. **预计算与透明改写（收益最大）**：对产线晨会固定口径的良率、产能、OEE 趋势，构建 StarRocks 分区级异步物化视图；业务 BI 仍查原始表或逻辑视图，CBO 自动透明改写命中物化视图，将扫描量从亿级压到万级。
2. **分桶数与并发度平衡**：很多团队按“离线大查询”思路把日分区建了 128 个桶，结果高并发短查询下每条 SQL 起 128 个扫描线程，200 QPS 瞬间变成 2.5 万线程切换把 CPU 打死。高并发点查/小范围汇总表应精准控制分桶数（单 Tablet 100MB~1GB），并利用前缀索引和分桶裁剪让单条查询只扫 1~几个 Tablet。
3. **多层缓存命中**：开启 StarRocks BE `enable_query_cache` 缓存单节点聚合结果，配合操作系统与存储层 Page Cache 锁住近 7 天热分区；BI 平台针对 T+1 或 5 分钟级刷新卡片增加应用层缓存，挡掉 70%+ 重复并发请求。
4. **SQL 瘦身**：严禁看板底表 `SELECT *`、严禁无 `LIMIT` 全局排序、避免高基数精确 `COUNT(DISTINCT)` 现场硬算（改用 Bitmap 列预存）。

#### 架构师/技术管理视角

看板 QPS 治理本质是 **SLA 分级管理**。在管理上要和业务达成明确协议：核心晨会大屏承诺 P95 < 2s，但必须走标准化 DWS/物化视图和固定筛选维度；而自由下钻的临时分析归入低优资源组，允许排队或限流。用架构分层换取确定性 SLA，比无休止扩容机器的 ROI 高得多。

---

### 题目4　高吞吐实时写入与高频查询并发共存时，如何排查和治理干扰？

#### 简洁回答

高吞吐写入拖垮查询的核心原因通常是**高频小批次提交导致 Tablet 版本堆积（Compaction 风暴）以及磁盘 IOPS/内存争抢**。排查看 `SHOW TABLETS` 的 `VersionCount`、BE 磁盘 IO 与 Compaction 队列；治理按三步走：**写入端攒批减频**（10~30s 一批）→ **存储端优化 Compaction 与 NVMe 盘** → **架构端物理读写隔离**（StarRocks 存算分离独立 Import/Query Warehouse）。

#### 深入回答

1. **根因定位链条**：
   - 先查目标表热点分区的 `VersionCount`（健康值通常 < 100，若冲到 500~1000 甚至报 `-235 Too many versions`，说明写入产生 Rowset 的速度超过了后台 Compaction 合并速度）。
   - 查询读取多版本 Rowset 时被迫做大量读时归并（Merge-on-Read），同时 Compaction 线程吃满磁盘带宽与 CPU，直接拉高查询 `ScanTime` 和 `IOTime`。
   - 此外，大量并发写入的 MemTable 缓存会挤占查询内存池，引发查询溢写或 OOM。
2. **工程治理三板斧**：
   - **源头攒批**：Flink Sink / Stream Load / Routine Load 禁止亚秒级提交，按业务时效容忍度将批次拉大到 `10s~30s` 或 `50MB~200MB`，从源头把版本生成速率砍掉一个数量级。
   - **表模型与 Compaction 调优**：更新类场景（如 MES 过站状态更新）在 StarRocks 中使用 Primary Key 表（Delete-and-Insert 机制，读时无需复杂版本归并），并合理控制 Compaction 并发线程与内存配额，避免后台任务反客为主。
   - **计算资源隔离**：存算一体集群用 Resource Group 限制导入/ETL CPU 与内存占比；在 StarRocks 3.x Shared-Data 存算分离模式下，将实时写入定向到专用 **Import Warehouse**，将 BI 查询定向到 **Query Warehouse**，底层共享对象存储，实现彻底的读写计算隔离。

#### 架构师/技术管理视角

在制造产线场景下，最容易陷入“业务说要实时，开发就把写入间隔设成 1 秒”的陷阱。作为技术负责人，要敢于和工艺/生产团队对齐真实的**端到端决策时效**：绝大多数良率/设备监控看板 15~30 秒延迟与 1 秒延迟对业务动作毫无区别，但对 OLAP 集群的写入成本与稳定性却有天壤之别。把“攒批底线”写进数据接入规范，是最低成本的稳定性保障。

---

### 题目5　Spark SQL 3.5 的 AQE 与 DPP 分别解决什么问题？何时会失效？

#### 简洁回答

**AQE（自适应查询执行）**在 Shuffle 完成后根据真实数据统计动态重优化执行计划，解决三大痛点：合并过小的 Shuffle 分区（防小文件与调度开销）、动态将 SortMergeJoin 降级为 BroadcastHashJoin（消 Shuffle）、自动拆分 Skew Join 倾斜分区。**DPP（动态分区裁剪）**在运行期利用维度表过滤结果裁剪事实表分区，避免全量扫盘。两者都会在遇到非等值 Join、分区列套函数、或广播体积超阈值时失效。

#### 深入回答

1. **AQE 三大机制与失效边界**：
   - **动态合并分区**：只在 Shuffle 后生效；如果作业在写入前显式调用了 `repartition(N)` 或关闭了 `coalescePartitions`，不会自动合并。
   - **动态切 Broadcast Join**：依赖过滤后的实际单边 Shuffle 大小低于 `spark.sql.adaptive.autoBroadcastJoinThreshold`；若表体量仍超阈值、或 Join 类型不支持广播（如 Full Outer Join、Left Outer Join 不能广播左表），则无法切换。
   - **自动拆倾斜分区**：**仅对 SortMergeJoin 生效**，对 `GROUP BY` 聚合倾斜、`COUNT(DISTINCT)` 倾斜和窗口函数 `PARTITION BY` 倾斜均无效！且若某分区大小未同时满足“超中位数 N 倍”和“超最小阈值（默认 256MB）”，也不会触发。
2. **DPP 工作原理与失效边界**：
   - 事实表（如按 `fab_date` 分区的 `dwd_cp_die_test`）与过滤后的维度表做等值 Join 时，Spark 把维度表的过滤子查询作为 Broadcast 过滤器注入到事实表的 `FileSourceScanExec`，跳过不匹配的分区目录。
   - **典型失效**：① 维度表过滤后仍大于 Broadcast 阈值；② 关联键不是分区列，或分区列包了函数/发生隐式类型转换；③ 外连接方向不对（如 `fact LEFT JOIN dim` 无法裁剪 `fact`）；④ 非分区表或数据源不支持下推。

#### 架构师/技术管理视角

AQE 和 DPP 是 Spark 3.x 给平台带来的“免费红利”，但团队不能把它们当成免死金牌。我们的做法是在平台提交模板中默认开启 AQE/DPP 并将 `shuffle.partitions` 按数据分级（小/中/大作业）给默认值，但同时要求核心离线作业必须做 `GROUP BY` 倾斜自检与分区列规范审查——引擎自适应只能兜 70% 的常见场景，剩下 30% 的极端倾斜（如千万行脏 `NULL` Key）仍需靠数据质量治理和加盐方案根治。

---

### 题目6　Spark 离线作业数据倾斜与 Exit Code 137 的系统排查与六法治理？

#### 简洁回答

排查数据倾斜看 Spark UI 的 Stage Task 分布（Max Shuffle Read/耗时远超中位数，99% Task 秒完、1% 卡死）；排查 **Exit Code 137** 要明确它是 Linux/YARN/K8s OOM-Killer 强杀，**主因是堆外内存（`memoryOverhead`）超限而非普通堆内 OOM**。数据倾斜按成本从低到高用六法：过滤脏 Key、转 Broadcast、开 AQE Skew Join、两阶段加盐聚合、倾斜 Key 拆分单独 Join、扩容打散大表 Join。

#### 深入回答

1. **精准区分两类故障**：
   - **数据倾斜**：在 Spark UI 定位卡住的 Stage，观察 Task Summary（Min / Median / Max）的 Shuffle Read Size 和 Duration；若 Max 是 Median 的 10 倍以上，立即抽样对应 Key 的分布（`GROUP BY key ORDER BY COUNT(*) DESC LIMIT 20`），九成能直接抓出大量 `NULL`、空串 `''` 或单一超级热 Key（如某主力产品或某测试虚拟 Lot）。
   - **Exit Code 137**：查 YARN NodeManager 或 K8s Pod Events，通常会明确打印 `Container killed by YARN for exceeding memory limits` 或 `OOMKilled`。根因通常是：① 单 Task 倾斜导致堆外 Netty Shuffle 缓冲、DirectByteBuffer 或 Parquet 向量化读缓存暴涨，突破 `spark.executor.memoryOverhead`；② PySpark UDF 的 Python 子进程内存失控。
2. **数据倾斜治理六法落地**：
   - **法一（过滤/打散脏 Key）**：`NULL`/空串在业务无关联意义时直接过滤；必须保留时拼随机后缀打散。
   - **法二（Broadcast Join）**：小表 < 64MB 直接广播，彻底绕开大表 Shuffle。
   - **法三（AQE Skew Join）**：解决大表 SortMergeJoin 倾斜，零代码侵入。
   - **法四（两阶段加盐聚合）**：解决 `GROUP BY` / `COUNT DISTINCT` 倾斜，局部加盐聚合后再去盐汇总。
   - **法五（热 Key 拆分单独 Join）**：热 Key 子集与小表走 Broadcast，常规 Key 走 Shuffle，再 `UNION ALL`。
   - **法六（双大表扩容打散）**：一侧热 Key 加随机盐 `0~K-1`，另一侧热 Key `EXPLODE` 扩容 K 倍后并行 Join。
3. **137 强杀专项止血**：调大 `spark.executor.memoryOverhead`（从默认 10% 提至 20%~25%）；降低单 Executor Core 数（保证单 Core 分配 3~4GB 内存）；增大 `shuffle.partitions` 减小单 Task 内存峰值。

#### 架构师/技术管理视角

在过往大数据平台实战中，80% 的半夜 137 告警根源都不是“集群内存不够”，而是“上游异常脏数据（如空值激增）引发倾斜 + 作业资源参数一刀切”。技术管理者需要把“空值/热点 Key 监控”前置到 ODS 接入质量门禁，同时在调度平台建立按作业分级（S/M/L）的标准化内存与 Overhead 模板，避免开发随意把单个作业内存拉爆拖垮整个队列。

---

### 题目7　Hive / MaxCompute 与 StarRocks 在 SQL 调优上的本质差异？

#### 简洁回答

本质差异源于**引擎架构定位不同**：Hive/MaxCompute 是面向 TB/PB 级离线批处理的 DAG 引擎（Shuffle 落盘换高容错，吞吐优先），调优核心在**控制 Map/Reduce 并发、消灭小文件、防长尾倾斜与 MapJoin 降 Shuffle**；StarRocks 是面向高并发低延迟的 MPP 全内存向量化引擎（Pipeline 流水线内存直传，延迟优先），调优核心在**分区/分桶裁剪、前缀与倒排索引、Colocate 零 Shuffle、CBO 统计信息、物化视图与并发资源隔离**。

#### 深入回答

1. **存储与索引维度**：
   - Hive 依赖分区 + 文件格式（Parquet/ORC）的统计信息剪枝；MaxCompute 无传统索引，核心靠分区裁剪 + `CLUSTERED BY`（Hash/Range 聚簇）加速，且对高频 Tunnel 写入必须定期执行 `MERGE SMALLFILES`。
   - StarRocks 具备细粒度前缀索引（Short Key）、ZoneMap、BloomFilter、Bitmap/倒排索引及精确分桶裁剪，能在亿级表中毫秒级定位目标行；但分桶数设计过粗或过细都会直接影响高并发 QPS。
2. **Join 与 Shuffle 维度**：
   - Hive/MaxCompute 允许重 Shuffle 落盘，调优重点是 `MAPJOIN` Hint、`SKEWJOIN` Hint（MaxCompute）和防止单 Reduce 内存溢出。
   - StarRocks 默认内存执行，大表双边 Shuffle 和全量排序代价极高，因此更强调建表期用 **Colocate Table** 消灭网络传输，并依赖 **Runtime Filter** 和准确的 **CBO 统计信息**避免误广播。
3. **高并发与读写干扰维度**：
   - Hive/MaxCompute 离线批处理通常无需应对数百 QPS 点查，但要严防海量小文件拖垮 NameNode/元数据服务。
   - StarRocks 必须直面高并发看板与高吞吐实时写入的同集群竞争，需要靠攒批写入、Compaction 监控、Query Cache 和 Resource Group / 存算分离 Warehouse 兜底。

#### 架构师/技术管理视角

很多工程师把写 Hive SQL 的习惯原封不动搬到 StarRocks（比如建大宽表不控分桶、习惯性写多层临时大表 Shuffle、`ORDER BY` 不加 `LIMIT`），结果把实时 OLAP 引擎用成了慢吞吞的批处理引擎。作为数仓负责人，必须在团队内明确**“分层分工”**：重加工、全量历史回溯与复杂多表大宽表拼接留在 Spark/Hive/MaxCompute（或 Paimon 湖层），而面向业务的高并发汇总、多维下钻与秒级看板下沉到 StarRocks，并分别制定两套 SQL 规范。

---

### 题目8　作为数仓负责人，如何建立团队级 SQL 质量与慢查询治理体系？

#### 简洁回答

核心是从“事后救火”转向**“事前规范门禁 + 事中隔离熔断 + 事后审计闭环”**三道防线：事前靠建模与 SQL 评审规范拦住 80% 烂 SQL；事中靠 Resource Group 隔离、超时与内存硬上限防止单条慢 SQL 拖垮全集群；事后靠审计日志自动化排行 + 周度治理复盘，把高频慢查询固化为物化视图或索引规范。

#### 深入回答

1. **事前防线（规范 + 自动化静态检查）**：
   - 制定统一的建模与 SQL 编写红线（分区必带过滤、禁止分区列包函数、禁止生产 `SELECT *`、统一主键数据类型、控制单次导入攒批大小）。
   - 在代码评审与调度上线流水线（DolphinScheduler/Airflow CI）中嵌入静态 SQL 校验规则与 `EXPLAIN` 预检，不合规直接打回。
2. **事中防线（隔离 + 限流 + 降级）**：
   - 严格隔离 BI 看板、离线 ETL、Ad-hoc 探索三类负载的 Resource Group / Warehouse，配置不同的 CPU 权重、并发队列与 `exec_mem_limit` / `query_timeout`。
   - 对大查询启用自动熔断与大报表异步导出机制，高峰期优先保核心产线大屏 SLA。
3. **事后防线（可观测 + 闭环治理）**：
   - 将 StarRocks `fe.audit.log`、Spark History 指标入库，构建每日慢查询治理看板（按耗时、扫描行数、内存、失败率排名，直接关联到提交人与所属业务域）。
   - 每周固定 30 分钟慢查询治理例会：Top 5 慢 SQL 必须给出明确归因（写法改写 / 补索引 / 建异步物化视图 / 调分桶）并追踪优化前后的 P95 对比收益。

#### 架构师/技术管理视角

慢查询治理本质是**组织协同与激励问题**。如果只靠架构师天天帮业务改 SQL，团队永远长不大。有效的管理机制是“工具赋能 + 责任到人”：把 `EXPLAIN ANALYZE` 排查手册和常见反模式做成团队内训与自检清单，将核心链路 SLA 达标率与慢查询整改率纳入数仓团队季度工程质量度量，让“写高效 SQL”成为每个数仓工程师的肌肉记忆。

---

## 10. 知识自检与口述推演清单

### 10.1 脱稿白板推演自检表

- [ ] **3 分钟白板推演 1**：画出一条 SQL 在 StarRocks 从 FE 解析、CBO 规划、Runtime Filter 下推到 BE Pipeline 执行的完整链路，并标出 6 个核心 Query Profile 指标分别对应哪个环节。
- [ ] **3 分钟白板推演 2**：面对“晨会 BI 看板突然全部超时”，按决策树口述 5 分钟止血与根因定位步骤。
- [ ] **3 分钟白板推演 3**：对比 Spark AQE、DPP 与 StarRocks CBO/物化视图的异同，并讲清楚 Exit Code 137 为什么不是普通 Java Heap OOM。
- [ ] **实操演练**：合上答案，在白板或本地 SQLite 环境下独立写出下方全部 11 道半导体场景 SQL，并确保运行 `python3 scripts/verify_cxmt_sql.py` 全部 PASS。

### 附：手写 SQL 题集

> 以下 11 道半导体制造数仓高频手写 SQL 真题均基于标准 SQL（SQLite 3.25+ 可直接执行，并配套 `scripts/verify_cxmt_sql.py` 自动化核验），每题均附带核心思路、易错点及 StarRocks / Spark SQL 生产语法差异。

#### 手写题1：按产品 + 工厂日计算 CP 良率（重测取最终结果 + 07:30 切日）

- **业务场景**：DRAM 中测（CP）允许对同一片 Wafer 的同一颗 Die 重测，口径要求只取每颗 Die 最后一次测试结果（`bin_code = 1` 为 Pass），且半导体厂通常按早 `07:30` 划分工厂日（`fab_date`，例如 `2026-12-02 06:00:00` 归属 `2026-12-01`）。按 `product_id, fab_date` 输出总 Die 数、Pass 数与 CP 良率（保留 4 位小数），按 `product_id, fab_date` 升序。
- **思路与易错点**：
  1. **先去重再归日还是先归日再去重**：必须先按 `(wafer_id, die_x, die_y)` 取最终测试记录，再以最终测试时间计算 `fab_date`，否则跨日重测会把同一颗 Die 在两天各算一次。
  2. **排序键防并列**：若同一秒有多条测试，需叠加 `test_seq DESC` 保证唯一性；SQLite 整数相除会截断，分子需乘 `1.0`。
- **StarRocks / Spark 语法差异**：SQLite 用 `DATE(test_time, '-7 hours', '-30 minutes')`；StarRocks 用 `TO_DATE(DATE_SUB(test_time, INTERVAL 450 MINUTE))`；Spark SQL 用 `TO_DATE(test_time - INTERVAL 450 MINUTES)`。

```sql
CREATE TABLE dwd_cp_die_test (
    product_id TEXT,
    wafer_id TEXT,
    die_x INT,
    die_y INT,
    test_seq INT,
    test_time TEXT,
    bin_code INT
);
INSERT INTO dwd_cp_die_test VALUES
('DDR5_16G', 'W01', 1, 1, 1, '2026-12-01 08:00:00', 5),
('DDR5_16G', 'W01', 1, 1, 2, '2026-12-01 09:00:00', 1),
('DDR5_16G', 'W01', 1, 2, 1, '2026-12-01 10:00:00', 1),
('DDR5_16G', 'W01', 1, 3, 1, '2026-12-02 06:30:00', 8),
('DDR5_16G', 'W02', 1, 1, 1, '2026-12-02 08:00:00', 1),
('DDR5_16G', 'W02', 1, 2, 1, '2026-12-02 08:05:00', 9),
('LPDDR5_12G', 'W03', 1, 1, 1, '2026-12-01 07:20:00', 1),
('LPDDR5_12G', 'W03', 1, 2, 1, '2026-12-01 08:10:00', 1);
```

```sql
WITH final_die AS (
    SELECT
        product_id,
        wafer_id,
        die_x,
        die_y,
        bin_code,
        DATE(test_time, '-7 hours', '-30 minutes') AS fab_date,
        ROW_NUMBER() OVER (
            PARTITION BY wafer_id, die_x, die_y
            ORDER BY test_time DESC, test_seq DESC
        ) AS rn
    FROM dwd_cp_die_test
)
SELECT
    product_id,
    fab_date,
    COUNT(*) AS total_die,
    SUM(CASE WHEN bin_code = 1 THEN 1 ELSE 0 END) AS pass_die,
    ROUND(SUM(CASE WHEN bin_code = 1 THEN 1 ELSE 0 END) * 1.0 / COUNT(*), 4) AS cp_yield
FROM final_die
WHERE rn = 1
GROUP BY product_id, fab_date
ORDER BY product_id ASC, fab_date ASC;
```

```json
[
  ["DDR5_16G", "2026-12-01", 3, 2, 0.6667],
  ["DDR5_16G", "2026-12-02", 2, 1, 0.5],
  ["LPDDR5_12G", "2026-11-30", 1, 1, 1.0],
  ["LPDDR5_12G", "2026-12-01", 1, 1, 1.0]
]
```

#### 手写题2：每个 Lot 的 Cycle Time 及各 Step 等待时间（LAG / 窗口聚合）

- **业务场景**：给定 MES 过站表 `dwd_mes_lot_move`，计算每个 Lot 在每道 Step 的排队等待时间 `wait_min`（本 Step `move_in_time` 减去上一 Step `move_out_time`，首道站点为 `0.0`）、本 Step 加工时间 `proc_min`，以及该 Lot 的总周期 `lot_cycle_min`（最后一道 `move_out_time` 减去首道 `move_in_time`），单位均为分钟（保留 2 位小数），按 `lot_id, step_seq` 升序。
- **思路与易错点**：
  1. 使用 `LAG(move_out_time) OVER (PARTITION BY lot_id ORDER BY step_seq)` 取上一站点出站时间；首站 `LAG` 为 `NULL`，用 `COALESCE(..., 0.0)` 兜底。
  2. 总 Cycle Time 用 `MAX(move_out_time) OVER (PARTITION BY lot_id)` 与 `MIN(move_in_time) OVER (PARTITION BY lot_id)` 一次窗口算出，避免二次自关联。
- **StarRocks / Spark 语法差异**：时间差在 SQLite 用 `(julianday(t2) - julianday(t1)) * 1440.0`；StarRocks 用 `TIMESTAMPDIFF(SECOND, t1, t2) / 60.0`；Spark SQL 用 `(UNIX_TIMESTAMP(t2) - UNIX_TIMESTAMP(t1)) / 60.0`。

```sql
CREATE TABLE dwd_mes_lot_move (
    lot_id TEXT,
    step_seq INT,
    step_id TEXT,
    move_in_time TEXT,
    move_out_time TEXT
);
INSERT INTO dwd_mes_lot_move VALUES
('LOT_A', 1, 'CLEAN', '2026-12-01 08:00:00', '2026-12-01 08:30:00'),
('LOT_A', 2, 'LITHO', '2026-12-01 09:15:00', '2026-12-01 10:00:00'),
('LOT_A', 3, 'ETCH',  '2026-12-01 10:10:00', '2026-12-01 11:00:00'),
('LOT_B', 1, 'CLEAN', '2026-12-01 08:00:00', '2026-12-01 08:45:00'),
('LOT_B', 2, 'LITHO', '2026-12-01 09:00:00', '2026-12-01 09:30:00');
```

```sql
WITH base AS (
    SELECT
        lot_id,
        step_seq,
        step_id,
        move_in_time,
        move_out_time,
        LAG(move_out_time) OVER (PARTITION BY lot_id ORDER BY step_seq) AS prev_out_time,
        MIN(move_in_time) OVER (PARTITION BY lot_id) AS lot_start_time,
        MAX(move_out_time) OVER (PARTITION BY lot_id) AS lot_end_time
    FROM dwd_mes_lot_move
)
SELECT
    lot_id,
    step_seq,
    step_id,
    ROUND(COALESCE((julianday(move_in_time) - julianday(prev_out_time)) * 1440.0, 0.0), 2) AS wait_min,
    ROUND((julianday(move_out_time) - julianday(move_in_time)) * 1440.0, 2) AS proc_min,
    ROUND((julianday(lot_end_time) - julianday(lot_start_time)) * 1440.0, 2) AS lot_cycle_min
FROM base
ORDER BY lot_id ASC, step_seq ASC;
```

```json
[
  ["LOT_A", 1, "CLEAN", 0.0, 30.0, 180.0],
  ["LOT_A", 2, "LITHO", 45.0, 45.0, 180.0],
  ["LOT_A", 3, "ETCH", 10.0, 50.0, 180.0],
  ["LOT_B", 1, "CLEAN", 0.0, 45.0, 90.0],
  ["LOT_B", 2, "LITHO", 15.0, 30.0, 90.0]
]
```

#### 手写题3：良率损失 BIN Pareto Top 5 及累计占比

- **业务场景**：在良率分析（YMS）中，需剔除 Pass BIN（`bin_code = 1`），统计各类失效 BIN 的失效 Die 数量，取 Top 5（按 `fail_cnt DESC, bin_code ASC`），并计算每个 BIN 占**全部失效 Die 总数**的比例 `fail_pct` 与 Pareto 累计占比 `cum_fail_pct`（保留 4 位小数）。
- **思路与易错点**：
  1. **分母口径陷阱**：Pareto 占比的分母必须是**全部失效 Die（包含 Top 5 之外的长尾 BIN）**，而非仅 Top 5 之和！因此必须先在未截断前用 `SUM(fail_cnt) OVER ()` 算好总失效数和累计值，最后再 `WHERE rn <= 5`。
  2. **窗口帧边界**：`SUM(fail_cnt) OVER (ORDER BY fail_cnt DESC, bin_code ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`，显式写 `ROWS BETWEEN` 可避免 `fail_cnt` 并列时默认 `RANGE` 模式把同值合并累加的经典坑。
- **StarRocks / Spark 语法差异**：标准 ANSI SQL 窗口函数，StarRocks 3.x 与 Spark 3.5 写法完全一致。

```sql
CREATE TABLE dwd_cp_bin_loss (
    wafer_id TEXT,
    bin_code INT,
    die_cnt INT
);
INSERT INTO dwd_cp_bin_loss VALUES
('W01', 1, 900),
('W01', 5, 40),
('W01', 8, 25),
('W01', 12, 15),
('W01', 15, 10),
('W01', 20, 6),
('W01', 25, 4);
```

```sql
WITH fail_agg AS (
    SELECT bin_code, SUM(die_cnt) AS fail_cnt
    FROM dwd_cp_bin_loss
    WHERE bin_code <> 1
    GROUP BY bin_code
),
ranked AS (
    SELECT
        bin_code,
        fail_cnt,
        SUM(fail_cnt) OVER () AS total_fail,
        SUM(fail_cnt) OVER (
            ORDER BY fail_cnt DESC, bin_code ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS cum_fail,
        ROW_NUMBER() OVER (ORDER BY fail_cnt DESC, bin_code ASC) AS rn
    FROM fail_agg
)
SELECT
    bin_code,
    fail_cnt,
    ROUND(fail_cnt * 1.0 / total_fail, 4) AS fail_pct,
    ROUND(cum_fail * 1.0 / total_fail, 4) AS cum_fail_pct
FROM ranked
WHERE rn <= 5
ORDER BY rn ASC;
```

```json
[
  [5, 40, 0.4, 0.4],
  [8, 25, 0.25, 0.65],
  [12, 15, 0.15, 0.8],
  [15, 10, 0.1, 0.9],
  [20, 6, 0.06, 0.96]
]
```

#### 手写题4：SPC 判异——连续 7 点在中心线同侧（Gaps-and-Islands）

- **业务场景**：SPC（统计过程控制）经典判异规则之一：同一机台、同一工艺参数按采样序号 `sample_seq` 排序，若出现**连续 ≥ 7 个点**严格位于中心线 `cl` 的同一侧（全 > `cl` 记为 `HIGH`，全 < `cl` 记为 `LOW`；等于 `cl` 记为 `ON_CL` 且打断连续性），则触发漂移告警。输出告警区间的 `eqp_id, param_name, side, start_seq, end_seq, run_len`。
- **思路与易错点**：
  1. **通用双 `ROW_NUMBER` 差值法**：比直接用 `sample_seq - rn` 更健壮（即使生产采样序号存在跳号/缺失也能精准分组）：全局序号 `rn_all` 减去同侧分组序号 `rn_side`，连续同侧点的 `rn_all - rn_side` 必为同一常数。
  2. **过滤 `ON_CL` 的时机**：必须在算完 `rn_all` 之后再过滤 `side IN ('HIGH', 'LOW')`，否则正好落在中心线上的点会被提前删掉，导致其左右两段被错误拼成连续！
- **StarRocks / Spark 语法差异**：标准窗口函数，StarRocks 与 Spark SQL 写法完全一致。

```sql
CREATE TABLE dwd_spc_sample (
    eqp_id TEXT,
    param_name TEXT,
    sample_seq INT,
    val REAL,
    cl REAL
);
INSERT INTO dwd_spc_sample VALUES
('EQP01', 'THK', 1, 10.2, 10.0),
('EQP01', 'THK', 2, 10.3, 10.0),
('EQP01', 'THK', 3, 10.0, 10.0),
('EQP01', 'THK', 4, 10.1, 10.0),
('EQP01', 'THK', 5, 10.4, 10.0),
('EQP01', 'THK', 6, 10.2, 10.0),
('EQP01', 'THK', 7, 10.5, 10.0),
('EQP01', 'THK', 8, 10.3, 10.0),
('EQP01', 'THK', 9, 10.6, 10.0),
('EQP01', 'THK', 10, 10.1, 10.0),
('EQP01', 'THK', 11, 9.8, 10.0);
```

```sql
WITH tagged AS (
    SELECT
        eqp_id,
        param_name,
        sample_seq,
        CASE
            WHEN val > cl THEN 'HIGH'
            WHEN val < cl THEN 'LOW'
            ELSE 'ON_CL'
        END AS side
    FROM dwd_spc_sample
),
numbered AS (
    SELECT
        eqp_id,
        param_name,
        sample_seq,
        side,
        ROW_NUMBER() OVER (PARTITION BY eqp_id, param_name ORDER BY sample_seq)
      - ROW_NUMBER() OVER (PARTITION BY eqp_id, param_name, side ORDER BY sample_seq) AS grp_id
    FROM tagged
)
SELECT
    eqp_id,
    param_name,
    side,
    MIN(sample_seq) AS start_seq,
    MAX(sample_seq) AS end_seq,
    COUNT(*) AS run_len
FROM numbered
WHERE side IN ('HIGH', 'LOW')
GROUP BY eqp_id, param_name, side, grp_id
HAVING COUNT(*) >= 7
ORDER BY eqp_id ASC, param_name ASC, start_seq ASC;
```

```json
[
  ["EQP01", "THK", "HIGH", 4, 10, 7]
]
```

#### 手写题5：设备状态区间按天拆分并计算每台设备每日 Uptime（跨天拆分）

- **业务场景**：设备自动化系统（EAP）按状态变更上报区间记录（`PRD` 生产、`SBY` 待机、`UDT` 非计划宕机），单条状态区间可能跨越多天。要求按自然日拆分每条区间，汇总每台设备每天的 `prd_min`、`sby_min`、`udt_min`（分钟，保留 1 位小数）以及 SEMI E10 稼动率 `uptime_pct = (PRD + SBY) / (PRD + SBY + UDT)`（保留 4 位小数）。
- **思路与易错点**：
  1. **跨天切割**：用 `WITH RECURSIVE` 从 `start_time` 开始，若次日 `00:00:00` 严格小于 `end_time`，则切出当日片段并递归推进到次日 `00:00:00`；否则本段直接终止于 `end_time`。
  2. **整点边界防空片**：当 `end_time` 恰好是次日 `00:00:00`（如 `2026-12-03 00:00:00`）时，递归条件必须用严格小于 `<`，防止多切出一天 0 分钟的幽灵行。
- **StarRocks / Spark 语法差异**：Spark SQL 中常用 `SEQUENCE(TO_DATE(start_time), TO_DATE(end_time - INTERVAL 1 SECOND), INTERVAL 1 DAY)` 配合 `LATERAL VIEW EXPLODE` 替代递归 CTE；StarRocks 3.x 可结合 `TABLE(generate_series(...))` 或日期维表做区间关联拆分，性能远高于递归。

```sql
CREATE TABLE dwd_eqp_state (
    eqp_id TEXT,
    state TEXT,
    start_time TEXT,
    end_time TEXT
);
INSERT INTO dwd_eqp_state VALUES
('EQP01', 'PRD', '2026-12-01 00:00:00', '2026-12-01 18:00:00'),
('EQP01', 'UDT', '2026-12-01 18:00:00', '2026-12-02 02:00:00'),
('EQP01', 'SBY', '2026-12-02 02:00:00', '2026-12-02 08:00:00'),
('EQP01', 'PRD', '2026-12-02 08:00:00', '2026-12-03 00:00:00');
```

```sql
WITH RECURSIVE split_seg AS (
    SELECT
        eqp_id,
        state,
        start_time AS seg_start,
        MIN(end_time, datetime(DATE(start_time, '+1 day') || ' 00:00:00')) AS seg_end,
        end_time AS orig_end
    FROM dwd_eqp_state
    UNION ALL
    SELECT
        eqp_id,
        state,
        seg_end AS seg_start,
        MIN(orig_end, datetime(DATE(seg_end, '+1 day') || ' 00:00:00')) AS seg_end,
        orig_end
    FROM split_seg
    WHERE seg_end < orig_end
),
daily AS (
    SELECT
        eqp_id,
        DATE(seg_start) AS stat_date,
        ROUND(SUM(CASE WHEN state = 'PRD' THEN (julianday(seg_end) - julianday(seg_start)) * 1440.0 ELSE 0 END), 1) AS prd_min,
        ROUND(SUM(CASE WHEN state = 'SBY' THEN (julianday(seg_end) - julianday(seg_start)) * 1440.0 ELSE 0 END), 1) AS sby_min,
        ROUND(SUM(CASE WHEN state = 'UDT' THEN (julianday(seg_end) - julianday(seg_start)) * 1440.0 ELSE 0 END), 1) AS udt_min
    FROM split_seg
    GROUP BY eqp_id, DATE(seg_start)
)
SELECT
    eqp_id,
    stat_date,
    prd_min,
    sby_min,
    udt_min,
    ROUND((prd_min + sby_min) * 1.0 / (prd_min + sby_min + udt_min), 4) AS uptime_pct
FROM daily
ORDER BY eqp_id ASC, stat_date ASC;
```

```json
[
  ["EQP01", "2026-12-01", 1080.0, 0.0, 360.0, 0.75],
  ["EQP01", "2026-12-02", 960.0, 360.0, 120.0, 0.9167]
]
```

#### 手写题6：共性分析——低良率 Top N Wafer 机台分布 vs 全体分布（比例差与提升度）

- **业务场景**：当良率出现异常波动时，良率工程师常做共性分析（Commonality Analysis）：抽取良率最低的 `N = 2` 片 Wafer，统计它们在关键站点 `LITHO_01` 使用各机台的占比 `low_ratio`、与全体经过该站点的机台占比 `all_ratio` 对比，计算比例差 `ratio_diff = low_ratio - all_ratio` 与提升度 `lift = low_ratio / all_ratio`（均保留 4 位小数），按 `lift DESC, eqp_id ASC` 定位嫌疑机台。
- **思路与易错点**：
  1. **窗口函数一次扫描**：先将站点过站记录与 Wafer 良率关联并打上良率升序排名 `rn <= 2` 标记（`is_low`），即可在同一组聚合内同时算出 `all_cnt` 和 `low_cnt`，无需对大表扫两遍。
  2. **除零保护**：用 `NULLIF(all_ratio, 0)` 或 `CASE WHEN` 避免除零异常；注意分子分母均为浮点数运算。
- **StarRocks / Spark 语法差异**：标准 ANSI SQL，两引擎写法完全一致；在生产海量数据下，建议对 `step_id` 建前缀/倒排索引或按 `step_id` 分区。

```sql
CREATE TABLE dws_wafer_yield (
    wafer_id TEXT,
    cp_yield REAL
);
CREATE TABLE dwd_mes_step_eqp (
    wafer_id TEXT,
    step_id TEXT,
    eqp_id TEXT
);
INSERT INTO dws_wafer_yield VALUES
('W01', 0.60),
('W02', 0.65),
('W03', 0.92),
('W04', 0.95),
('W05', 0.96);
INSERT INTO dwd_mes_step_eqp VALUES
('W01', 'LITHO_01', 'EQP_A'),
('W02', 'LITHO_01', 'EQP_A'),
('W03', 'LITHO_01', 'EQP_A'),
('W04', 'LITHO_01', 'EQP_B'),
('W05', 'LITHO_01', 'EQP_B'),
('W01', 'ETCH_01',  'EQP_C');
```

```sql
WITH step_wafer AS (
    SELECT
        e.eqp_id,
        e.wafer_id,
        ROW_NUMBER() OVER (ORDER BY y.cp_yield ASC, e.wafer_id ASC) AS yield_rn
    FROM dwd_mes_step_eqp e
    JOIN dws_wafer_yield y ON e.wafer_id = y.wafer_id
    WHERE e.step_id = 'LITHO_01'
),
eqp_stats AS (
    SELECT
        eqp_id,
        COUNT(*) AS all_cnt,
        SUM(CASE WHEN yield_rn <= 2 THEN 1 ELSE 0 END) AS low_cnt,
        SUM(COUNT(*)) OVER () AS total_all_cnt,
        SUM(SUM(CASE WHEN yield_rn <= 2 THEN 1 ELSE 0 END)) OVER () AS total_low_cnt
    FROM step_wafer
    GROUP BY eqp_id
)
SELECT
    eqp_id,
    ROUND(low_cnt * 1.0 / total_low_cnt, 4) AS low_ratio,
    ROUND(all_cnt * 1.0 / total_all_cnt, 4) AS all_ratio,
    ROUND(low_cnt * 1.0 / total_low_cnt - all_cnt * 1.0 / total_all_cnt, 4) AS ratio_diff,
    ROUND((low_cnt * 1.0 / total_low_cnt) / (all_cnt * 1.0 / total_all_cnt), 4) AS lift
FROM eqp_stats
ORDER BY lift DESC, eqp_id ASC;
```

```json
[
  ["EQP_A", 1.0, 0.6, 0.4, 1.6667],
  ["EQP_B", 0.0, 0.4, -0.4, 0.0]
]
```

#### 手写题7：WIP 快照——给定过站流水求指定时点各 Step 在制品数

- **业务场景**：生产计划（PC）需在任意整点（本例 `'2026-12-01 10:00:00'`）还原产线各工艺站点的在制品（WIP, Work In Process）Lot 数量。规则为左闭右开区间：`move_in_time <= snapshot_time` 且（`move_out_time IS NULL` 或 `move_out_time > snapshot_time`）。输出 `step_id, wip_lot_cnt`，按 `step_id` 升序。
- **思路与易错点**：
  1. **左闭右开防重复计数**：若某 Lot 恰好在 `10:00:00` 从 `CLEAN` 出站并在 `10:00:00` 进入 `LITHO`，只有严格遵循 `move_in <= T AND (move_out IS NULL OR move_out > T)`，才能保证它在 `10:00:00` 只归属 `LITHO` 而不会被两站重复计算。
  2. **去重习惯**：生产流水若存在重传，建议用 `COUNT(DISTINCT lot_id)` 替代 `COUNT(*)`。
- **StarRocks / Spark 语法差异**：标准 SQL 一致；生产上为避免扫全历史过站流水，需结合分区裁剪（如只扫 `fab_date >= DATE_SUB(snapshot_date, 30)` 内的活跃分区）。

```sql
CREATE TABLE dwd_mes_wip_log (
    lot_id TEXT,
    step_id TEXT,
    move_in_time TEXT,
    move_out_time TEXT
);
INSERT INTO dwd_mes_wip_log VALUES
('L01', 'CLEAN', '2026-12-01 09:00:00', '2026-12-01 10:00:00'),
('L01', 'LITHO', '2026-12-01 10:00:00', '2026-12-01 11:00:00'),
('L02', 'LITHO', '2026-12-01 09:30:00', NULL),
('L03', 'ETCH',  '2026-12-01 09:45:00', '2026-12-01 10:30:00'),
('L04', 'ETCH',  '2026-12-01 10:05:00', NULL);
```

```sql
SELECT
    step_id,
    COUNT(DISTINCT lot_id) AS wip_lot_cnt
FROM dwd_mes_wip_log
WHERE move_in_time <= '2026-12-01 10:00:00'
  AND (move_out_time IS NULL OR move_out_time > '2026-12-01 10:00:00')
GROUP BY step_id
ORDER BY step_id ASC;
```

```json
[
  ["ETCH", 1],
  ["LITHO", 2]
]
```

#### 手写题8：Wafer Map 空间良率——边缘区域（半径 > R）vs 中心区域良率差

- **业务场景**：DRAM 边缘效应（Edge Die Loss）是良率排查重点。给定 Wafer Map 的 Die 坐标 `(die_x, die_y)`（以圆心 `(0, 0)` 为基准）与测试结果（`bin_code = 1` 为 Pass），定义距圆心欧氏距离 `SQRT(die_x^2 + die_y^2) > 2.0` 为边缘区（`EDGE`），否则为中心区（`CENTER`）。按 `wafer_id` 输出 `center_yield`、`edge_yield` 及 `yield_diff = center_yield - edge_yield`（保留 4 位小数）。
- **思路与易错点**：
  1. **避免 `SQRT` 计算开销技巧**：在生产亿级查询中，`die_x * die_x + die_y * die_y > 4.0` 与 `SQRT(...) > 2.0` 数学等价但省去开方运算；本题同时演示 `SQRT` 以直观对齐公式。
  2. **单边为空处理**：条件聚合中若某区无 Die，分母用 `NULLIF(SUM(...), 0)` 避免除零。
- **StarRocks / Spark 语法差异**：`SQRT`、`CASE WHEN` 为全引擎标准函数，StarRocks 与 Spark SQL 写法一致。

```sql
CREATE TABLE dwd_wafer_map (
    wafer_id TEXT,
    die_x INT,
    die_y INT,
    bin_code INT
);
INSERT INTO dwd_wafer_map VALUES
('W01', 0, 0, 1),
('W01', 1, 1, 1),
('W01', 2, 0, 1),
('W01', 0, 2, 5),
('W01', 2, 2, 5),
('W01', 3, 0, 1),
('W01', -3, 0, 8),
('W01', 0, -3, 9);
```

```sql
WITH zoned AS (
    SELECT
        wafer_id,
        CASE WHEN SQRT(die_x * die_x + die_y * die_y) > 2.0 THEN 'EDGE' ELSE 'CENTER' END AS zone,
        CASE WHEN bin_code = 1 THEN 1 ELSE 0 END AS is_pass
    FROM dwd_wafer_map
),
agg AS (
    SELECT
        wafer_id,
        SUM(CASE WHEN zone = 'CENTER' THEN is_pass ELSE 0 END) * 1.0
          / NULLIF(SUM(CASE WHEN zone = 'CENTER' THEN 1 ELSE 0 END), 0) AS center_yield,
        SUM(CASE WHEN zone = 'EDGE' THEN is_pass ELSE 0 END) * 1.0
          / NULLIF(SUM(CASE WHEN zone = 'EDGE' THEN 1 ELSE 0 END), 0) AS edge_yield
    FROM zoned
    GROUP BY wafer_id
)
SELECT
    wafer_id,
    ROUND(center_yield, 4) AS center_yield,
    ROUND(edge_yield, 4) AS edge_yield,
    ROUND(center_yield - edge_yield, 4) AS yield_diff
FROM agg
ORDER BY wafer_id ASC;
```

```json
[
  ["W01", 0.75, 0.25, 0.5]
]
```

#### 手写题9：Lot 族谱递归追溯（`WITH RECURSIVE` 含防环）

- **业务场景**：DRAM 产线中母批会因工程实验或异常处理发生拆批（`SPLIT`）与合批（`MERGE`）。当终测发现子批 `'L1_A_1'` 良率异常时，需沿 `dwd_lot_genealogy` 向上递归追溯全部祖先母批，输出 `ancestor_lot, depth, op_type, trace_path`，按 `depth ASC, ancestor_lot ASC` 排序。
- **思路与易错点**：
  1. **多父节点与防环**：合批（`MERGE`）会导致一个子批拥有多个直接母批；生产数据若存在异常录入环路，递归必须加路径防环条件（`INSTR(trace_path, ...) = 0`）与最大深度保护（`depth < 10`）。
  2. **去重考量**：若存在菱形拆合拓扑（同一祖先经两条路径到达），外层可按 `(ancestor_lot)` 取最小深度或保留全部路径。
- **StarRocks / Spark 语法差异**：Spark SQL 3.4+ 与 PostgreSQL/SQLite 支持 `WITH RECURSIVE`；StarRocks 截至 3.x 部分版本对递归 CTE 支持有限，生产上常采用**离线 Spark/GraphFrames 预计算闭包表（Closure Table）**或固定层数自关联写入 StarRocks 供毫秒级查询。

> [!WARNING] 待核实：StarRocks 3.3+/3.5 最新小版本对 `WITH RECURSIVE` 的语法支持边界需以对应版本官方 Release Notes 为准。

```sql
CREATE TABLE dwd_lot_genealogy (
    parent_lot_id TEXT,
    child_lot_id TEXT,
    op_type TEXT
);
INSERT INTO dwd_lot_genealogy VALUES
('L1',   'L1_A',   'SPLIT'),
('L1',   'L1_B',   'SPLIT'),
('L1_A', 'L1_A_1', 'SPLIT'),
('L1_A', 'L1_A_2', 'SPLIT'),
('L2',   'L1_A_1', 'MERGE');
```

```sql
WITH RECURSIVE lineage AS (
    SELECT
        parent_lot_id AS ancestor_lot,
        1 AS depth,
        op_type,
        child_lot_id || '<-' || parent_lot_id AS trace_path
    FROM dwd_lot_genealogy
    WHERE child_lot_id = 'L1_A_1'
    UNION ALL
    SELECT
        g.parent_lot_id AS ancestor_lot,
        l.depth + 1 AS depth,
        g.op_type,
        l.trace_path || '<-' || g.parent_lot_id AS trace_path
    FROM lineage l
    JOIN dwd_lot_genealogy g ON l.ancestor_lot = g.child_lot_id
    WHERE l.depth < 10
      AND INSTR('<-' || l.trace_path || '<-', '<-' || g.parent_lot_id || '<-') = 0
)
SELECT ancestor_lot, depth, op_type, trace_path
FROM lineage
ORDER BY depth ASC, ancestor_lot ASC;
```

```json
[
  ["L1_A", 1, "SPLIT", "L1_A_1<-L1_A"],
  ["L2", 1, "MERGE", "L1_A_1<-L2"],
  ["L1", 2, "SPLIT", "L1_A_1<-L1_A<-L1"]
]
```

#### 手写题10：拉链表——设备维表 SCD2 的每日合并生成 SQL

- **业务场景**：设备维表 `dim_eqp_zip` 采用 SCD Type 2 拉链表保存历史状态（当前有效行 `end_date = '9999-12-31'`）。给定截至 `2026-12-01` 的历史拉链表与 `2026-12-02` 的当日状态表 `ods_eqp_delta`，生成 `2026-12-02` 合并后的完整拉链表：历史已闭链行保留；当前有效行若属性无变化则保留，若变化则旧行闭链至 `'2026-12-01'` 并新增开链行；新增设备直接开链。按 `eqp_id ASC, start_date ASC` 排序。
- **思路与易错点**：
  1. **三段式 `UNION ALL` 结构最清晰**：① 原历史闭链行 + 当日未变化的当前行；② 当日发生变化的旧当前行（`end_date` 改为前一天 `'2026-12-01'`）；③ 当日发生变化的新值行 + 当日新增设备行（`start_date = '2026-12-02', end_date = '9999-12-31'`）。
  2. **NULL 安全比较**：生产中字段可能为 `NULL`，`a.col <> b.col` 会漏判 `NULL` 变化，应使用 `IS NOT`（SQLite）或 `<=>`（StarRocks/Spark NULL-safe equal）。
- **StarRocks / Spark 语法差异**：SQLite 用 `IS NOT` 做 NULL 安全不等判断；StarRocks/Spark SQL 用 `NOT (a.col <=> b.col)`；离线 Hive/Spark 常用每日覆写分区或 Paimon/Iceberg `MERGE INTO` 维护拉链。

```sql
CREATE TABLE dim_eqp_zip (
    eqp_id TEXT,
    bay_name TEXT,
    status TEXT,
    start_date TEXT,
    end_date TEXT
);
CREATE TABLE ods_eqp_delta (
    eqp_id TEXT,
    bay_name TEXT,
    status TEXT
);
INSERT INTO dim_eqp_zip VALUES
('EQP01', 'BAY1', 'RUN', '2026-11-01', '2026-11-30'),
('EQP01', 'BAY1', 'PM',  '2026-12-01', '9999-12-31'),
('EQP02', 'BAY2', 'RUN', '2026-11-15', '9999-12-31');
INSERT INTO ods_eqp_delta VALUES
('EQP01', 'BAY1', 'RUN'),
('EQP02', 'BAY2', 'RUN'),
('EQP03', 'BAY3', 'IDLE');
```

```sql
WITH active_zip AS (
    SELECT * FROM dim_eqp_zip WHERE end_date = '9999-12-31'
)
-- 1. 历史已闭链记录原样保留
SELECT eqp_id, bay_name, status, start_date, end_date
FROM dim_eqp_zip
WHERE end_date < '9999-12-31'
UNION ALL
-- 2. 当前有效记录：未变化保持 9999-12-31；有变化则闭链至 2026-12-01
SELECT
    z.eqp_id,
    z.bay_name,
    z.status,
    z.start_date,
    CASE
        WHEN d.eqp_id IS NOT NULL
         AND (z.bay_name IS NOT d.bay_name OR z.status IS NOT d.status)
        THEN '2026-12-01'
        ELSE z.end_date
    END AS end_date
FROM active_zip z
LEFT JOIN ods_eqp_delta d ON z.eqp_id = d.eqp_id
UNION ALL
-- 3. 新增设备 + 属性发生变化的设备新开链
SELECT
    d.eqp_id,
    d.bay_name,
    d.status,
    '2026-12-02' AS start_date,
    '9999-12-31' AS end_date
FROM ods_eqp_delta d
LEFT JOIN active_zip z ON d.eqp_id = z.eqp_id
WHERE z.eqp_id IS NULL
   OR z.bay_name IS NOT d.bay_name
   OR z.status IS NOT d.status
ORDER BY eqp_id ASC, start_date ASC;
```

```json
[
  ["EQP01", "BAY1", "RUN", "2026-11-01", "2026-11-30"],
  ["EQP01", "BAY1", "PM", "2026-12-01", "2026-12-01"],
  ["EQP01", "BAY1", "RUN", "2026-12-02", "9999-12-31"],
  ["EQP02", "BAY2", "RUN", "2026-11-15", "9999-12-31"],
  ["EQP03", "BAY3", "IDLE", "2026-12-02", "9999-12-31"]
]
```

#### 手写题11：WAT 电性参数 Cpk 计算（`STDDEV_SAMP` 样本标准差）

- **业务场景**：WAT（晶圆允收测试）用于评估前道工艺制程能力，核心指标为 $C_{pk} = \min\left(\frac{USL - \mu}{3\sigma}, \frac{\mu - LSL}{3\sigma}\right)$，其中 $\mu$ 为均值，$\sigma$ 为样本标准差 `STDDEV_SAMP(val)`。按 `(product_id, param_name)` 输出 `mean_val`、`std_val` 与 `cpk`（保留 4 位小数），按 `product_id ASC, param_name ASC` 排序。
- **思路与易错点**：
  1. **样本标准差 vs 总体标准差**：半导体 SPC/WAT 行业标准均使用**样本标准差 `STDDEV_SAMP`（分母 $n-1$）**，而非 `STDDEV_POP`（分母 $n$）。
  2. **退化保护**：当样本数 $n \le 1$ 或所有采样值完全相同时，$\sigma = 0$ 或 `NULL`，必须用 `NULLIF(std_val, 0)` 防除零；标量取小值在 SQLite 用 `MIN(a, b)`，在 StarRocks/Spark 用 `LEAST(a, b)`。
- **StarRocks / Spark 语法差异**：`STDDEV_SAMP` 在 StarRocks 与 Spark SQL 中均为内置聚合函数；取两列较小值时 StarRocks 与 Spark SQL 使用 `LEAST(cpu, cpl)`（SQLite 使用双参数 `MIN(cpu, cpl)`）。

```sql
CREATE TABLE dwd_wat_param (
    product_id TEXT,
    param_name TEXT,
    val REAL,
    lsl REAL,
    usl REAL
);
INSERT INTO dwd_wat_param VALUES
('DDR5', 'VTH', 0.48, 0.40, 0.60),
('DDR5', 'VTH', 0.50, 0.40, 0.60),
('DDR5', 'VTH', 0.52, 0.40, 0.60),
('DDR5', 'VTH', 0.50, 0.40, 0.60),
('DDR5', 'IDS', 100.0, 90.0, 120.0),
('DDR5', 'IDS', 102.0, 90.0, 120.0),
('DDR5', 'IDS', 104.0, 90.0, 120.0),
('DDR5', 'IDS', 106.0, 90.0, 120.0);
```

```sql
WITH stats AS (
    SELECT
        product_id,
        param_name,
        AVG(val) AS mean_val,
        STDDEV_SAMP(val) AS std_val,
        MAX(lsl) AS lsl,
        MAX(usl) AS usl
    FROM dwd_wat_param
    GROUP BY product_id, param_name
)
SELECT
    product_id,
    param_name,
    ROUND(mean_val, 4) AS mean_val,
    ROUND(std_val, 4) AS std_val,
    ROUND(
        MIN(
            (usl - mean_val) / (3.0 * NULLIF(std_val, 0)),
            (mean_val - lsl) / (3.0 * NULLIF(std_val, 0))
        ),
        4
    ) AS cpk
FROM stats
ORDER BY product_id ASC, param_name ASC;
```

```json
[
  ["DDR5", "IDS", 103.0, 2.582, 1.6783],
  ["DDR5", "VTH", 0.5, 0.0163, 2.0412]
]
```

---

## 11. 知识脉络与技术图谱关联

- **OLAP 引擎底座与迁移对照**：结合 [Doris 面试六问：看板选型、事务与慢查询](../08-interview-questions/03-doris.md) 与 [Apache Doris 实时 OLAP](../01-bigdata/08-doris-lakehouse/01-doris-realtime-olap.md)，将 Doris 生产调优经验平滑映射到 StarRocks 3.x。
- **SQL 与数仓建模基础**：与 [SQL 与建模面试题库](../08-interview-questions/10-sql-modeling.md) 联动练习窗口函数、拉链表与指标口径推导。
- **个人履历事实边界**：面试中引用过往调优与架构治理案例前，务必核对 [PROFILE_FACTS.md](../PROFILE_FACTS.md)，严守已确认事实与教学推演的边界。

---

## 12. 权威参考与官方进阶资料

1. **StarRocks 官方文档（3.3 / 3.5）**：
   - [Query Profile 分析指南](https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_overview/)
   - [CBO 统计信息与查询计划调优](https://docs.starrocks.io/docs/using_starrocks/Cost_based_optimizer/)
   - [Resource Group 资源隔离](https://docs.starrocks.io/docs/administration/management/resource_management/resource_group/)
   - [异步物化视图与透明改写](https://docs.starrocks.io/docs/using_starrocks/async_mv/Materialized_view/)
2. **Apache Doris 官方文档**：
   - [Query Profile 与慢查询排查](https://doris.apache.org/docs/4.x/query-acceleration/query-profile/)
   - [Workload Group 资源隔离](https://doris.apache.org/docs/4.x/key-features/workload-group/)
3. **Apache Spark 3.5 官方文档**：
   - [Spark SQL Performance Tuning (AQE & DPP)](https://spark.apache.org/docs/3.5.0/sql-performance-tuning.html)
4. **阿里云 MaxCompute 官方文档**：
   - [MaxCompute SQL 优化与 SkewJoin / MapJoin 实践](https://help.aliyun.com/zh/maxcompute/user-guide/sql-optimization)
