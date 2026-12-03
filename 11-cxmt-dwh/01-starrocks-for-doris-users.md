---
id: "cxmt-starrocks-for-doris-users"
title: "StarRocks 速成：从 Doris 迁移视角吃透架构、建表与性能治理"
module: "11-cxmt-dwh"
category: "StarRocks与OLAP治理"
version_target: "StarRocks 3.3+ / 3.5（对照 Apache Doris 2.1 / 3.x）"
doc_status: "已完成"
learning_status: "未学习"
importance: "P0"
last_reviewed: "2026-12-03"
tags: ["StarRocks", "Apache Doris", "OLAP", "Colocate Table", "物化视图", "性能治理", "长鑫存储"]
---

# StarRocks 速成：从 Doris 迁移视角吃透架构、建表与性能治理

> **学习目标定位**：面向**熟悉 Apache Doris、但尚未在生产环境使用过 StarRocks** 的资深数仓工程师/数据平台负责人，在 1~2 周内完成从 Doris 到 StarRocks 的认知对齐与深度补齐。本篇避免重复 Doris 基础概念（基础原理可参阅 [Apache Doris 实时 OLAP 架构](../01-bigdata/08-doris-lakehouse/01-doris-realtime-olap.md) 与 [Doris 面试六问](../08-interview-questions/03-doris.md)），聚焦**两者分化后的核心差异、StarRocks 特有能力（Primary Key、Shared-Data、异步物化视图、Colocate Table、资源组与治理）**，并结合 DRAM 半导体制造数仓场景落地。

> [!NOTE] 案例性质说明：文中所涉半导体制造（DRAM 前道/CP/WAT/WIP/良率分析）建表与调优示例均属于**教学推演案例**，用于建立场景化架构直觉；个人履历事实边界严格以 [PROFILE_FACTS.md](../PROFILE_FACTS.md) 为准，面试中绝不将未经历过的 StarRocks 生产经验或半导体项目包装为亲身经历。

---

## 1. 知识概述与业务价值

### 1.1 同源与分化：为什么 Doris 老手能在一两周内吃透 StarRocks
- **历史同源**：两者均起源于百度内部 MPP 分析引擎 **Palo**。2017 年百度将 Palo 开源并捐赠给 Apache 成为 **Apache Doris**；2020 年原核心团队成员成立商业公司推出 **DorisDB**，2021 年更名为 **StarRocks** 并独立演进（现已捐赠至 Linux Foundation）。
- **80% 共通的底层直觉**：你在 Doris 上积累的 FE/BE 分离、MySQL 协议兼容、BDB JE 元数据同步、Partition/Bucket/Tablet 二级分片、Stream Load / Routine Load 导入、Compaction 合并治理、Query Profile 慢查询分析等核心心智模型，在 StarRocks 中高度复用。
- **20% 决定面试深度的分化点**：2021 年后两者走向了不同架构演进路径——StarRocks 率先重写了全面向量化执行引擎、自研 CBO 优化器、Pipeline 调度、Delete+Insert 主键模型（Primary Key）、Shared-Data（存算分离 + CN 节点）以及支持多表透明改写的异步物化视图；而 Doris 2.x/3.x 则在 Nereids 优化器、Unique Merge-on-Write、倒排索引（CLucene 日志检索）与 3.0 存算分离（Meta Service + Compute Group）方向快速追平并形成各自特色。面试官考察 StarRocks 时，最看重你是否能讲清这些**分化特性与生产治理细节**。

### 1.2 Doris → StarRocks 核心差异速查表

| 对比维度 | Apache Doris（2.1 / 3.x） | StarRocks（3.3+ / 3.5） | 迁移/面试必记行为差异 |
| :--- | :--- | :--- | :--- |
| **节点角色** | 经典：`FE + BE`；3.0 存算分离：`FE + BE（无状态计算+缓存）+ Meta Service（FoundationDB）` | 存算一体：`FE + BE`；存算分离（Shared-Data）：`FE（内置 StarMgr）+ CN（Compute Node）` | StarRocks 存算分离无需额外部署 FoundationDB，由 FE 内置 StarMgr 管理分片与对象存储映射，计算节点叫 **CN** |
| **元数据与共识** | FE 使用 BDB JE（Leader/Follower/Observer） | FE 使用 BDB JE（Leader/Follower/Observer） | 机制基本一致；StarRocks 写元数据只走 Leader，高并发查询靠扩容 Observer |
| **表模型（更新类）** | Unique Key（MoR 旧版 / **MoW 写时合并**，用 Delete Bitmap） | 保留旧 Unique Key（MoR），但**主推 Primary Key 模型（Delete+Insert）** | 面试答 StarRocks 实时更新场景，**必须说 Primary Key 模型**，不要只说 Unique；支持持久化主键索引（Persistent Index）与列/行模式部分更新 |
| **查询优化器（CBO）** | 2.1+ 默认切换为 **Nereids** 新优化器 | 较早自研完整 **CBO**（支持多表 Join Reorder、相关子查询改写、MV 改写） | StarRocks CBO 强依赖统计信息（`ANALYZE TABLE` / 自动收集），缺失统计信息极易选错 Broadcast/Shuffle |
| **执行引擎** | 向量化 + Pipeline / PipelineX | 全向量化 + Pipeline 执行引擎（较早全链路落地） | 均采用 Morsel-driven 并行调度，避免阻塞式线程爆炸；StarRocks 用 `pipeline_dop` 控制单机并行度 |
| **物化视图（MV）** | 同步 MV（Rollup）+ 2.1+ 异步多表 MV（MTMV） | 同步 MV + **异步多表物化视图（核心强项）** | StarRocks 异步 MV 在多表 Join 透明改写、分区级增量刷新、**直接加速 Hive/Iceberg/Paimon 外表**上非常成熟 |
| **数据湖外表** | Multi-Catalog（Hive/Iceberg/Paimon/Hudi） | External Catalog（Hive/Iceberg/Paimon/Hudi/Delta） | StarRocks 结合 **Data Cache + 异步 MV + 元数据缓存** 做湖仓查询加速，可直接替代部分 Trino/Presto 场景 |
| **索引体系** | 前缀索引、ZoneMap、Bitmap、Bloom Filter、**倒排索引（CLucene，日志检索极强）** | 前缀索引、ZoneMap、Bitmap、Bloom Filter、Ngram Bloom Filter、**GIN 倒排索引** | Doris 倒排索引在全文/日志检索生态上更成熟；StarRocks 强项在结构化多表 Join、分析聚合与湖仓加速 |
| **数据导入** | Stream Load / Routine Load / Broker Load / S3 Load / Group Commit | Stream Load / Routine Load / Broker Load / **Pipe（文件流持续导入）** / `FILES()` | 两者 Flink/Spark Connector 底层均封装 Stream Load；StarRocks 3.x 的 **Pipe** 适合对象存储海量文件持续断点续传导入 |
| **资源隔离** | **Workload Group**（软/硬隔离）+ 3.0 Compute Group | **Resource Group**（CPU/内存/并发隔离）+ 存算分离 **Warehouse（计算组）** | 概念一一对应：Doris 的 Workload Group ≈ StarRocks 的 Resource Group；Doris Compute Group ≈ StarRocks Warehouse |
| **生态定位** | Apache 顶级项目，日志检索 + 实时分析 + 湖仓一体 | Linux Foundation 项目，极速多表 Join + 异步 MV + 存算分离湖仓一体 | 两者能力高度重叠，选型往往取决于现有团队栈、湖仓加速需求与存算分离成熟度 |

> [!WARNING] 待核实：StarRocks 3.5 / 4.x 与 Doris 3.x 在存算分离、Warehouse 商业/开源边界（如开源版单 Warehouse vs 多 Warehouse 支持范围）以及最新 GIN 倒排索引能力仍在快速迭代，面试中若被问及具体版本号特性，应以“以实际部署版本的官方 Release Notes 与压测为准”作答，避免把开源版与商业版（CelerData）特性混淆。

### 1.3 半导体制造（DRAM）数仓中的定位与边界
- **最佳定位**：在 DRAM 制造数仓（如长鑫存储场景）中，StarRocks 极适合承接 **DWD 热明细层查询、DWS 良率/产能轻度汇总、ADS 高并发 BI 看板与即席多维分析（如工程师按 Lot / Wafer / Die / 机台 / Recipe 多维下钻定位低良率根因）**，同时可通过 External Catalog 直接联邦查询数据湖（Hive/Iceberg/Paimon）中的海量历史冷明细。
- **明确边界（反模式）**：
  - ❌ 不适合替代 Spark/Hive/MaxCompute 跑长达数小时、数十 TB 级全量历史重算与复杂非结构化 ETL（容易打爆内存或挤占在线 BI 资源）；
  - ❌ 不适合承担 MES/EAP 这种高频单行事务（OLTP）写入与行锁并发更新；
  - ❌ 不适合将每秒数千次零散单条 `INSERT` 直接打进集群（会瞬间触发版本爆炸 `too many versions`）。

---

## 2. 核心概念与关系

### 2.1 架构组件全景表

| 核心组件 | 英文全称 | 所属模式 | 核心职责 | 与 Doris 的对应关系 |
| :--- | :--- | :--- | :--- | :--- |
| **前端节点** | FE (Frontend) | 通用 | MySQL 协议接入、SQL 解析、CBO 优化器生成执行计划、元数据管理（BDB JE 强一致共识）、集群调度与导入协调。分为 **Leader / Follower / Observer** | 与 Doris FE 高度一致 |
| **后端节点** | BE (Backend) | Shared-Nothing | 存算一体节点（C++）：本地磁盘存储 Tablet 多副本数据 + 向量化 Pipeline 计算 + 后台 Compaction | 与 Doris 经典 BE 一致 |
| **计算节点** | CN (Compute Node) | Shared-Data | **无状态纯计算节点**（C++）：不持久化主数据，只负责查询计算、导入写入对象存储，并利用本地 NVMe SSD 维护 **Data Cache** | 对应 Doris 3.0 存算分离模式下的无状态 BE |
| **分片与存储管理** | StarMgr | Shared-Data | 内嵌在 FE 中的微服务模块，负责管理 Shared-Data 模式下的 Tablet 元数据、Worker 节点映射与对象存储路径 | 对应 Doris 3.0 独立部署的 Meta Service（FDB） |
| **本地数据缓存** | Data Cache | Shared-Data / 外表 | 利用 CN 本地高速盘（NVMe SSD）+ 内存缓存远端对象存储（S3/OSS/HDFS）的热数据块，降低远端 IO 延迟 | 对应 Doris File Cache |
| **计算组** | Warehouse | Shared-Data | 将一组 CN 节点逻辑划分为独立计算池（如 BI 看板组、ETL 导入组、即席分析组），实现物理级算力隔离 | 对应 Doris 3.0 Compute Group |

### 2.2 Shared-Nothing vs Shared-Data 系统拓扑与权衡

```mermaid
graph TD
    subgraph ClientLayer["业务接入层 (MySQL 协议 / HTTP Stream Load)"]
        BI["BI 良率看板 / 工程师即席分析"]
        Ingest["Flink / Kafka / Spark 导入管道"]
    end

    subgraph FECluster["FE 控制面 (BDB JE 共识)"]
        FEL["FE Leader<br/>(元数据写 / StarMgr 调度)"]
        FEF["FE Follower<br/>(选主投票 / 读负载)"]
        FEO["FE Observer<br/>(水平扩展高并发查询)"]
        FEL <-->|BDB JE 日志复制| FEF
        FEL -.->|异步元数据同步| FEO
    end

    subgraph SharedNothing["模式 A: Shared-Nothing (存算一体)"]
        BE1["BE 1<br/>(计算 + 本地盘多副本)"]
        BE2["BE 2<br/>(计算 + 本地盘多副本)"]
        BE1 <-->|副本同步 / Shuffle| BE2
    end

    subgraph SharedData["模式 B: Shared-Data (存算分离)"]
        CN1["CN 组 1 (BI 专用)<br/>(无状态计算 + NVMe Data Cache)"]
        CN2["CN 组 2 (ETL/导入专用)<br/>(无状态计算 + NVMe Data Cache)"]
        OBJ["共享对象存储<br/>(S3 / OSS / MinIO / HDFS)"]
        CN1 <-->|读写 + 缓存回填| OBJ
        CN2 <-->|读写 + 缓存回填| OBJ
    end

    BI --> FEO
    Ingest --> FEL
    FEL -.->|分发执行计划| BE1
    FEL -.->|分发执行计划| CN1
    FEL -.->|分发执行计划| CN2
```

#### Shared-Nothing 与 Shared-Data 的架构取舍

| 评估维度 | Shared-Nothing（存算一体：FE + BE） | Shared-Data（存算分离：FE + CN + 对象存储） |
| :--- | :--- | :--- |
| **存储成本** | 需 3 副本本地 SSD/HDD，扩容计算必须同步扩存储，资源易错配 | 对象存储单份（底层 EC 纠删码容灾），冷数据无需昂贵本地盘，综合存储成本可显著下降 |
| **弹性扩缩容速度** | 扩容 BE 需跨节点迁移大量 Tablet 数据，耗时数小时且吃满磁盘/网络 IO | CN 无状态，**秒级/分钟级扩缩容**，无需数据重平衡（只需热身缓存） |
| **查询延迟稳定性** | 极低且稳定（100% 本地盘读） | 热数据命中本地 NVMe Data Cache 时接近存算一体；**冷数据穿透对象存储时尾延迟上升** |
| **多负载物理隔离** | 靠 Resource Group 做进程内软/硬隔离，极端内存抖动仍可能互相影响 | 物理拆分不同 CN 组（如导入与查询彻底分离），隔离性极强 |
| **适用边界** | 中小规模集群、对 P99 延迟极度敏感的纯热数据场景、缺乏高性能对象存储的传统机房 | 大规模（数十 TB~PB 级）冷热分化明显、有波峰波谷弹性需求、云原生或自建对象存储/HDFS 底座 |

---

## 3. 底层工作机制与设计哲学

### 3.1 四种表模型与半导体场景映射

StarRocks 提供四种表模型，从 Doris 迁移时**最核心的认知升级在于 Primary Key（主键模型）**：

| 表模型 | 核心机制 | 更新/去重行为 | 查询性能特征 | 半导体（DRAM）典型映射场景（教学推演） |
| :--- | :--- | :--- | :--- | :--- |
| **明细模型（Duplicate Key）** | 仅按 Sort Key 排序存储，不做去重与聚合 | 只追加（Append-only），完整保留所有原始记录 | 扫描与过滤极快，无合并开销 | **CP / WAT / Inline / Defect / Die 级原始测试明细**、机台 Sensor 时序日志（数据不可变、需保留全部历史轨迹） |
| **聚合模型（Aggregate Key）** | 相同 Key 在写入和 Compaction 时按指定函数（`SUM/MAX/MIN/REPLACE/HLL_UNION/BITMAP_UNION`）预聚合 | 按聚合函数合并，无法回溯单条原始明细 | 固定维度指标查询极快；但需读时归并多版本（除非关闭预聚合限制） | **按机台/班次/产品族预汇总的良率分子分母**（如 `SUM(good_die_cnt)`、`SUM(total_die_cnt)`）、Bitmap 缺陷去重计数 |
| **更新模型（Unique Key）** | 传统 **Merge-on-Read（读时合并）**，底层本质是全列 `REPLACE` 的聚合模型 | 写入快，但**查询时必须在内存做多版本 Sort-Merge 去重** | 存在明显读放大，无法充分利用谓词下推，**官方已不推荐新业务使用** | 仅存量老表兼容；新业务一律改用 Primary Key 模型 |
| **主键模型（Primary Key）** | **Delete+Insert（写时合并）**：导入时通过**主键索引**直接定位旧行物理位置，在 Delete Vector 位图中标记旧行失效，再追加写入新行 | 支持高频实时 Upsert/Delete、**部分列更新（Partial Update）**、**条件更新（Conditional Update）** | **查询零合并开销**，直接按 Delete Vector 过滤失效行，可下推所有谓词与索引，点查与多维分析极快 | **WIP（在制品）当前状态宽表**（Lot 实时流转工序/机台/Hold 状态更新）、设备当前健康状态快照、订单/工单最新态 |

#### Primary Key 模型的三个必考底层细节
1. **主键索引内存压力与持久化索引（Persistent Index）**：
   - Delete+Insert 的代价是**写入时需要查询主键索引（Primary Key Index）**来找到旧行所在 Rowset 与 RowID。早期主键索引常驻 BE 内存，当表达到数十亿行或主键过宽（如长字符串拼接）时，极易把 BE 内存打爆。
   - **生产解法**：开启 **Persistent Index（持久化主键索引）**（StarRocks 3.x 默认/推荐配置），将主键索引落盘到本地 NVMe SSD，内存只留热点缓存；同时尽量用紧凑整型/定长键做主键，并结合分区裁剪（只加载活跃分区索引）。
2. **部分列更新（Partial Update）的两种模式**：
   - **列模式（Column Mode）**：适合**极少数列的大批量更新**（如只更新几十列宽表里的 2 个状态/标签列），直接写独立 Delta 列文件，极大降低写放大；
   - **行模式（Row Mode）**：适合**小批量实时高频多列更新**（如 Flink 流式多流拼宽），读取旧行补齐未提供的列后整行重写。
3. **条件更新（Conditional Update）防乱序**：
   - 在 Kafka/Flink 乱序到达场景下，可指定条件列（如 `event_ts` 或版本号 `ver`），仅当新数据条件列 `>=` 旧数据时才覆盖，避免旧消息倒灌覆盖最新 WIP 状态（类似 Doris Unique MoW 的 Sequence 列机制）。

---

### 3.2 分区与分桶设计机制

#### 1. 分区策略（Partitioning）
- **表达式分区（Expression Partitioning，推荐）**：StarRocks 3.x 主推的自动分区语法，例如 `PARTITION BY date_trunc('day', test_time)` 或直接按列 `PARTITION BY fab_id, date_trunc('day', test_time)`。写入新日期数据时**自动创建分区**，省去繁琐的手动预建分区逻辑（对应 Doris 的 Auto Partition）。
- **动态分区（Dynamic Partition）**：按时间规则后台定时预建未来分区、自动淘汰过期历史分区（如保留 180 天热数据），常与 TTL 生命周期管理配合。
- **List 分区**：适合按离散枚举值划分（如按 `fab_code` 厂区或 `product_family` 产品族），但注意分区总数不宜膨胀过多。

#### 2. 分桶策略（Bucketing）与 Tablet 规划
- **Hash 分桶（`DISTRIBUTED BY HASH(col)`）**：
  - 适用：需要按某高基数列点查（分桶裁剪）、或者需要做 **Bucket Shuffle Join / Colocate Join** 的表。
  - 选键铁律：**高基数 + 分布均匀 + 高频过滤/Join 列**（如半导体中的 `wafer_id` 或 `lot_id`）；严禁选 `status`、`fab_id` 等低基数列或大量 `NULL`/默认值的列，否则必然导致严重写入与计算倾斜。
- **随机分桶（`DISTRIBUTED BY RANDOM`）**：
  - 仅支持**明细模型（Duplicate Key）**。数据随机打散到各 Tablet，彻底避免数据倾斜，且支持不指定 `BUCKETS` 数量由系统自动设置。缺点是无法利用分桶裁剪、Bucket Shuffle Join 和 Colocate Join。
- **Tablet 数量规划经验**：
  - 单 Tablet 原始数据量通常控制在 **1GB ~ 10GB**（压缩后约数百 MB ~ 数 GB）为宜；小维表可设为较小分桶数（如 2~8 个），避免按默认大桶数产生海量空分片。
  - > [!WARNING] 待核实：StarRocks 官方不同版本对单 Tablet 推荐大小区间（如 1~10GB vs 100MB~1GB 压缩后）以及自动分桶（Auto Bucketing）默认算法存在细微差异，生产建表前应结合具体版本文档与集群磁盘/并发做压测校准。
- **Tablet 过多（如单集群几十万~上百万 Tablet）的四大危害**：
  1. **FE 元数据内存暴涨与 Full GC**：每个 Tablet/Replica 在 FE 内存里都是对象，过多会拖慢 FE 启动、Checkpoint 和心跳处理；
  2. **导入写放大与版本碎片**：一次导入若触及上千个 Tablet，每个 Tablet 都会生成微小 Rowset 文件，瞬间拉满 Compaction 队列；
  3. **查询调度开销大**：单次查询扫描几千个空或极小 Tablet，Scan Operator 调度与打开文件句柄（FD）开销远超实际计算；
  4. **副本修复与均衡雪崩**：节点宕机时，FE 调度海量小 Tablet 拷贝会导致元数据锁竞争与网络碎片。

---

### 3.3 Join 策略、Colocate Table 与 Runtime Filter

StarRocks CBO 会根据表大小、数据分布和统计信息，在 5 种分布式 Join 策略间自动权衡：

| Join 策略 | 数据移动方式 | 适用条件与优缺点 |
| :--- | :--- | :--- |
| **Broadcast Join** | 将小表（Build 端）全量广播到右表/大表（Probe 端）所在的所有 BE/CN 节点 | 适合**大表 Join 小维表**（如几百亿行 Die 明细 Join 几万行机台/Recipe 维表）；优点是大表零网络 Shuffle；缺点是小表不能过大，否则广播网络和内存爆炸 |
| **Shuffle Join（Hash Partitioned）** | 两张表都按 Join Key 做 Hash 重分布，相同 Key 发送到同一节点 Join | 适合**两大表 Join 且分桶键不一致**；通用兜底策略，但网络传输开销最大，容易出现长尾节点倾斜 |
| **Bucket Shuffle Join** | 左表不动，仅将右表按左表的 Hash 分桶规则重分布到左表对应节点 | 适合**Join Key 包含左表分桶键**，且左表远大于右表但右表又略大不适合 Broadcast 的场景；减少一半网络传输 |
| **Colocate Join** | **零网络 Shuffle**：两张表本地同节点直接完成 Join | 适合**高频大表 Join 大表**（如 CP 测试表 Join WAT/Inline 表，均按 `wafer_id` 分桶）；性能极致，但有严格建表约束 |
| **Replicated Join** | 类似 Broadcast，但在单机/特定本地副本复制优化下减少跨机数据搬运（部分场景与 Broadcast 协同） | 需结合具体版本与 Shared-Data 模式下的 CBO 成本模型评估，以 `EXPLAIN` 输出为准 |

> [!WARNING] 待核实：StarRocks 中 Replicated Join 在不同版本及 Shared-Data 架构下的具体触发条件与成本模型细节，请以对应版本 CBO 文档和 `EXPLAIN` 输出为准。

#### Colocate Table（JD 重点）深度设计与避坑
- **底层原理**：将多张表加入同一个 `colocate_with = "cg_name"`（Colocate Group）。FE 会强制该 Group 内所有表的相同 Bucket 编号（如 Bucket #0）的副本，严格落在**完全相同的 BE 节点集合**上（Bucket Sequence 强绑定）。查询时直接本地完成 Join，省去数十 GB 的跨节点 Shuffle 网络开销。
- **必须同时满足的 4 项硬性条件**：
  1. 表属性设置相同的 `colocate_with` Group 名称；
  2. **分桶列的数量与数据类型严格一致**（列名可以不同，例如一张叫 `wafer_id` 一张叫 `w_id`，但类型不能一个是 `INT` 一个是 `BIGINT` 或 `VARCHAR(32)` vs `VARCHAR(64)` 导致 Hash 值不一致）；
  3. **分桶数（`BUCKETS`）完全相同**；
  4. **副本数（`replication_num`）完全相同**。
- **生产最大暗坑——静默退化（Degradation）**：
  - 当集群扩容 BE、缩容、某台 BE 宕机或磁盘不均触发后台 Tablet Rebalance 时，FE 会将该 Colocate Group 标记为 **`Unstable`（不稳定）状态**。
  - 在 `Unstable` 期间，为了保证查询不报错，CBO 会**自动将 Colocate Join 静默退化为 Shuffle Join 或 Broadcast Join**！业务侧看到的现象就是“昨天 2 秒出数的良率关联报表，今天突然变成 45 秒甚至 OOM”。
  - **排查命令**：`SHOW PROC '/colocation_group'` 查看 `IsStable` 是否为 `true`；同时用 `EXPLAIN` 确认计划中是否出现 `COLOCATE` 字样。

#### Runtime Filter（动态谓词下推）交互时序
在 Hash Join 执行时，Build 端（通常是小表或过滤后的右表）构建完 Hash Table 后，会顺便生成轻量级过滤器（**IN / MinMax / Bloom Filter / Partition Filter**），动态推送给 Probe 端（大表）的 Scan 算子，在读取底层列存数据阶段就提前剪掉 90%+ 无效行。分为 **Local Runtime Filter**（同节点内直推，零网络开销，Colocate/Broadcast 下极高效）与 **Global Runtime Filter**（跨节点经 Coordinator 合并后再广播给所有 Probe 节点，适用于 Shuffle Join）。

```mermaid
sequenceDiagram
    autonumber
    participant Build as "Build 端 (小表/维表)"
    participant Coord as "FE/Global RF 合并点"
    participant ProbeScan as "Probe 端 Scan (大表列存)"
    participant JoinOp as "Hash Join 算子"

    Build->>Build: "过滤并构建 Hash Table，提取 Key 集合"
    alt "Local RF (Broadcast / Colocate)"
        Build->>ProbeScan: "同进程内存直推 Bloom/MinMax/IN Filter"
    else "Global RF (Shuffle Join)"
        Build->>Coord: "上报各分片局部 Runtime Filter"
        Coord->>Coord: "合并生成全局 Filter"
        Coord->>ProbeScan: "下发全局 Filter 至所有 Probe 扫描节点"
    end
    ProbeScan->>ProbeScan: "结合 ZoneMap/索引提前裁剪无效行"
    ProbeScan->>JoinOp: "仅发送命中 Filter 的少量候选行"
    JoinOp-->>JoinOp: "低内存完成最终精确 Hash 探测"
```

---

### 3.4 物化视图：同步 vs 异步与透明改写

StarRocks 的**异步物化视图（Asynchronous Materialized View）**是其相比传统 OLAP 引擎最具辨识度的王牌能力之一：

| 维度 | 同步物化视图（Rollup 类） | 异步物化视图（Async MV，核心推荐） |
| :--- | :--- | :--- |
| **表数量** | 仅支持**单表**（类似 Doris Rollup，改变排序键或单表预聚合） | 支持**多表 Join + 聚合 + 子查询**，且支持**直接建在 Hive/Iceberg/Paimon 数据湖外表上** |
| **一致性** | **强一致**：基表导入时同步更新 MV | **最终一致**：按调度策略异步刷新，允许配置可容忍延迟窗口 |
| **写入影响** | 会直接拉慢基表导入速度、增加导入内存与 Compaction 压力 | **零阻塞基表导入**，将计算开销转移到异步刷新任务 |
| **刷新粒度** | 随基表事务同步生效 | 支持**分区级增量刷新（Partition-based Refresh）**：基表只更新了今天分区，MV 只重算今天分区 |
| **触发策略** | 自动同步 | `ASYNC`（基表变更自动触发）、`ASYNC START(...) EVERY(INTERVAL 10 MINUTE)`（定时）、`MANUAL`（手动/外部 DolphinScheduler 编排） |

#### 透明查询改写（Query Rewrite）与避坑要点
1. **如何工作**：业务 SQL 依然查询原始的 DWD 明细表和多表 Join，StarRocks CBO 在优化阶段会自动识别“某个异步 MV 已经预计算好了所需维度和指标（甚至支持基于细粒度 MV 向上二次聚合 Rollup）”，**自动将查询路由到 MV**，业务代码无需修改。
2. **如何验证是否命中改写**：
   - 执行 `EXPLAIN <SQL>`，观察扫描算子 `OlapScanNode` 后的 `TABLE:` 和 `rollup:` 名称，若出现异步 MV 名称即命中；
   - 若未命中，使用 `TRACE REASON MV <SQL>`（StarRocks 提供的诊断命令）查看 CBO 拒绝改写的精确原因（如聚合函数不兼容、缺少过滤列、分区过期等）。
3. **生产三大坑**：
   - **一致性与新鲜度坑**：若基表刚写入新数据但 MV 尚未刷新完，默认严格模式下 CBO 会拒绝改写该分区（或仅对未更新的旧分区改写、新分区走基表 Union）。可通过 `mv_rewrite_staleness_second`（例如设为 `300` 秒）告诉 CBO“允许 5 分钟以内的轻微延迟以换取极致查询速度”。
   - **刷新开销与雪崩坑**：若把大量高频实时写入的表挂上事件触发（`ASYNC`）的复杂多表 MV，基表每几秒导入一次就会不断触发 MV 刷新，瞬间打满 CPU。**最佳实践**：实时表上的异步 MV 优先用固定间隔定时刷新（如每 5~15 分钟）或交由 DolphinScheduler 按批次触发。
   - **基表 Schema 变更导致 MV 失效**：对基表做破坏性 Schema 变更（如删列/改类型）会导致异步 MV 变为 `Inactive` 状态，需在告警中监控 `information_schema.materialized_views` 的 `IS_ACTIVE` 字段。

---

## 4. 高频复杂业务场景实操与落地

### 4.1 数据导入全链路与 "too many versions" 版本治理

#### 1. 七大导入方式选型矩阵
| 导入方式 | 数据源与协议 | 适用场景 | 关键工程注意点 |
| :--- | :--- | :--- | :--- |
| **Stream Load** | HTTP PUT（本地文件/内存流） | 微批导入（秒级~分钟级，单批几十 MB~数 GB）；Flink/Spark Connector 底层核心通道 | 同步返回结果；高并发小批次直接打入极易引发版本过多，**必须做攒批** |
| **Routine Load** | 直连 Kafka（内部常驻消费线程） | 简单 ETL 清洗后的 Kafka JSON/CSV 实时入湖入仓，无需维护 Flink 作业 | 支持 Exactly-Once（记录 Kafka Offset 到 FE 元数据）；注意调整 `desired_concurrent_number` 与 `max_batch_interval`（建议 10~30s 攒批） |
| **Broker Load** | HDFS / S3 / OSS（异步拉取） | 离线大批量历史文件导入（GB~TB 级 Parquet/ORC/CSV） | 异步任务，通过 `SHOW LOAD` 监控进度 |
| **`INSERT INTO SELECT` / `FILES()`** | 内表/外表 Catalog/对象存储文件 | 湖仓联动加工（从 Hive/Iceberg/Paimon 拉取至 StarRocks）、临时一次性文件探查 | 大数据量 `INSERT` 易占用大量 BE 查询内存，需配置合理超时与内存限制 |
| **Flink Connector** | `flink-connector-starrocks` | 复杂流式加工（双流 Join、窗口聚合、CDC 变更流）后实时写入 StarRocks | 见下方专项说明 |
| **Spark Connector** | `spark-connector-starrocks` | Spark 离线数仓（ODS→DWD→DWS）加工完后批量推送 ADS/StarRocks 服务层 | 底层同样走 Stream Load，需控制 Spark Task 并发度（`coalesce/repartition`）避免瞬时并发写入打爆 BE |
| **Pipe（3.x 特色）** | 对象存储（S3/OSS/HDFS）持续新增文件 | 半导体机台/测试仪持续往对象存储吐海量小文件的**自动断点续传持续导入** | 内部按文件粒度记录加载状态并自动微批合并，比自写调度脚本稳健得多 |

#### 2. Flink Connector（StarRocks Sink）语义与核心攒批参数
- **At-Least-Once vs Exactly-Once**：
  - **At-Least-Once**（默认）：Flink 算子攒够批次就发 Stream Load，重启时可能重放最近一段数据；如果目标表是 **Primary Key 表**，天然幂等去重，生产中大量实时流直接用 At-Least-Once + 主键表即可兼顾吞吐与准确性；
  - **Exactly-Once**：利用 StarRocks **Stream Load 2PC（两阶段提交）**与 Flink Checkpoint 对齐——数据先 `PREPARE` 写入预提交状态，待 Flink Checkpoint 全部完成后在 `notifyCheckpointComplete` 阶段发 `COMMIT` 使数据可见。**代价**：数据可见延迟等于 Flink Checkpoint 周期，且若任务异常重启前未清理挂起的预提交事务，可能占用超时窗口。
- **核心攒批参数基线**：
```properties
# Flink StarRocks Sink 关键攒批与稳定参数（示例）
sink.semantic = at-least-once                 # 主键表推荐 at-least-once；明细表严格防重用 exactly-once
sink.buffer-flush.max-bytes = 94371840        # 单批上限约 90MB（建议 64MB~128MB）
sink.buffer-flush.max-rows = 500000           # 单批行数上限（与 max-bytes 谁先到触发谁）
sink.buffer-flush.interval-ms = 10000         # 攒批时间窗口 10 秒（切忌设为 1000ms 以下！）
sink.max-retries = 3
sink.properties.format = json
sink.properties.strip_outer_array = true
```

#### 3. 生产头号写入事故：`too many versions`（版本过多）的成因与治理
- **成因机制**：StarRocks 与 Doris 类似，底层采用类 LSM-Tree 的多版本列存（Rowset）。每次成功导入都会在涉及的每个 Tablet 上生成一个新的 **Version（Rowset 文件）**。后台由 **Base Compaction** 和 **Cumulative Compaction** 线程异步将大量小版本合并为大版本。当上游高频小批量导入（例如每秒一次 Stream Load，或 Spark 500 个 Task 无节制并发写）的**版本生成速率 > 后台 Compaction 合并速率**，单 Tablet 累计版本数达到上限（默认约 1000 左右）时，BE 为防止读放大雪崩会直接拒绝写入，抛出 `too many tablet versions`（类似 Doris `-235` 错误）。
- **根治四板斧**：
  1. **源头强攒批（最有效）**：Flink Sink 调大 `interval-ms` 至 10~30s、`max-bytes` 至 64~128MB；Routine Load 调大 `max_batch_interval`；Spark 写入前先 `repartition` 控制并行写入度；严禁业务系统直接循环单条 `INSERT`。
  2. **缩小单次导入波及的 Tablet 面**：按时间分区，避免一次导入同时跨几十个历史分区（历史分区也会跟着产生小版本）。
  3. **加速后台 Compaction**：在 BE 配置中合理调大 `compact_threads`（依据 CPU 核数与 NVMe IO 余量），并确认开启 **Vertical Compaction**（按列组垂直合并，大幅降低合并时的内存峰值）。
  4. **监控先行**：在 Prometheus 紧盯 `starrocks_be_max_tablet_compaction_score`（反映单 Tablet 堆积的未合并版本压力），超过 100 提前预警，绝不等到 1000 报错停写。

---

### 4.2 查询调优实战闭环

#### 1. `EXPLAIN` / `EXPLAIN COSTS` / Query Profile 解读方法论
- **`EXPLAIN <SQL>`**：看逻辑与物理分布计划——重点核查 4 件事：**分区/分桶裁剪是否生效**（`partitions=1/180`）、**Join 方式是否合理**（是否出现预期外的 Broadcast 大表或 Colocate 退化为 Shuffle）、**是否命中异步物化视图**、**Runtime Filter 是否下推到 Scan 节点**。
- **`EXPLAIN COSTS <SQL>`**：查看 CBO 估算的各算子行数（`cardinality`）与数据字节。如果估算行数与实际严重不符（例如实际 1 亿行，CBO 估成 1000 行导致选错 Broadcast），90% 是**统计信息缺失或过期**。
- **`EXPLAIN ANALYZE <SQL>` / FE Web UI Query Profile**：查看真实执行的 Pipeline 耗时分布。排查黄金法则——**顺着耗时最长的 Pipeline Operator 找瓶颈**：
  - `OLAP_SCAN` 慢：看 `RawRowsRead` vs `RowsReturned`（过滤比）、`IOTime`（磁盘或 S3 延迟）、`ShortKeyFilter`（前缀索引是否命中）、`BitmapIndexFilter`、`PushdownPredicates`；
  - `HASH_JOIN` 慢：看 Build 端耗时与内存（是否 Build 端太大）、各并发实例（Driver）的 `ProbeRows` 是否严重不均（**数据倾斜**）；
  - `EXCHANGE` 慢：看 `BytesReceived` 和 `NetworkTime`，判断是不是大表发生了不必要的 Shuffle；
  - `AGGREGATION` 慢：看高基数 `GROUP BY` 是否触发了内存极限或溢盘（Spill）。

#### 2. CBO 统计信息收集
- StarRocks 3.x 默认开启后台自动统计信息收集（`enable_statistic_collect = true`），但在大批量刚导入新表、或做完大规模数据清洗后，可能尚未触发自动采集。
- **手动触发**：`ANALYZE TABLE db.tbl`（全量精确统计）或 `ANALYZE SAMPLE TABLE db.tbl`（大表采样统计，开销低），并用 `SHOW STATS META` 确认最近更新时间。

#### 3. 索引体系与 Doris 对比
| 索引类型 | 底层原理与适用场景 | StarRocks vs Doris 差异 |
| :--- | :--- | :--- |
| **前缀索引（Prefix Index）** | 自动取 `ORDER BY / DUPLICATE KEY` 前 **36 字节**（遇到 VARCHAR 截断）生成稀疏索引，每 1024 行一个索引项 | 两者一致；**高频等值/范围过滤列（如 `fab_id`, `product_id`, `test_time`）务必放排序键最前** |
| **ZoneMap 索引** | 自动记录每个 Page/Segment 的 Min/Max/HasNull，加速范围查询与 Runtime Filter 裁剪 | 两者一致，零维护成本 |
| **Bitmap 索引** | 适合**中低基数列**（基数几十到几万，如机台类型、测试站别、Bin Code）的高频等值/IN/多条件交并查询 | 两者均支持 |
| **Bloom Filter 索引** | 适合**高基数列**（如 `wafer_id`, `die_id`）的等值 `=` / `IN` 过滤，快速跳过不包含目标值的 Data Block | 两者均支持；注意对范围查询 `>` / `<` 无效 |
| **Ngram Bloom Filter** | 对字符串按 N-gram 切分建 Bloom Filter，加速 `%keyword%` 模糊匹配 | 两者均支持 |
| **倒排索引（Inverted Index）** | StarRocks 3.3+ 提供 **GIN（Generalized Inverted Index）** 加速全文/分词检索 | **Doris 2.x/3.x 基于 CLucene 的倒排索引生态与分词能力更成熟**；StarRocks 强项仍在结构化分析与 Join |

#### 4. Query Cache 与 Data Cache
- **Query Cache**（需按需开启 `enable_query_cache = true`）：在 BE/CN 节点级缓存**单表或多表聚合算子（Aggregation）的中间结果**。当高并发 BI 看板反复刷新同一段历史时间窗口的良率汇总时，可直接命中内存级聚合结果，亚毫秒级返回；且支持**按 Tablet 版本自动失效**（只重算有新数据写入的今天分区，历史分区直接复用缓存）。
- **Data Cache**：在 Shared-Data 存算分离或查询 Hive/Iceberg/Paimon 外部数据湖时，将远端对象存储的热数据页缓存到本地 NVMe SSD 和内存中，是湖仓查询性能的命脉。

#### 5. 慢查询 6 步标准化定位清单
1. **分清排队还是执行**：查 `fe.audit.log` 看 `PendingTimeMs`（排队久→查 Resource Group/Query Queue 与大查询阻塞）；
2. **看 `EXPLAIN` 计划**：确认分区裁剪、分桶裁剪、MV 改写、Colocate 是否生效；
3. **核对统计信息**：用 `EXPLAIN COSTS` 检查估算行数是否失真，必要时补跑 `ANALYZE TABLE`；
4. **钻取 Query Profile**：定位最长 Pipeline 算子（Scan / Join / Agg / Exchange）以及是否存在单节点长尾倾斜；
5. **查系统底层资源**：对照 Grafana 看对应时间点 BE/CN 的 CPU、磁盘 IO、Compaction 压力、网络带宽与内存水位；
6. **对症改造**：加排序键/索引 → 建异步物化视图 → 调优 Join 顺序/建 Colocate Group → 改写 SQL 消除分区列函数与隐式类型转换。

---

### 4.3 半导体 DRAM 数仓建表与异步 MV 落地推演

> [!NOTE] 案例性质说明：以下 SQL 建表与异步物化视图代码属于**半导体制造（DRAM）数仓教学推演示例**，用于展示 StarRocks 表达式分区、Colocate Group、Primary Key 条件更新与异步 MV 的标准写法，非候选人过往真实生产代码。

```sql
-- 1. DWD 明细表：CP（晶圆中测）Die 级测试明细，采用明细模型 + 表达式自动分区 + Colocate Group
CREATE TABLE dwd_cp_die_test_detail (
    test_time       DATETIME        NOT NULL COMMENT '测试时间',
    fab_id          VARCHAR(16)     NOT NULL COMMENT '厂区编号',
    product_id      VARCHAR(32)     NOT NULL COMMENT 'DRAM 产品型号',
    lot_id          VARCHAR(32)     NOT NULL COMMENT '批次号',
    wafer_id        VARCHAR(32)     NOT NULL COMMENT '晶圆号',
    die_x           SMALLINT        NOT NULL COMMENT 'Die X 坐标',
    die_y           SMALLINT        NOT NULL COMMENT 'Die Y 坐标',
    tester_id       VARCHAR(32)     COMMENT '测试机台号',
    hard_bin        SMALLINT        COMMENT 'Hard Bin 分类 (1=Pass)',
    soft_bin        SMALLINT        COMMENT 'Soft Bin 细类',
    is_pass         TINYINT         COMMENT '是否良品 (1/0)'
)
DUPLICATE KEY(fab_id, product_id, test_time, wafer_id)
PARTITION BY date_trunc('day', test_time)
DISTRIBUTED BY HASH(wafer_id) BUCKETS 32
PROPERTIES (
    "colocate_with" = "cg_dram_wafer",         -- 与 WAT/Inline 表同 Group，消除大表 Join Shuffle
    "replication_num" = "3",
    "bloom_filter_columns" = "lot_id, wafer_id" -- 加速工程师按 Lot/Wafer 点查下钻
);

-- 2. DWD 实时状态表：WIP（在制品）当前状态宽表，采用 Primary Key + 持久化索引 + 条件更新
CREATE TABLE dwd_wip_lot_current (
    lot_id          VARCHAR(32)     NOT NULL COMMENT '批次号（主键）',
    fab_id          VARCHAR(16)     NOT NULL,
    product_id      VARCHAR(32)     NOT NULL,
    current_step    VARCHAR(64)     COMMENT '当前工序 Step',
    eqp_id          VARCHAR(32)     COMMENT '当前所在机台',
    lot_status      VARCHAR(16)     COMMENT 'RUN / WAIT / HOLD',
    wafer_cnt       INT             COMMENT '批次晶圆片数',
    event_ts        BIGINT          NOT NULL COMMENT 'MES 事件毫秒时间戳（防乱序条件列）'
)
PRIMARY KEY(lot_id)
DISTRIBUTED BY HASH(lot_id) BUCKETS 16
PROPERTIES (
    "enable_persistent_index" = "true",        -- 主键索引落本地 SSD，防止大表打爆 BE 内存
    "replication_num" = "3"
);
-- 写入时通过 Stream Load Header 指定 merge_condition = event_ts，实现乱序保护的条件更新

-- 3. 异步物化视图：按天/厂区/产品/机台预计算 CP 良率分子分母，支持分区刷新与透明查询改写
CREATE MATERIALIZED VIEW mv_dws_cp_yield_daily
PARTITION BY date_trunc('day', test_time)
DISTRIBUTED BY HASH(product_id) BUCKETS 16
REFRESH ASYNC START('2026-12-03 00:05:00') EVERY(INTERVAL 10 MINUTE)
PROPERTIES (
    "partition_refresh_number" = "1",          -- 每次最多刷新 1 个变更分区，防一次性打满 CPU
    "mv_rewrite_staleness_second" = "600"      -- 允许 10 分钟内延迟仍命中透明改写
)
AS
SELECT
    date_trunc('day', test_time) AS test_day,
    fab_id,
    product_id,
    tester_id,
    COUNT(*)                     AS total_die_cnt,
    SUM(is_pass)                 AS good_die_cnt
FROM dwd_cp_die_test_detail
GROUP BY 1, 2, 3, 4;
```

---

## 5. 生产异常故障深度排查与根因分析

### 5.1 慢查询与集群高并发异常排查决策树

```mermaid
flowchart TD
    Alert["线上告警: BI 看板超时 / 查询报错 / BE 重启"] --> Step1{"第1步: 检查 FE 连接与排队时间"}
    Step1 -->|"连接拒绝 / PendingTimeMs 高"| FEPath["检查 FE 连接数、Query Queue、FE GC 日志"]
    Step1 -->|"进入 BE 执行但报错/极慢"| BEPath{"第2步: 检查报错类型与 BE 存活"}

    FEPath --> FE_Fix["扩容 FE Observer / 开启查询队列 / 调优 Resource Group"]
    BEPath -->|"Memory limit exceeded / BE 进程消失 (OOM Killer)"| OOMPath["查 mem_tracker 与 dmesg:<br/>定位是 Query 聚合、PK 索引还是 MemTable 打爆"]
    BEPath -->|"too many tablet versions"| VerPath["查 compaction_score:<br/>上游流批强攒批 + 调大 Compaction 并发"]
    BEPath -->|"执行慢无报错"| SlowPath{"第3步: 看 EXPLAIN 与 Query Profile"}

    SlowPath -->|"Colocate 消失 / 出现大表 Shuffle"| ColoFix["查 SHOW PROC '/colocation_group'<br/>与统计信息 ANALYZE TABLE"]
    SlowPath -->|"Scan 行数暴涨 / 分区未裁剪"| ScanFix["修正分区列函数 / 补前缀索引或异步 MV"]
    SlowPath -->|"个别 Driver 耗时极长"| SkewFix["定位数据倾斜 Key / 调整分桶或 SQL 两阶段聚合"]
```

### 5.2 高并发稳定性与 OOM / FE 瓶颈治理

1. **资源组（Resource Group）隔离（对应 Doris Workload Group）**：
   - 将混合负载划分为不同资源组，通过**分类器（Classifier）**按用户、角色、DB、查询类型自动路由：
     - `rg_bi_high_concurrency`（高并发良率看板）：高 CPU 权重（`cpu_weight`）或硬隔离核数（`exclusive_cpu_cores`）、低单查询内存上限、保证快速响应；
     - `rg_adhoc_analyst`（工程师即席下钻）：独立配额 + 严格限制 `concurrency_limit` 与 `mem_limit`，防止一条全表扫描把 BI 看板拖垮；
     - `rg_etl_mv_refresh`（离线导入与异步 MV 刷新）：设置 `type = short_query` 之外的普通/后台配额，低峰放开、高峰限流。
2. **大查询熔断（`big_query_*` 限制）**：
   - 在 Resource Group 上配置熔断阈值：`big_query_cpu_second_limit`（CPU 耗时上限）、`big_query_scan_rows_limit`（扫描行数上限，如超过 10 亿行直接 Kill）、`big_query_mem_limit`（单查询内存上限）。触发后自动终止“毒查询”并记录审计日志，避免单条失控 SQL 拖死整节点。
3. **查询队列（Query Queue）**：
   - 当并发查询数或 BE CPU/内存水位超过阈值（如 `query_queue_concurrency_limit`、`query_queue_cpu_used_permille_limit`）时，新查询在 FE 端平滑排队（`query_queue_pending_timeout_second`），而不是一股脑冲进 BE 引发雪崩与 OOM。
4. **BE OOM 深度排查路径**：
   - **区分两种 OOM**：一种是 StarRocks 内部内存管理器拦截报 `Memory limit exceeded`（BE 存活，仅单查询失败）；另一种是操作系统 **Linux OOM Killer（Exit Code 137）**直接杀掉 BE 进程（需查 `/var/log/messages` 或 `dmesg -T | grep -i oom`）。
   - **定位内存大户**：查看 BE Web UI `/mem_tracker` 或 Prometheus 指标，核心盯住 5 块：`query_pool`（大 Join/高基数 Group By，可开启 **Spill to Disk 落盘**兜底）、`load`（导入 MemTable 堆积）、`update/primary_key_index`（主键表未开持久化索引）、`compaction`（大宽表横向合并耗内存）、`storage_page_cache`（页缓存过大挤占查询内存，需合理控制 `mem_limit` 与 `storage_page_cache_limit`）。
5. **FE 元数据膨胀、Full GC 与连接打满**：
   - **FE Full GC / OOM**：常见于 Tablet 数量失控、历史导入/物化视图任务元数据堆积未清理、或单次返回超大结果集经 FE 转发。排查 `fe.gc.log` 与 `jstat`，控制单集群 Tablet 总量、调大 FE JVM 堆（如 16GB~32GB，G1GC），并避免业务直接用 `SELECT *` 拉几百万行导出。
   - **FE 线程/连接打满**：高并发 BI 报表直连 FE Leader 极易耗尽 `qe_max_connection` 或阻塞元数据心跳。**铁律**：前端挂负载均衡（Nginx/HAProxy/VIP），将查询流量路由至多个 **FE Observer** 节点，Leader 专注元数据写与调度，同时应用侧必须配置连接池上限。

### 5.3 StarRocks 生产运维常见坑清单（14 条）

| # | 现象 | 根因 | 处理与预防 |
| :--- | :--- | :--- | :--- |
| 1 | 导入报错 `too many tablet versions` | 高频小批量写入（如秒级 Stream Load）超过 Compaction 合并速度 | 源头强攒批（10~30s / 64~128MB）+ 监控 `max_tablet_compaction_score` + 调优 Compaction 线程 |
| 2 | Colocate 表关联突然从 2s 变 40s | 扩容/宕机触发 Rebalance，Group 变 `Unstable` 静默退化为 Shuffle Join | `SHOW PROC '/colocation_group'` 确认状态；等待均衡完成或排查坏盘/异常副本；建表严控 4 项约束 |
| 3 | 建了异步物化视图但查询不走改写 | 聚合口径/类型微差、分区已过期超 staleness、MV 状态 `Inactive` | 执行 `TRACE REASON MV <SQL>` 精准定位拒绝原因；合理设置 `mv_rewrite_staleness_second` |
| 4 | Primary Key 表上线后 BE 频繁 OOM | 主键索引全常驻内存，且主键字段过宽（长拼接字符串）或未做分区裁剪 | 开启 `enable_persistent_index = true` 落盘 SSD；主键紧凑化；限制历史冷分区加载 |
| 5 | 多表 Join 执行计划离谱，把亿级大表 Broadcast 了 | 统计信息缺失或严重滞后，CBO 将大表误估为几百行 | 开启自动统计收集，大批量导数后手动补跑 `ANALYZE TABLE`；用 `EXPLAIN COSTS` 核验基数 |
| 6 | FE 启动极慢、心跳超时、频繁 Full GC | 过度分区分桶导致集群 Tablet 数量高达数十万~百万级 | 清理空分区/过期分区，小表缩减分桶数，遵循单 Tablet 1~10GB 规划红线 |
| 7 | 一条临时即席大查询把全公司 BI 看板拖死 | 未做负载隔离，大查询吃光全部 CPU 与 Query 内存池 | 强制启用 **Resource Group + 大查询熔断（`big_query_*`）+ Query Queue** |
| 8 | Flink 2PC Exactly-Once 导入卡住或报事务冲突 | Flink 作业异常重启留下未提交/未中止的 Label 事务，阻塞并发窗口 | 配置合理 `stream_load_default_timeout_second` 与唯一 Label 前缀；主键表优先用 At-Least-Once 幂等 |
| 9 | 查近 1 天数据却扫了全表 180 个分区 | SQL 在分区列上套函数（如 `DATE_FORMAT(test_time, '%Y-%m-%d') = '2026-12-03'`）导致分区裁剪失效 | 改写为范围比较 `test_time >= '2026-12-03 00:00:00' AND test_time < '2026-12-04 00:00:00'` |
| 10 | Shared-Data 模式下查询抖动大、S3 带宽打满 | 本地 NVMe Data Cache 容量过小或大范围冷数据扫描冲刷掉热缓存 | 增大 CN 本地 NVMe 缓存盘；将冷数据重查询路由到独立 CN 组；对外表热点聚合建异步 MV |
| 11 | 某台 BE 磁盘写满导致导入失败，其余节点还空一半 | Hash 分桶键选了低基数列或存在大量 `NULL`/空字符串热点值，导致数据严重倾斜 | 换高基数均匀列（如 `wafer_id`）或改随机分桶；清理脏值；开启磁盘均衡调度 |
| 12 | FE Leader 切主失败或重启耗时半小时 | BDB JE 元数据 Journal 日志未正常做 Checkpoint 合并，磁盘积压海量日志 | 排查 `fe.log` 中 Checkpoint 线程是否因内存不足失败；监控 `meta_log_count` 与 FE 内存 |
| 13 | 集群扩容 BE 期间，白天线上 BI 延迟飙升 | Tablet 自动均衡拷贝任务抢占大量磁盘 IO 与网卡带宽 | 业务低峰期扩容，临时调低 `balance_slot_num_per_path` 与 `max_balancing_tablets` 限速 |
| 14 | 异步 MV 设置 `REFRESH ASYNC` 后集群 CPU 居高不下 | 基表是每秒都在写的实时流表，每次导入都触发 MV 重算 | 实时表上的异步 MV **禁用纯事件触发**，改为固定间隔定时刷新（如每 5~15 分钟）并限流刷新分区数 |

---

## 6. 技术选型对比、架构演进与成本 ROI

### 6.1 五大引擎全景选型对比（半导体良率分析 + BI 高并发 + 湖仓场景）

| 评估维度 | StarRocks（3.3+/3.5） | Apache Doris（2.1/3.x） | ClickHouse | Trino / Presto | Hive / MaxCompute |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **多表复杂 Join 性能** | **极强**（CBO + Pipeline + Colocate + Runtime Filter） | **极强**（Nereids CBO + PipelineX） | **弱**（大表 Join 易 OOM，通常依赖拍平大宽表） | **强**（纯内存 MPP，适合交互式联邦查询） | **吞吐强、延迟高**（分钟~小时级离线批处理） |
| **BI 高并发低延迟** | **极强**（亚秒~秒级，支持数百~数千 QPS + Query Cache） | **极强**（亚秒~秒级，点查与高并发优秀） | **强**（大宽表聚合极快，但高并发 QPS 上限通常不如 Doris/SR） | **弱~中**（定位中低并发即席分析，非高并发 BI 底座） | **不适用**（离线数仓底座，不直面高并发 BI） |
| **实时更新（WIP 状态）** | **极强**（Primary Key Delete+Insert + 部分列更新） | **极强**（Unique Key MoW + 部分列更新） | **弱**（ReplacingMergeTree 异步去重，读时最终一致） | **不支持**（纯计算引擎，依赖 Iceberg/Paimon 等湖表） | **弱/慢**（批式覆盖或 ACID 较重） |
| **数据湖联邦加速** | **极强**（External Catalog + Data Cache + **湖上异步 MV 透明改写**） | **强**（Multi-Catalog + File Cache + 异步 MV） | **弱~中**（主要强在自有 MergeTree 内表） | **强**（生态连接器最全，但无内表与透明 MV 缓存加速） | **原生存储底座**（负责海量冷数据低成本存放与重型 ETL） |
| **全文/日志检索** | 中（GIN 倒排索引持续演进） | **强**（CLucene 倒排索引可平替部分 ES） | 中（支持倒排/Bloom 等） | 弱 | 弱 |
| **运维复杂度** | 低~中（FE/BE 或 FE/CN + 对象存储） | 低~中（FE/BE，3.0 存算分离多 Meta Service） | 中（分片/副本/Keeper/Distributed 表维护繁琐） | 低（无状态，但需独立维护存储层） | 低（云托管 MaxCompute）或中（自建 Hadoop） |

#### 半导体（DRAM）数仓的黄金组合结论
- **底座分工**：**Hive / MaxCompute / 数据湖（Iceberg/Paimon）** 承担海量原始明细（CP/WAT/Inline/FDC 多年历史归档）与重型离线 ETL 清洗；**Flink + Kafka** 承担机台实时流采集与状态关联；**StarRocks** 承担热数据服务层（近数月 DWD 明细下钻 + WIP 实时主键表 + DWS 异步物化视图 + 高并发 BI 良率看板），并通过 External Catalog 统一联邦查询历史冷数据，**替代掉单独维护 ClickHouse + Trino 两套查询引擎的碎片化架构**。

### 6.2 架构演进与成本 ROI 权衡
1. **Shared-Nothing → Shared-Data 的 ROI 拐点**：当热数据量在 10~30TB 以内且机房本地 NVMe 盘充裕时，Shared-Nothing 架构最简单、延迟最稳；当数据规模迈向百 TB~PB 级、且存在明显的“近 30 天高频查 + 历史 2 年低频回溯”特征时，Shared-Data 靠对象存储单份存储（省去 3 副本本地 SSD 成本）+ 按波峰弹性扩缩 CN 计算组，总体 TCO（硬件 + 运维）通常更具优势。
2. **用异步物化视图替代部分离线 DWS 调度任务**：传统数仓为支撑 BI 多维切面，往往在 Spark/Hive 里写几十张重复的 DWS 宽表再同步进 OLAP，存储翻倍且口径难对齐。利用 StarRocks 异步物化视图的分区增量刷新与透明改写，可在保持唯一 DWD 口径的同时，大幅缩减离线 ETL 开发维护人力和冗余数据同步成本。

---

## 7. 技术经理与架构师实战管控（SOP 与面试迁移话术）

### 7.1 集群运维全生命周期 SOP 与监控告警矩阵

1. **平滑扩缩容规范**：
   - **扩容**：先加 BE/CN 节点（`ALTER SYSTEM ADD BACKEND / COMPUTE NODE`），Shared-Nothing 需在低峰期控制均衡速率，避免拷贝挤占业务 IO；FE 高可用严格保持奇数个 Follower（通常 3 个，1 Leader + 2 Follower），查询并发增长只扩 **Observer**。
   - **缩容铁律**：下线 BE 必须使用 **`ALTER SYSTEM DECOMMISSION BACKEND`**（安全迁移该节点上所有 Tablet 副本后再下线），**严禁直接 `DROP BACKEND`**（除非节点已彻底物理损毁且确认其他副本健康，否则直接丢数据）。
2. **Tablet 均衡与副本修复**：
   - 常用巡检命令：`SHOW BACKENDS`（看 `Alive`、`TabletNum`、`DataUsedCapacity`、`MaxDiskUsedPct`）、`SHOW PROC '/cluster_balance'`（查均衡调度队列）、`ADMIN SHOW REPLICA STATUS FROM db.tbl WHERE STATUS != 'OK'`（排查缺失/损坏副本）。
3. **Prometheus + Grafana 核心告警指标矩阵**：

| 监控维度 | 关键指标 / 检查项 | 建议预警阈值（按集群基线微调） | 异常第一响应动作 |
| :--- | :--- | :--- | :--- |
| **集群存活** | FE/BE `up`、FE Leader 切换次数、BE 心跳超时 | 任意节点宕机 / 10 分钟内发生切主 | 立即查 `be.out` / `fe.log` / `dmesg`，确认是否 OOM Killer 或网络抖动 |
| **写入健康** | `starrocks_be_max_tablet_compaction_score`、导入失败率 | Compaction Score > 100 预警、> 500 严重 | 限流高频小批写入源头，排查异常大表并调优 Compaction 线程 |
| **查询 SLA** | 查询 QPS、P95/P99 耗时、Query Queue 排队超时数、慢查询率 | P95 突破 SLA 基线 2 倍 / 排队超时 > 0 | 检查 Resource Group 配额、大查询审计日志与 Colocate Stability |
| **内存与 GC** | BE 内存使用率（`process_mem_bytes / mem_limit`）、FE Full GC 频率 | BE 内存 > 80%、FE Old Gen > 85% | 查 `/mem_tracker` 定位内存大户（Query/PK Index/Cache），清理异常大查询 |
| **存储与副本** | 单盘使用率 `MaxDiskUsedPct`、Unhealthy Tablet 数量、Meta Journal 数 | 单盘 > 80%、Unhealthy Tablet > 0 | 清理过期动态分区、检查分桶倾斜、确认副本修复与 FE Checkpoint 状态 |

4. **滚动升级与备份恢复**：
   - **滚动升级顺序**：必须严格遵守 **先备份 FE 元数据目录（`meta_dir`）→ 逐台滚动升级 BE/CN（验证节点正常后再升下一台）→ 升级 FE Observer → 升级 FE Follower → 最后升级 FE Leader**（确保向后兼容性，跨大版本升级前先在测试环境回放核心 SQL 与元数据兼容校验）。
   - **备份恢复**：通过 `CREATE REPOSITORY` 对接 S3/HDFS 远端仓库，定期执行 `BACKUP SNAPSHOT` 做核心维度表与关键汇总表冷备，并每季度演练一次 `RESTORE SNAPSHOT` 验证 RTO。

### 7.2 团队建表与性能治理门禁 SOP
- **上线前建表评审（DDL Gate）**：所有新表必须明确业务模型（明细/主键/聚合）、分区字段与 TTL 清理策略、分桶键基数分布评估、单 Tablet 估算体积（严禁拍脑袋 `BUCKETS 100`）；凡涉及 `colocate_with` 的表，必须登记在统一 Colocate Group 清单中，禁止私自修改单表分桶数或副本数。
- **查询分级隔离门禁**：BI 账号、ETL 账号、分析师个人账号强制分属不同 **Resource Group**；分析师即席查询默认绑定 `big_query_scan_rows_limit` 与超时上限，杜绝“一人写错 SQL 全厂看不了良率”。
- **周度慢查询治理闭环**：基于 FE 审计表每周 Top 10 慢查询与高扫描量 SQL 自动出报，按“裁剪→索引→异步 MV→Colocate”顺序推动整改并量化 P95 收益。

---

### 7.3 面试实战专节：没用过 StarRocks 如何诚实而有力地回答

> **核心策略**：绝不编造 StarRocks 生产经历（一深挖参数或版本报错就会露馅，且违背诚信底线）。正确姿势是：**坦诚没用过 StarRocks 生产集群 + 亮出扎实的 Doris 生产功底（同源 80% 复用）+ 精准讲出 StarRocks 的 20% 差异与你做的针对性研究/本地实验**，把短板转化为“极强的底层迁移能力与严谨的工程态度”。

#### 话术模板 1：直面“你简历里是 Doris，没用过 StarRocks，进厂怎么接手？”
> “我如实说明，之前在瑞纳智能从 0 到 1 建设数据中台时，生产 OLAP 底座用的是 Apache Doris，没有直接运维过 StarRocks 生产集群。不过因为两者都源自百度 Palo，底层的 FE/BE 架构、BDB JE 元数据、Tablet 分片、Stream Load 导入和 Compaction 治理原理高度相通，我在 Doris 上踩过的版本过多、数据倾斜、内存打爆和慢查询排查经验是完全可复用的。而且准备这次面试前，我已经系统对照了 StarRocks 3.x 和 Doris 的核心分化点——比如 Primary Key 的 Delete+Insert 和持久化索引、Shared-Data 的 CN+StarMgr、异步物化视图透明改写、Colocate Group 的退化机制以及 Resource Group 隔离，也在本地用 Docker 做了建表和 `EXPLAIN` 验证。给我 1~2 周熟悉长鑫现有的集群配置和业务表，我有信心平滑接手性能治理与日常运维。”

#### 话术模板 2：被追问 StarRocks 特有能力（如 Primary Key / 异步物化视图）
> “我在生产里用过 Doris 的 Unique Key 写时合并和同步/异步物化视图，针对 StarRocks 这块我专门做过机制对比：StarRocks 实时更新主推的是 **Primary Key（Delete+Insert）** 模型，通过主键索引配合 Delete Vector 位图在写入期消除读放大，大表为了防内存 OOM 会开持久化索引（Persistent Index）落本地 SSD，还能通过条件更新防乱序；在物化视图上，StarRocks 的异步物化视图支持多表 Join、分区级增量刷新和基于 CBO 的透明改写，甚至能直接给 Hive/Iceberg/Paimon 外表做加速，排查未命中改写还可以直接用 `TRACE REASON MV`。如果有具体版本上的参数默认值差异，上线前我也会先对照官方 Release Notes 并在测试集群做压测验证。”

#### 话术模板 3：被追问线上排障（如“StarRocks 突然慢了或 OOM 怎么查？”）
> “虽然没在线上直接救过 StarRocks 的火，但 MPP 向量化引擎的排障方法论是一脉相承的。我在 Doris 上处理慢查询和 OOM 的标准路径是先分清排队还是执行、再看 `EXPLAIN` 和 Query Profile 的最长算子、最后查内存 Tracker 和 Compaction 水位。迁移到 StarRocks 时，我会额外盯紧它特有的几个高发点：比如如果是多表关联突然变慢，会第一时间查 `SHOW PROC '/colocation_group'` 看是不是扩容触发了 Colocate 退化，或者用 `EXPLAIN COSTS` 看是不是统计信息滞后导致 CBO 选错 Join；如果是 BE OOM，除了查 Query 内存池和 MemTable，还会重点排查 Primary Key 表是不是没开持久化索引把主键索引全塞进内存了。”

---

## 8. 互联网大厂高频面试真题库

1. **Q1**：StarRocks 和 Apache Doris 同源，二者目前在架构、表模型和查询引擎上最核心的差异是什么？如果团队原本熟悉 Doris，迁移或接手 StarRocks 集群最需要注意哪些坑？（公开面经考点 / 延伸题）
2. **Q2**：StarRocks 的 Primary Key（主键模型）底层是如何实现实时更新与删除的？与传统 Unique 模型（Merge-on-Read）以及 Doris 的 Unique Merge-on-Write 有何异同？在半导体 WIP 在制品追踪场景下如何设计？（公开面经考点）
3. **Q3**：什么是 Colocate Table（Colocate Join）？它需要满足哪些条件才能生效，为什么在线上会出现“明明建了 Colocate 却突然变慢”的现象？怎么排查和治理？（公开面经考点）
4. **Q4**：StarRocks 的异步物化视图（Asynchronous Materialized View）相比同步物化视图有哪些本质优势？透明查询改写（Query Rewrite）的触发条件、排查是否命中以及数据一致性/刷新开销怎么权衡？（公开面经考点）
5. **Q5**：Flink 实时写入 StarRocks 时，底层机制是什么？如何保证 Exactly-Once？为什么高频小批量写入经常触发 `too many versions` 报错，线上怎么根治？（公开面经考点）
6. **Q6**：如何利用 `EXPLAIN` 和 Query Profile 定位一条 StarRocks 慢查询？如果一条多表 Join 查询在半导体良率分析场景下突然耗时从 2 秒涨到 40 秒，你的系统化排查步骤是什么？（公开面经考点）
7. **Q7**：在 BI 高并发查询、实时流写入和离线重型聚合混合负载下，如何保障 StarRocks 集群不雪崩、不 OOM？Resource Group、大查询熔断和 BE 内存治理怎么配合落地？（公开面经考点）
8. **Q8**：StarRocks 的 Shared-Data（存算分离）架构与 Shared-Nothing（存算一体）相比有哪些优缺点？在半导体制造良率分析与湖仓一体场景下，你会怎么评估是否上存算分离？（延伸题（本库设计））

---

## 9. 结构化深度参考答案

### 题目1　StarRocks 与 Apache Doris 核心差异及迁移避坑

#### 简洁回答
两者同源于百度 Palo，80% 的核心架构（FE/BE、BDB JE、Tablet 分片、Stream Load、Compaction）高度一致；分化后的核心差异集中在四点：**存算分离架构**（StarRocks 用 FE 内置 StarMgr + 无状态 CN，Doris 3.0 用独立 Meta Service + 无状态 BE）、**实时更新表模型**（StarRocks 主推 Primary Key Delete+Insert，Doris 主推 Unique Merge-on-Write）、**异步物化视图与湖仓透明改写**（StarRocks 在多表 Join 与外表 MV 加速上沉淀更深）、**日志全文检索**（Doris 基于 CLucene 的倒排索引生态更成熟）。从 Doris 接手 StarRocks，重点避开主键索引内存配置、异步 MV 刷新策略、术语映射（Workload Group → Resource Group）及统计信息依赖这四个坑。

#### 深入回答
1. **架构层差异**：经典存算一体下两者几乎一致（FE 负责 MySQL 协议/CBO/元数据，BE 负责列存与向量化计算）。进入存算分离后，StarRocks 的 Shared-Data 架构将分片调度服务 StarMgr 内嵌于 FE，无需额外部署 FoundationDB 等外部元数据集群，计算层改用无状态 CN 节点 + 本地 NVMe Data Cache；Doris 3.0 则拆出了独立的 Meta Service。
2. **表模型与查询优化器**：StarRocks 早期就自研了全向量化引擎、Pipeline 调度和 CBO，且将更新场景从老的 Unique（MoR）升级为独立的 Primary Key 模型（支持持久化索引落盘、列/行模式部分列更新和条件更新）；Doris 2.x/3.x 则通过 Nereids 优化器、PipelineX 与 Unique MoW 实现了同等梯队能力。
3. **生态与索引侧重**：StarRocks 的强项是极速多表 Join、复杂异步物化视图透明改写（含 Hive/Iceberg/Paimon 外表加速）和 Pipe 文件流导入；Doris 在倒排索引（CLucene）平替 ES 做日志检索和半结构化 Variant 类型上优势更突出。
4. **Doris 老手迁移避坑**：不要在 StarRocks 里把新更新表建成老 Unique Key；不要忽视 `ANALYZE TABLE` 统计信息更新（StarRocks CBO 极度依赖统计信息）；把 Doris 的 Workload Group 思维准确映射到 StarRocks 的 Resource Group 与 `big_query_*` 熔断规则。

#### 架构师/技术管理视角
选型和迁移决策不能只看单一 Benchmark 跑分，而要看**业务主负载 + 团队维护成本**。如果团队已有成熟 Doris 集群且核心诉求含大量日志检索，没必要强行迁移；但如果目标公司（如制造企业数仓）已经标准化在 StarRocks 上并重度使用多表 Join 与湖仓异步 MV，技术负责人要做的不是推倒重来，而是快速建立“术语映射表 + 建表规范门禁 + 监控告警基线”，让熟悉 Doris 的工程师在 1~2 周内完成平滑能力迁移。

---

### 题目2　Primary Key（主键模型）底层机制与半导体 WIP 场景设计

#### 简洁回答
StarRocks 的 Primary Key 模型底层采用 **Delete+Insert（写时合并）**：数据导入时通过**主键索引**直接定位旧行所在 Rowset 与 RowID，在 **Delete Vector（删除位图）**中将旧行标记为失效，同时追加写入新行。查询时完全不需要像旧 Unique Key（Merge-on-Read）那样在内存做多版本归并排序，直接按位图跳过失效行即可，点查和聚合性能大幅提升。在半导体 WIP（在制品）实时追踪场景中，可用 `lot_id` 作主键、开启持久化索引防 OOM，并用 MES 事件时间戳做条件更新防止流式乱序覆盖。

#### 深入回答
1. **对比 Unique（MoR）与 Doris Unique（MoW）**：
   - 传统 Unique（MoR）是“写快读慢”：写入时直接追加，查询时必须按主键做多路 Sort-Merge，导致严重的读放大，且非 Key 列的过滤谓词无法下推到底层扫描阶段。
   - StarRocks Primary Key 与 Doris Unique MoW 思想高度一致，都是**用写入期的主键查找代价换取查询期的极致性能**（用 Delete Vector / Delete Bitmap 标记旧行），都能做到全列谓词下推与秒级点查。
2. **Primary Key 两大生产级利器**：
   - **持久化主键索引（Persistent Index）**：大表若把数十亿行的主键索引全放内存会瞬间打爆 BE，开启 `enable_persistent_index = true` 后索引下沉到本地 NVMe SSD，内存仅缓存热点块。
   - **部分列更新与条件更新**：支持列模式（适合批量改少量状态列，写放大极小）和行模式（适合实时流式多列拼宽）；同时通过指定 `merge_condition`（如 `event_ts`）保证只有较新的事件才能覆盖旧记录，彻底解决 Kafka/Flink 乱序问题。
3. **半导体 WIP 宽表设计推演**：以 `lot_id` 为主键和 Hash 分桶键（保证高基数均匀）；实时流从 MES/EAP 经 Kafka + Flink 写入，使用 At-Least-Once 语义即可天然幂等；配置 `merge_condition = event_ts` 防止重放或网络延迟导致旧工序状态倒灌；若需追溯历史轨迹，同时双写一张明细模型表留存全量状态变更流水。

#### 架构师/技术管理视角
Primary Key 模型不是免费的午餐——它用**更高的写入 CPU、主键索引存储/内存开销与 Compaction 成本**换取了查询低延迟。管理者必须在建表评审中划清红线：严禁把不可变的千亿级 Die 测试明细建成主键表（浪费巨量索引内存）；主键字段严格控制长度（拒绝用 5 个长 VARCHAR 拼主键）；并强制对超过千万行的主键表开启持久化索引和磁盘容量告警。

---

### 题目3　Colocate Table 原理、生效条件与线上突然变慢排查

#### 简洁回答
Colocate Table（Colocate Join）是将多张高频关联的大表加入同一个 **Colocate Group**，由 FE 强制把这些表的相同分桶编号落在**完全相同的 BE 节点集合**上，从而在 Join 时**本地直接关联、零跨节点网络 Shuffle**。生效必须同时满足 4 个条件：同 Group 名、分桶列个数和数据类型完全一致、分桶数相同、副本数相同。线上“明明建了 Colocate 却突然变慢”，90% 是因为集群扩缩容、节点宕机或磁盘均衡触发了 Rebalance，导致 Group 进入 **`Unstable` 状态并静默退化为 Shuffle Join**。

#### 深入回答
1. **生效的 4 项硬性条件与隐藏细节**：
   - `colocate_with` 属性名一致；
   - 分桶列个数和**数据类型严格一致**（比如一张表是 `INT`，另一张是 `BIGINT`，或者字符串长度/类型隐式转换导致 Hash 值不同，都会直接导致无法走 Colocate）；
   - 分桶数（`BUCKETS`）与副本数（`replication_num`）必须完全一致；
   - 查询 SQL 的 Join 条件中必须包含完整的分桶列等值关联（如 `a.wafer_id = b.wafer_id`）。
2. **为什么会突然变慢（退化机制）**：
   - FE 维护了每个 Colocate Group 的 Bucket Sequence（每个桶对应的 BE 列表）。一旦某台 BE 宕机、新扩容 BE 触发数据迁移、或某副本损坏正在修复，Group 内的分片分布就不再严格对齐，FE 会将该 Group 标记为 `Unstable`。
   - 为了不让业务查询报错，CBO 会自动将执行计划从 `COLOCATE` **静默降级为 Shuffle Join 或 Broadcast Join**。大表一旦走 Shuffle，跨机网络传输暴涨、内存水位飙升，2 秒的 SQL 瞬间变 40 秒甚至 OOM。
3. **排查与治理闭环**：
   - 第一步：执行 `SHOW PROC '/colocation_group'` 检查 `IsStable` 是否为 `true`；
   - 第二步：执行 `EXPLAIN <SQL>` 确认 Join 节点是否存在 `COLOCATE` 标识；
   - 第三步：若处于 `Unstable`，查 `SHOW PROC '/cluster_balance'` 看是否有未完成的副本修复或均衡任务，必要时排查异常 BE 磁盘/网络，待恢复 `Stable` 后自动切回。

#### 架构师/技术管理视角
Colocate Table 是典型的**“查询极快，但运维耦合度极高”**的双刃剑。技术团队必须建立两项制度：一是将 `colocation_group` 的 `IsStable` 状态纳入 Prometheus 实时告警（从 `true` 变 `false` 立即通知值班 DBA，而不是等业务投诉报表慢了才查）；二是禁止无节制地把几十张大表塞进同一个 Colocate Group（否则扩缩容时所有表绑定一起迁移，均衡极慢且易引发局部热点），只针对最核心的高频大表关联（如 CP 与 WAT 按 `wafer_id` 关联）按需配置。

---

### 题目4　异步物化视图优势、透明改写验证与一致性/开销权衡

#### 简洁回答
相比只能做单表预聚合、强同步拉慢写入的同步物化视图，StarRocks 的**异步物化视图**支持**多表 Join + 聚合、分区级增量刷新、直接加速 Hive/Iceberg/Paimon 数据湖外表**，且**完全不阻塞基表导入**。其核心价值在于基于 CBO 的**透明查询改写**：业务继续查 DWD 原始表，引擎自动路由到预计算好的 MV。线上用 `EXPLAIN` 看是否扫描 MV 表名，未命中时用 `TRACE REASON MV <SQL>` 定位原因；并在“定时刷新频率”与 `mv_rewrite_staleness_second`（可容忍延迟）之间做商业权衡。

#### 深入回答
1. **核心机制拆解**：
   - **分区级增量刷新**：异步 MV 与基表建立分区映射关系（如按 `date_trunc('day', test_time)` 对齐）。当基表只有今天分区写入新数据时，刷新任务只重算今天分区，历史 180 天分区零重算，极大节省算力。
   - **透明查询改写（含 Rollup 与部分分区改写）**：即使查询维度比 MV 更粗（如 MV 按小时+机台聚合，查询按天+厂区聚合），CBO 也能自动基于 MV 二次聚合；甚至基表今天分区刚更新而 MV 未刷新时，支持历史分区走 MV、今天分区走基表再 `UNION ALL`。
   - **湖上加速**：直接基于 External Catalog（如 Iceberg/Paimon 历史良率表）建异步 MV，把冷数据湖的热点汇总固化到 StarRocks 内表，对外暴露统一查询入口。
2. **如何验证命中与排查未命中**：
   - 执行 `EXPLAIN <SQL>`，检查 `OlapScanNode` 的 `TABLE` 是否变为 MV 名称；
   - 若未命中，运行 `TRACE REASON MV <SQL>`，引擎会直接输出拒绝改写的具体原因（常见：聚合函数不支持上卷、类型不匹配、MV 状态 `Inactive`、或基表已更新且超出允许的延迟窗口）。
3. **一致性与刷新开销的权衡**：
   - **严禁在高频实时写入表上用纯事件触发（`REFRESH ASYNC`）**：基表每 10 秒写一次就触发一次大表 Join 刷新，会瞬间打爆 CPU。正确做法是改用固定间隔定时刷新（如 `EVERY(INTERVAL 10 MINUTE)`）并设置 `partition_refresh_number = 1` 限流；
   - **新鲜度妥协**：BI 看板通常可接受 5~10 分钟延迟，设置 `mv_rewrite_staleness_second = 600` 可避免刚有微小实时写入就导致改写失效、查询穿透回大明细表。

#### 架构师/技术管理视角
在数仓架构治理上，异步物化视图本质上是把传统“在 Spark/Hive 写一堆 DWS 调度任务再同步回 OLAP”的**重 ETL 链路轻量化**。但它同样消耗集群 CPU 和存储，必须纳入统一资产治理：把 MV 刷新路由到独立的 Resource Group 防止冲击前台 BI；监控 `information_schema.materialized_views` 的刷新耗时、`IS_ACTIVE` 状态和命中率，对连续 30 天无人命中的僵尸 MV 定期下线清理。

---

### 题目5　Flink 写入 StarRocks 机制、Exactly-Once 与 `too many versions` 治理

#### 简洁回答
Flink Connector（`flink-connector-starrocks`）底层封装的是 StarRocks 的 **HTTP Stream Load**，在 Flink 算子内存中攒批后批量推送到 FE/BE。实现 **Exactly-Once** 依赖 StarRocks 的 **Stream Load 2PC（两阶段提交）**与 Flink Checkpoint 协同：Checkpoint 期间先 `PREPARE` 预提交数据，待所有算子 Checkpoint 成功后在回调中 `COMMIT` 使数据原子可见。高频小批量写入触发 `too many versions`，本质是**新生成的 Rowset 版本速度远超后台 Compaction 合并速度**，根治核心是**源头强攒批 + 缩小波及分区 + 调优 Compaction + 提前监控告警**。

#### 深入回答
1. **At-Least-Once vs Exactly-Once 的工程选择**：
   - **At-Least-Once**（默认）：达到 `sink.buffer-flush.max-bytes`（建议 64~128MB）、`max-rows` 或 `interval-ms`（建议 10~30s）任一条件即刷出 Stream Load，延迟低、无 2PC 事务挂起风险；只要目标表是 **Primary Key 模型**，天然幂等覆盖，生产 80% 实时流推荐直接用此模式。
   - **Exactly-Once（2PC）**：用于**明细模型（Duplicate Key）严格防重**场景。注意数据可见性被绑定在 Flink Checkpoint 周期上，且需保证 `stream_load_default_timeout_second` 大于 Checkpoint 超时，防止预提交事务过期被中止导致作业反复重启。
2. **`too many versions` 的深层成因与四层治理**：
   - **底层机制**：每次 Stream Load 成功都会为命中的每个 Tablet 落盘一个新的 Rowset（版本号 +1）。如果 20 个 Flink 并行度每秒都刷一次，而且单批跨了多个分区，单 Tablet 每分钟就会暴增几十上百个微小版本，后台 Base/Cumulative Compaction 根本合并不过来，达到版本上限（默认约 1000）后 BE 直接拒写保命。
   - **治本方案**：① 调大 Flink 攒批窗口（`interval-ms >= 10000`、`max-bytes >= 64MB`）并适当降低 Sink 并行度；② Routine Load 调大 `max_batch_interval`；③ 避免上游流同时散射写入大量历史冷分区；④ 依据磁盘 IOPS 余量适当提高 BE `compact_threads` 并开启 Vertical Compaction 降低合并内存开销。

#### 架构师/技术管理视角
“写入频率”与“实时延迟”永远是一对矛盾。作为技术负责人，面对业务方提出“要求 1 秒可见”，不能盲目把攒批间隔改成 500ms 埋下版本爆炸隐患，而要反问业务真实诉求——产线良率监控或看板刷新通常 **10~30 秒可见**已完全足够，却能把写入版本压力降低 20 倍以上。同时必须在平台侧对所有 Flink/Spark 写入模板固化默认攒批底线，并在 Prometheus 对 `max_tablet_compaction_score` 设置分级告警。

---

### 题目6　`EXPLAIN` / Query Profile 定位慢查询与良率关联突慢排查

#### 简洁回答
排查 StarRocks 慢查询遵循**“先看排队再看计划，最后钻 Profile 看最长 Pipeline 算子”**：先查 `fe.audit.log` 的 `PendingTimeMs` 排除资源排队；再用 `EXPLAIN` 和 `EXPLAIN COSTS` 检查分区裁剪、Colocate/Join 策略、MV 改写和 CBO 基数估算是否正常；最后打开 Query Profile 找到耗时最长的算子（Scan / Join / Exchange / Agg）与长尾节点。半导体良率关联从 2 秒骤增到 40 秒，最常见四大诱因是：**Colocate Group 退化、统计信息滞后导致 Broadcast/Shuffle 选错、异步 MV 失效穿透、或某个热 Lot/Wafer 触发数据倾斜**。

#### 深入回答
1. **系统化 6 步排查路径**：
   - **第 1 步（区分排队与执行）**：核对审计日志 `PendingTimeMs` 与同时段 Resource Group 并发水位；若排队久，查是不是被大查询或 ETL 挤占。
   - **第 2 步（对比执行计划 `EXPLAIN`）**：核查 `partitions=X/Y` 是否发生全分区扫描（常见误在分区列套函数）、确认异步 MV 是否命中（若未命中跑 `TRACE REASON MV`）、确认 Colocate 是否消失。
   - **第 3 步（核验 CBO 估算 `EXPLAIN COSTS`）**：如果大表估算行数离谱（比如把 5 亿行估成 1000 行导致 Broadcast 内存炸裂），立刻 `SHOW STATS META` 并补跑 `ANALYZE TABLE`。
   - **第 4 步（拆解 Query Profile 算子瓶颈）**：
     - 若 `OLAP_SCAN` 慢：对比 `RawRowsRead` 与 `RowsReturned`（过滤比极低说明缺前缀索引/Bitmap/Bloom Filter，或 Runtime Filter 未生效），再看 `IOTime`（磁盘 IO 或 Compaction 竞争、S3 缓存未命中）；
     - 若 `EXCHANGE` 字节暴涨：大表发生了不必要的 Shuffle（回查 Colocate `IsStable` 状态）；
     - 若 `HASH_JOIN` / `AGGREGATION` 出现个别 Driver 耗时远超均值：典型的**数据倾斜**（如大量 `wafer_id = ''` 或 `NULL` 脏数据全哈希到同一个桶）。
   - **第 5 步（交叉核对底层监控）**：对照 Grafana 检查同一时间点是否有 BE 扩缩容均衡、磁盘坏道、Compaction 突刺或内存触发 Spill 落盘。
   - **第 6 步（止血与根治）**：临时止血可清理脏数据/加 Hint 引导 Join/临时限流大查询；长期根治则固化异步 MV、优化排序键/分桶键、修复统计信息采集与 Colocate 稳定性监控。

#### 架构师/技术管理视角
线上排障最忌“盲人摸象乱改参数”。把上述 6 步沉淀成团队标准 **Slow Query Runbook**，并每周基于 FE 审计日志表做自动化归因统计（按“未分区裁剪 / 未建索引 / MV 未命中 / 数据倾斜”分类），把被动救火转化为持续的建表规范迭代与 SQL 质量治理。

---

### 题目7　高并发混合负载防雪崩、防 OOM 与内存治理

#### 简洁回答
防止 BI 高并发、实时流写入和离线重聚合互相踩踏，核心是构建**“入口排队 + 资源组隔离 + 大查询熔断 + 节点内存分层防线”四道防线**：用 **Resource Group** 按业务优先级隔离 CPU/内存/并发配额；给即席分析和离线任务挂上 **`big_query_*` 熔断阈值**直接杀掉失控 SQL；开启 **Query Queue** 在过载时平滑排队；同时在 BE 层通过 **Spill to Disk（算子溢盘）+ Persistent Index + 合理 `mem_limit`** 守住不触发 Linux OOM Killer 的底线。

#### 深入回答
1. **四道防线落地细节**：
   - **资源组隔离（Resource Group）**：按账号/角色通过 Classifier 自动分流——高并发 BI 看板分配专属核数（`exclusive_cpu_cores`）或高权重 + 短查询优先；工程师即席分析限制并发数和单查询内存上限；后台异步 MV 刷新与导入限制最大资源占比。
   - **大查询熔断**：对非核心资源组配置 `big_query_scan_rows_limit`、`big_query_cpu_second_limit`、`big_query_mem_limit`，一旦分析师不小心跑出全表笛卡尔积或扫描几十亿行明细，引擎自动中断并提示加分区过滤条件。
   - **Query Queue（查询队列）**：当集群并发数、BE CPU 或内存水位触及安全红线时，新查询进入 FE 队列等待，防止瞬时洪峰把 BE 内存一次性压垮。
   - **BE 内存治理与 OOM 排查**：合理预留操作系统内存（`mem_limit` 通常设物理内存 80%~85%）；开启重型聚合/Join 的 **Spill to Disk** 能力用磁盘换稳定；通过 `/mem_tracker` 持续监控 `query_pool`、`load`（MemTable）、`update`（PK 索引必须开持久化落盘）和 `storage_page_cache` 四大块。
2. **FE 侧高并发保护**：高并发 BI 必须经负载均衡路由至多个 **FE Observer** 节点，严禁业务查询直连 FE Leader 挤占元数据锁和连接池；定期监控 FE JVM Heap 与 GC 停顿，清理冗余历史 Tablet 和元数据。

#### 架构师/技术管理视角
在制造业产线环境下，**“核心良率看板 7x24 小时稳定可用”的商业优先级远高于“某位分析师 5 秒跑完一整年全量明细导出”**。架构师要把业务 SLA 翻译成硬性的资源配额契约（Contract）：明确告诉业务方，即席探索超限被熔断不是系统故障，而是保护产线核心看板不被拖死的必要降级机制；极端高峰期甚至支持一键降级关闭非核心即席资源组，确保核心业务零中断。

---

### 题目8　Shared-Data（存算分离）与 Shared-Nothing 的权衡及半导体场景评估

#### 简洁回答
StarRocks 的 **Shared-Data（存算分离）**由 `FE（内置 StarMgr）+ 无状态 CN + 对象存储（S3/OSS/HDFS）+ 本地 NVMe Data Cache` 构成。相比 Shared-Nothing（存算一体），它的核心优势是**对象存储单份低成本、CN 分钟级弹性扩缩容、不同业务物理拆分成独立计算组（彻底隔离）**；代价是**强依赖对象存储吞吐与本地 Data Cache 命中率，冷数据查询尾延迟波动更大，且引入了对象存储底座维护**。在半导体制造场景下，是否上 Shared-Data 应按**数据规模、冷热分化比例、机房基础设施与计算波峰波谷特征**综合评估，切忌为了“架构先进”盲目迁移。

#### 深入回答
1. **核心优势与代价对比**：
   - **成本与弹性**：Shared-Nothing 扩容计算必须同步加本地盘并经历数小时的 Tablet 跨机拷贝，极易影响在线查询；Shared-Data 下存储与计算解耦，对象存储无需 3 副本本地 SSD，且在大促/月度良率大盘复盘等波峰期可快速拉起临时 CN 节点，用完即释放。
   - **物理隔离**：可为“产线 BI 看板”、“实时流写入”、“AI/工程师重型即席分析”划分独立 CN 计算组，彻底杜绝 Shared-Nothing 下的进程级内存/IO 互相干扰。
   - **隐藏短板**：如果本地 NVMe Data Cache 容量规划不足，或者一条全历史扫描把热缓存全部冲刷掉，查询穿透到远端对象存储会导致 P99 延迟陡增且打满机房东西向带宽；此外，本地机房若没有高吞吐低延迟的分布式对象存储（如高性能 S3/MinIO 或稳定 HDFS），存算分离反而会成为性能瓶颈。
2. **半导体（DRAM）数仓的渐进式评估框架**：
   - **优先 Shared-Nothing 的情况**：热数据在数十 TB 内、物理机配备大容量本地 NVMe SSD、企业机房缺乏高性能对象存储、且核心诉求是极致的亚秒级稳定延迟；海量多年历史冷数据继续放在 Hive/Iceberg/Paimon 数据湖，由 StarRocks External Catalog 联邦按需查询。
   - **优先 Shared-Data 的情况**：StarRocks 内表数据量突破百 TB~PB 级、历史冷数据也要求统一在 StarRocks 内高频回溯、不同部门（生产/良率/研发/AI）需要严格的物理算力隔离与按需弹性扩缩，且机房已具备高吞吐对象存储底座。

#### 架构师/技术管理视角
架构演进的本质是 **TCO（总拥有成本）与运维复杂度** 的平衡。在正式决策前，我会要求团队做一次 **POC 压测对比**：抽取真实比例的“热数据高并发 BI + 冷数据历史回溯 + 实时写入”混合负载，分别测试冷/热缓存命中率、P95/P99 尾延迟、单 CN 节点故障恢复时间以及 3 年维度的硬件+运维总成本，用实测数据而非概念名词向管理层汇报选型结论。

---

## 10. 知识自检与口述推演清单

### 10.1 1~2 周速成实操打卡清单（建议全部动手验证）
- [ ] **本地环境搭建**：用 Docker 启动官方 `starrocks/allin1-ubuntu` 单机镜像，连上 MySQL 客户端（默认端口 9030）。
- [ ] **表模型实操**：亲手建一张 `DUPLICATE KEY`（表达式自动分区）、一张 `PRIMARY KEY`（开持久化索引 + 用 `curl` 跑两次 Stream Load 验证 `merge_condition` 条件更新防乱序）。
- [ ] **Colocate 验证**：建两张同 `colocate_with` 的表，分别跑 `EXPLAIN` 确认出现 `COLOCATE`；故意把其中一张表分桶数或列类型改错，观察 `EXPLAIN` 退化为 Shuffle。
- [ ] **异步 MV 验证**：基于两张表建一张 `REFRESH ASYNC` 异步物化视图，跑原表 Join SQL 用 `EXPLAIN` 验证命中透明改写，再用 `TRACE REASON MV` 看改写诊断日志。
- [ ] **Profile 与资源组实操**：执行 `SET enable_profile = true` 跑一条聚合 SQL，打开 FE Web UI（8030 端口）完整看一遍 Query Profile 的 Pipeline 耗时分布；创建 1 个 Resource Group 并测试 `big_query_scan_rows_limit` 触发熔断报错。

### 10.2 面试高频追问快问快答（30 秒口述自检）
- **追问 A**：StarRocks 建表时，分区列和分桶列可以是同一列吗？
  - *要点*：可以但不总是最佳。如果按天分区又按天分桶，同一天的数据全落进同一个桶会导致严重单点倾斜；通常**按时间列分区 + 按高基数业务键（如 `wafer_id` / `lot_id`）Hash 分桶**。
- **追问 B**：Primary Key 表能直接建同步物化视图吗？
  - *要点*：主键模型一般配合**异步物化视图**做多表或单表预聚合（同步 Rollup 主要用于明细和聚合模型）。
- **追问 C**：为什么说 `SELECT *` 导出几百万行会把 FE 打挂？
  - *要点*：StarRocks 查询结果最终要汇总回协调节点 **FE** 再通过 MySQL 协议流式发给客户端，超大结果集会占用大量 FE 内存与网络线程，极易引发 FE Full GC；批量导出应改用 **`EXPORT` 语句**或 **Spark Connector** 直接从 BE 并行拉取。
- **追问 D**：BE 缩容为什么严禁直接 `DROP BACKEND`？
  - *要点*：`DROP` 会立刻把节点从集群元数据中抹除而不做数据迁移，极易导致单副本/多副本丢失；必须用 `DECOMMISSION` 等 FE 把所有 Tablet 安全搬迁完毕后再自动下线。

---

## 11. 知识脉络与技术图谱关联

- **同源对照基础**：[Apache Doris 实时 OLAP 架构：FE/BE 极简拓扑、三大数据模型、向量化 Pipeline 引擎与湖仓加速实战](../01-bigdata/08-doris-lakehouse/01-doris-realtime-olap.md)（回顾 FE/BE、BDB JE、向量化与 Compaction 共通底层）
- **Doris 高频面经对照**：[Doris 面试六问：看板选型、事务与慢查询](../08-interview-questions/03-doris.md)（对照 Doris 侧的问答风格与压测视角）
- **个人履历事实红线**：[个人履历真实性事实清单与案例隔离规范 (PROFILE_FACTS.md)](../PROFILE_FACTS.md)（严格守住“用过 Doris、没用过 StarRocks、无半导体经历”的真实边界）

---

## 12. 权威参考与官方进阶资料

- **StarRocks 官方中文文档总览**：https://docs.starrocks.io/zh/docs/introduction/StarRocks_intro/
- **StarRocks 存算分离架构（Shared-Data）**：https://docs.starrocks.io/zh/docs/deployment/shared_data/
- **StarRocks 表模型与 Primary Key 持久化索引**：https://docs.starrocks.io/zh/docs/table_design/table_types/primary_key_table/
- **StarRocks Colocate Join 最佳实践**：https://docs.starrocks.io/zh/docs/using_starrocks/Colocate_join/
- **StarRocks 异步物化视图与查询改写**：https://docs.starrocks.io/zh/docs/using_starrocks/async_mv/Materialized_view/
- **StarRocks 资源组（Resource Group）与大查询隔离**：https://docs.starrocks.io/zh/docs/administration/management/resource_management/resource_group/
- **StarRocks Query Profile 性能调优指南**：https://docs.starrocks.io/zh/docs/best_practices/query_tuning/query_profile_overview/
- **Apache Doris 官方文档（对照参考）**：https://doris.apache.org/docs/3.x/gettingStarted/what-is-apache-doris
