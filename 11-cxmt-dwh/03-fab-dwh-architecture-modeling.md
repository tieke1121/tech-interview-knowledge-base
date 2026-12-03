---
id: "cxmt-dwh-03-fab-dwh-architecture-modeling"
title: "半导体制造数仓架构与维度建模：从 ODS 到 ADS 的 0→1 设计"
module: "11-cxmt-dwh"
category: "数仓架构与维度建模"
version_target: "StarRocks 3.3+/3.5 | Apache Doris 2.1/3.x | Apache Paimon 0.9+/1.0 | Spark 3.5+ | Flink 1.19+/2.0"
doc_status: "已完成"
learning_status: "未学习"
importance: "P0"
last_reviewed: "2026-12-03"
tags: ["半导体制造", "DRAM", "数仓架构", "维度建模", "StarRocks", "湖仓一体", "指标体系", "Lot族谱"]
---

# 半导体制造数仓架构与维度建模：从 ODS 到 ADS 的 0→1 设计

> **学习目标定位**：面向半导体制造（DRAM）领域资深数据仓库工程师/数仓负责人岗位，系统掌握从 ODS 到 ADS 的 0→1 数仓总体架构、湖仓与 StarRocks 分工、主题域与总线矩阵、SCD2/事实表/Die 级大数据/Lot 族谱建模、良率/产能/缺陷指标体系及数据服务层落地。同时结合个人在供暖智能硬件数据中台的 0→1 经验，构建可信的跨行业架构迁移表达能力。

---

## 1. 知识概述与业务价值

### 1.1 是什么（What）

半导体制造数仓是面向晶圆厂（Fab）前道工艺制造、中测（CP，Circuit Probing / Wafer Sort）与封测（FT，Final Test）全链路的企业级分析型数据底座。与互联网电商“用户-订单-商品”的扁平关系不同，DRAM 制造的数据模型具有鲜明的物理层级与工艺演进特征：

- **三层物理粒度级联放大**：1 个 Lot（批次，业界常见 25 片晶圆）→ 25 片 Wafer（晶圆）→ 数百至数千颗 Die（芯片裸片），每颗 Die 在 CP/FT 阶段又可能产生上千个电性测试项与多轮重测/修复记录。
- **超长工艺路径与多维关联**：一片 DRAM 晶圆从投片（Wafer Start）到出厂往往经历数百道工序（Step）、上百台套机台（Equipment）及其内部腔体（Chamber），任何一道工序的工艺窗口漂移都可能在数周后的 CP 良率上集中暴露。
- **批流混合与多模态数据源**：既包含 MES/ERP 的事务型关系数据，也包含 EAP/FDC 的高频机台传感器时序数据，还包含测试机产出的海量二进制/文本文件（如 STDF、Klarf）。

### 1.2 总体架构全景图（湖仓存储 + StarRocks 分工）

```mermaid
flowchart LR
    subgraph SRC["数据源层 (Fab 生产与测试系统)"]
        S1["MES / ERP / QMS (Oracle / SQL Server)"]
        S2["EAP / FDC / SPC / YMS (实时事件与告警)"]
        S3["测试机与检测机文件 (STDF / Klarf / CSV)"]
    end

    subgraph ING["数据接入层"]
        I1["CDC 同步 (Flink CDC / Debezium)"]
        I2["消息总线 (Kafka 3.6+)"]
        I3["文件采集与解析 (Agent / 对象存储 OSS / HDFS)"]
    end

    subgraph LAKE["湖仓存储层 (明细与历史底座)"]
        L1["ODS / DWD / DIM 湖表 (Hive / Paimon / Iceberg on HDFS/OSS 或 MaxCompute)"]
    end

    subgraph COMP["统一计算层"]
        C1["Spark 3.5+ (离线批处理 / STDF 解析 / 复杂族谱重算)"]
        C2["Flink 1.19+/2.0 (实时清洗 / 状态关联 / 指标流计算)"]
    end

    subgraph OLAP["高并发分析层 (StarRocks)"]
        O1["DWS / ADS 内表 (预聚合 / 物化视图 / Colocate Join)"]
        O2["External Catalog (湖仓直查 / 冷热联邦分析)"]
    end

    subgraph SRV["统一数据服务层"]
        V1["统一指标 API / 语义层"]
        V2["BI 报表 (良率/产能/WIP 看板)"]
        V3["工程自助分析 (YMS / 多维下钻)"]
        V4["AI 应用底座 (良率归因 / 缺陷分析 / Text2SQL)"]
    end

    subgraph GOV["横切治理体系"]
        G1["调度编排 (DolphinScheduler / Airflow)"]
        G2["元数据与血缘 / 数据质量 (DQC) / 权限与审计"]
    end

    S1 --> I1 --> I2
    S2 --> I2
    S3 --> I3
    I2 --> C2 --> L1
    I3 --> C1 --> L1
    L1 <--> C1
    C1 --> O1
    C2 --> O1
    L1 -.->|"Catalog 直查"| O2
    O1 --> V1 & V2 & V3 & V4
    O2 --> V3 & V4
    GOV -.-> ING & LAKE & COMP & OLAP & SRV
```

### 1.3 为何采用“湖仓存储 + StarRocks”分工架构（Why）

在半导体 Fab 场景下，**既不能把所有数据全塞进 StarRocks，也不能只靠 Hive/Spark 硬扛所有查询**，核心原因在于吞吐、成本与并发延迟的物理权衡：

1. **为什么海量原始与明细层（ODS/DWD）要留在数据湖（Hive/Paimon/Iceberg/MaxCompute）**：
   - **成本与容量**：STDF 解析后的 Die 级参数明细、FDC 高频采样明细、历史 3~5 年的追溯数据体量可达 PB 级；数据湖基于廉价对象存储/HDFS + Parquet/ORC 高压缩比，存储成本远低于 OLAP 集群的高性能本地 SSD。
   - **开放生态与重算能力**：Spark/Flink 对复杂非结构化解析（STDF 二进制解码）、超长窗口重算、Lot 族谱全量图计算、AI 模型训练特征抽取更成熟，且重算不抢占前台看板的 OLAP CPU/内存。
2. **为什么 DWS/ADS 与高频工程分析要交给 StarRocks**：
   - **高并发亚秒级响应**：产线晨会、良率大屏、PIE/YE 工程师多维切片下钻需要秒级/亚秒级响应，StarRocks 向量化引擎、Pipeline 执行、Colocate Join 和异步物化视图天然适配高并发 OLAP。
   - **湖仓联邦（External Catalog）减少数据冗余**：工程师偶尔需要穿透到 6 个月前的 DWD 明细核查某个异常 Lot 时，可直接通过 StarRocks External Catalog 直查 Iceberg/Paimon/Hive 湖表，无需把全量冷数据搬进 StarRocks 内表。

> [!NOTE] 案例性质说明：跨行业经验迁移类比（基于 `PROFILE_FACTS.md` 已确认事实）。
> 我此前在瑞纳智能（供暖行业智能硬件设备公司）主导从 0 到 1 的数据中台产品化建设时，采用的技术栈正是 **Flink + Kafka + Spark + Doris + Paimon + DolphinScheduler**（前端 + SpringBoot 承载统一操作面），其架构分工与“湖仓（Paimon/Hive）+ StarRocks”高度同构：设备侧高频测点与原始明细落湖（Paimon）沉淀并由 Spark/Flink 加工，面向业务看板与多维分析的汇总与热明细入 OLAP（Doris）服务高并发查询。具体数据体量与集群规模指标：【待你填写：瑞纳中台日增数据量、Doris/Paimon 节点规模与典型查询延迟】。

---

## 2. 核心概念与关系

### 2.1 数仓五层架构规范（ODS / DIM / DWD / DWS / ADS）

| 层级 | 中文定位 | 核心职责与加工规则 | 典型存储位置 | 保留周期（业界常见） | 增量/全量策略 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **ODS** | 贴源数据层 | 保持与 MES/EAP/STDF 原貌一致，仅做格式解析、补齐采集时间戳与批次号，严禁做业务口径裁剪 | 数据湖（Hive/Paimon/OSS） | 1~3 年（冷归档更久） | 流水增量 `di`/小时 `hi`；小表全量 `df` |
| **DIM** | 公共维度层 | 沉淀一致性维度（日期/工厂日、产品、工艺、设备腔体、BIN、缺陷码），统一代理键与 SCD2 拉链 | 数据湖 + StarRocks 同步一份 | 永久保留（含历史版本） | 全量 `df` 或拉链 `zip` |
| **DWD** | 明细事实层 | 清洗脏数据、统一编码/时区/工厂日、关联维度键、拆解复杂嵌套、打标重测/返工标记 | 数据湖为主；近 30~90 天热明细入 StarRocks | 1~3 年（热 30~90 天） | 事务增量 `di`/`hi`；状态快照 `df` |
| **DWS** | 轻度汇总层 | 按分析主题与实体（Lot/Wafer/Chamber/Product/Day）预聚合，沉淀可复用的公共指标宽表 | StarRocks 内表（湖表可留备份） | 1~3 年 | 按分区重算或流式增量 Upsert |
| **ADS** | 应用数据层 | 面向特定看板（良率日报、WIP 监控、OEE 报表）、API 与 AI 特征表的高度定制化输出 | StarRocks 内表 / 物化视图 | 90 天~2 年 | 按业务周期刷新（分钟/小时/T+1） |

#### 工程命名、分区与字段规范（SOP 基线）

1. **表命名规范**：
   - `ods_{源系统}_{原表或文件类型}_{刷新策略}`：如 `ods_mes_lot_hist_di`、`ods_cp_stdf_prr_di`
   - `dim_{主题域或pub}_{维度实体}_{df|zip}`：如 `dim_pub_fab_date_df`、`dim_eqp_chamber_zip`
   - `dwd_{主题域}_{业务过程}_{粒度}_{di|df|hi}`：如 `dwd_mfg_lot_track_step_di`、`dwd_test_cp_die_result_di`
   - `dws_{主题域}_{汇总实体}_{统计周期}_{di|df}`：如 `dws_yld_wafer_1d_di`、`dws_eqp_chamber_1h_hi`
   - `ads_{应用或部门}_{业务主题}_{粒度}_{di|df}`：如 `ads_ye_prime_yield_product_di`
   - 后缀约定：`di`（天增量）、`df`（天全量快照）、`hi`（小时增量）、`hf`（小时全量）、`rt`（实时流表）、`zip`（拉链表）。
2. **分区规范**：
   - 离线天表统一按工厂日 `fab_date`（`DATE` 或 `VARCHAR(8)` 如 `'20261203'`）分区；流表或高频小时快照按 `fab_date` + `fab_hour` 分区。
   - **严禁**按高基数字段（如 `lot_id`、`wafer_id`）建分区，避免元数据爆炸与小文件灾难。
3. **字段命名、类型与时区规范**：
   - 全小写蛇形命名（`snake_case`）；主键/外键以 `_id` 或 `_key` 结尾；布尔标记以 `is_` 开头（`TINYINT` 0/1）；时间字段区分事件时间（`event_time`）、业务入库时间（`src_update_time`）、数仓加工时间（`dw_load_time`）。
   - 良率、比例类指标统一使用 `DECIMAL(10, 6)` 或 `DOUBLE`（金额/财务核算严禁用浮点，良率统计需统一四舍五入展示口径，底层保留分子/分母原子值）。
   - **时区规范**：全仓统一采用工厂所在本地时区（如 `Asia/Shanghai`, UTC+8）；若涉及跨国多厂区，则底层存 UTC 时间戳 + `fab_timezone` + `local_fab_date`。

### 2.2 半导体制造七大主题域划分与关系图

```mermaid
flowchart TD
    D1["产品与工艺域 (Product & Process): 产品族/Part/Route/Step/Recipe/Mask"]
    D2["生产执行域 (Manufacturing): Lot/Wafer/过站 Track-In/Out/WIP/拆合批返工"]
    D3["设备域 (Equipment): 机台/Chamber/状态 E10/OEE/PM/FDC 传感"]
    D4["质量域 (Quality): SPC 管制/Inline 量测/WAT 电性/异常 Hold 与 MRB"]
    D5["测试域 (Test): CP 中测/FT 终测/STDF 参数/BIN 分布/Wafer Map"]
    D6["良率域 (Yield): Line Yield/CP Yield/Final Yield/缺陷杀伤率/归因分析"]
    D7["物料与计划域 (Material & Plan): 硅片/光刻胶/排产计划/投片目标/交期"]

    D1 --> D2
    D1 --> D4
    D1 --> D5
    D7 --> D2
    D2 --> D3
    D2 --> D4
    D2 --> D5
    D3 --> D6
    D4 --> D6
    D5 --> D6
```

### 2.3 企业总线矩阵（Bus Matrix：业务过程 × 一致性维度）

| 主题域 | 核心业务过程（事实表） | 工厂日/班次 | 产品 | 工艺(Route/Step) | 设备/腔体 | Lot | Wafer | BIN | 测试参数 | 缺陷分类 |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 生产执行 | Lot 过站（Track-In/Out） | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | - | - | - |
| 生产执行 | WIP 周期快照 | ✓ | ✓ | ✓ | ○ | ✓ | ✓ | - | - | - |
| 生产执行 | Lot 拆合批/返工事件 | ✓ | ✓ | ✓ | - | ✓ | ✓ | - | - | - |
| 设备 | 设备状态流转与 OEE | ✓ | - | ○ | ✓ | - | - | - | - | - |
| 质量 | Inline 缺陷检测（Klarf） | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | - | - | ✓ |
| 质量 | WAT 晶圆允收测试 | ✓ | ✓ | ✓ | ○ | ✓ | ✓ | - | ✓ | - |
| 测试 | CP Die 级测试（STDF） | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | - |
| 良率 | Wafer 良率与归因汇总 | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ○ | ✓ |
| 物料与计划 | 投片与产出达成 | ✓ | ✓ | - | - | ✓ | - | - | - | - |

> 注：`✓` 表示强关联维度，`○` 表示可选/按需关联，`-` 表示无直接业务关联。

---
## 3. 底层工作机制与设计哲学

### 3.1 一致性维度与缓慢变化维（SCD）设计

一致性维度（Conformed Dimension）是打破“各部门报表对不上账”的基石。半导体制造中必须统一维护以下 9 大核心维度：

| 维度表 | 核心层级与关键属性 | 变化频率 | SCD 策略 | 设计考量 |
| :--- | :--- | :--- | :--- | :--- |
| **日期/班次/工厂日维** (`dim_pub_fab_date_df`) | `fab_date`、自然日、班次（早/夜班）、周/月/季度、是否盘点日 | 静态预生成 | SCD0（固定） | **业界常见**晶圆厂按 **08:00 切日**（如 12月3日 08:00 ~ 12月4日 07:59:59 归属 `fab_date=2026-12-03`，早班 08:00-20:00、夜班 20:00-次日08:00；具体切日点按厂区实际制度配置） |
| **产品维** (`dim_prd_product_df`) | 产品族（DDR4/DDR5/LPDDR5）→ 制程节点 → Part/Product ID → 容量/封装规格 → Gross Die 数 | 低频变更 | SCD1 / SCD2 | `gross_die_per_wafer`（每片理论总 Die 数）变更会影响良率分母，建议对核心属性做 SCD2 |
| **工艺流程维** (`dim_prd_route_step_zip`) | Route ID → Route Version → Step Seq → Step ID → Stage（光刻/刻蚀/薄膜/注入）→ 标称 Cycle Time | 中频变更 | **必须 SCD2** | 工艺版本升级、增减 Step、调整 Stage 归属时，历史过站必须还原当时生效的工艺版本 |
| **设备/腔体维** (`dim_eqp_chamber_zip`) | Fab/Bay 区域 → 机型（Eqp Group/Model）→ 机台（Eqp ID）→ 腔体（Chamber ID）→ 所属模块/工程师 | 中频变更 | **必须 SCD2** | 机台改机、腔体更换工艺模块、调整所属 Bay/课别后，必须支持按历史归属追溯良率异常 |
| **Lot 维** (`dim_mfg_lot_df`) | Lot ID、Lot 类型（量产 Prod / 工程 Eng / 控片 Dummy）、优先级、客户/内部订单、源头母批 ID | 生命周期内变 | SCD1 + 累积快照 | 静态属性与当前最新状态放 `dim_mfg_lot_df`，历史流转交给过站事实表与族谱表 |
| **Wafer 维** (`dim_mfg_wafer_df`) | 物理唯一 `wafer_id`（激光刻号/OCR ID）、槽位 Slot、硅片供应商/衬底批次、初始母批 | 极低频 | SCD1 | 物理晶圆唯一标识，是穿透拆合批、串联前道与 CP 测试的核心物理锚点 |
| **BIN 维** (`dim_test_bin_df`) | Test Program → Hard BIN（物理分选桶）→ Soft BIN（细粒度失效模式）→ 是否 Pass（`is_pass`）→ BIN 分类（Good/Repairable/Fail） | 随程序版本变 | SCD2（按程序版本） | 不同测试程序版本下同一 Soft BIN 编码含义可能不同，必须用 `(test_prog_ver, soft_bin)` 联合键 |
| **测试参数维** (`dim_test_param_df`) | 参数 ID（Test Number）、参数名、物理单位、规格上下限（USL/LSL）、目标值、所属测试项组 | 随程序版本变 | SCD2（按程序版本） | 支撑 CP/WAT 超规判定与 SPC 均值/方差监控 |
| **缺陷分类维** (`dim_qual_defect_code_df`) | 检测站点 → 粗分类（Particle/Scratch/Pattern）→ 细分类（ADC 自动分类码 / 人工复判码）→ 杀伤权重 | 低频变更 | SCD1 / SCD2 | 统一不同检测机台（如 KLA 等光学/电镜设备）的缺陷编码字典 |

#### SCD1 / SCD2 / 拉链表的选型与工程实现

- **SCD1（直接覆盖）**：适用于纠错类属性（如拼写修正）或业务明确只看“最新口径”的辅助标签，实现最简单（StarRocks Primary Key 表直接 Upsert）。
- **SCD2 / 拉链表（保留历史切片）**：适用于工艺路线、机台腔体归属、产品规格等**影响历史归因**的维度。每条记录携带代理键 `sk_id`、业务主键、`eff_start_time`、`eff_end_time`（当前有效为 `9999-12-31 23:59:59`）、`is_current`。
  - **实现路径**：在数据湖（Paimon/Hive + Spark）按天/按变更事件生成拉链表：将当日变更集与昨日有效集做 Full Outer Join，发生变化的旧记录截断 `eff_end_time` 并置 `is_current=0`，插入新版本记录并置 `is_current=1`。
  - **事实表关联方式**：DWD 加工时用事实事件时间 `event_time BETWEEN dim.eff_start_time AND dim.eff_end_time` 关联出对应时间点的代理键 `sk_id` 固化落盘，后续下游查询直接等值 Join `sk_id`，彻底避免 Range Join 性能灾难。

### 3.2 四类事实表设计与半导体业务映射

1. **事务事实表（Transaction Fact）**：记录不可逆的离散业务事件，只追加不修改（Append-Only）。
   - **典型表**：Lot 过站（`dwd_mfg_lot_track_di`，粒度：一次 Track-In/Track-Out）、Inline 缺陷明细（粒度：一颗晶圆上的一个缺陷点）、CP Die 测试明细（粒度：一颗 Die 的一次测试）。
   - **度量特点**：多为可加度量（过站片数、缺陷数、加工耗时）。
2. **周期快照事实表（Periodic Snapshot Fact）**：按固定时间间隔（整点/每班/每日 08:00 切日点）对状态类实体“拍照片”。
   - **典型表**：WIP 小时/日快照（`dwd_mfg_wip_snapshot_hi`，粒度：每小时 × 每个在制 Lot × 当前 Step）、设备状态小时快照（粒度：每小时 × 每个 Chamber × E10 状态时长）。
   - **为何必须做周期快照**：在制品库存（WIP）属于**半可加度量**（跨机台/跨工序可加，跨时间不可加）。若每次查“上周三早班 08:00 某光刻区有多少 WIP”都从头重放几个月前的过站流水，计算开销极大且难以保证历史口径一致；周期快照将状态物化，查询只需单分区扫描。
3. **累积快照事实表（Accumulating Snapshot Fact）**：记录有明确起止边界的业务对象全生命周期，随流程推进不断**更新（Upsert）**各里程碑时间与耗时。
   - **典型表**：Lot 全生命周期表（`dwd_mfg_lot_lifecycle_df`，粒度：1 个 Lot 1 行），包含 `start_time`（投片）、`litho_key_time`（关键光刻）、`wat_time`（WAT 完成）、`cp_time`（CP 完成）、`ship_time`（出货/入库）及各阶段 Cycle Time。
   - **存储适配**：天然适配 **Paimon Primary Key** 或 **StarRocks Primary Key** 表进行高效局部列更新（Partial Update）。
4. **无事实事实表（Factless Fact）**：记录“实体间的合法关系或事件覆盖”，表中没有数值度量（或仅放恒为 1 的计数列）。
   - **典型场景**：① **机台-工艺配方资质认证矩阵**（哪些 Chamber 被允许跑某产品的某 Recipe，用于监控越权生产）；② **PM 计划覆盖表**（计划做保养但实际未触发工单的缺失分析）；③ **光罩（Mask/Reticle）与产品工序绑定表**。

### 3.3 Die 级大数据建模取舍与首测/重测/修复后结果建模

CP/FT 测试是半导体数仓数据量最爆炸的环节：假设单日产出数千片 Wafer、每片数千颗 Die、每颗 Die 包含数百至上千个电性测试项，日增参数记录可达**百亿至千亿级**（按厂区产能规模浮动）。

#### 1. 宽表 vs 纵表（EAV）vs 半结构化（JSON/MAP/ARRAY）对比与选型

| 方案 | 结构示例 | 优势 | 劣势与瓶颈 | 适用边界 |
| :--- | :--- | :--- | :--- | :--- |
| **纯宽表** | `die_id, p1, p2, ..., p1500` | 列式存储裁剪极快，聚合单列 CPU 效率最高 | 超过千列后元数据膨胀、Schema 随测试程序频繁加列导致 DDL 抖动、稀疏列空值多 | 适合抽取 Top 50~150 个**核心通用参数**做高频分析宽表 |
| **纯纵表（EAV）** | `(wafer_id, die_x, die_y, param_id, param_val)` | Schema 极其稳定，新增测试项零 DDL 改动 | 行数放大 1000 倍，主键与维度列冗余存储极大；跨参数相关性分析需大量自关联（Self-Join） | 适合湖层归档或极少数全参数扫描场景 |
| **半结构化（MAP / JSON / ARRAY）** | 核心标量列 + `param_map MAP<INT, DOUBLE>` 或 `JSON` | 兼顾 Schema 灵活性与行级紧凑性，避免行数膨胀千倍 | 直接对 MAP 内单个 Key 过滤聚合时，列裁剪效果不如独立标量列（需反序列化整列 MAP） | **业界主流混合方案**的核心组成部分 |

- **推荐的“核心标量宽列 + 半结构化扩展 + 湖仓冷明细”三段式混合方案**：
  1. **高频公共字段拉平为标量列**：`fab_date, lot_id, wafer_id, die_x, die_y, test_stage, test_seq, is_final, hard_bin, soft_bin, is_pass` + Top 30~50 个关键电性指标（如关键漏电流、阈值电压等）。
  2. **其余上千个稀疏/可变测试项收拢进 `MAP<VARCHAR, DOUBLE>` 或拆分为按测试组（Param Group）垂直分表**：StarRocks 3.x 支持 `MAP`/`STRUCT`/`JSON` 复杂类型，且数据湖 Parquet/Paimon 可按测试组做垂直切分，避免查询良率（只看 BIN）时扫描上千个参数列，实现极致**列裁剪**。
  3. **Wafer Map 专项存储**：展示整片晶圆良率分布图（Wafer Map）时，无需每次实时聚合数千行 Die 明细。在 DWS 层（Wafer 粒度）增加紧凑字段：例如将整片晶圆的 `(x, y) -> soft_bin` 序列化为压缩数组（`ARRAY<INT>` 按行列展开）或紧凑 JSON/Bitmap，单次点查 1 行即可渲染整张 Wafer Map，并发性能提升两个数量级。

#### 2. 首测 / 重测 / 修复后复测（First Pass / Retest / Post-Repair）建模

DRAM 芯片普遍带有冗余行列（Redundancy），CP 测试通常经历多轮：**CP1 首测 → 激光/电熔丝修复（Laser/eFuse Repair）→ CP2 修复后复测**，此外机台探针接触不良还会触发**重测（Retest）**。若直接 `COUNT(*)` 统计，一颗 Die 会被算成 2~4 颗。

- **标准建模字段设计**：
  - `test_stage`：测试阶段（`CP1`, `CP2_POST_REPAIR`, `FT1`, `FT2`）。
  - `test_seq`：同一 `(wafer_id, die_x, die_y, test_stage)` 下的测试序号（`1, 2, 3...`），按测试时间戳递增生成。
  - `is_first_pass`（`TINYINT`）：`test_seq = 1` 置为 `1`，用于计算**首测良率（Prime Yield）**，真实反映前道工艺水平。
  - `is_final`（`TINYINT`）：同一 Die 在该阶段/全流程的**最终有效结果**置为 `1`，用于计算**最终良率（Final Yield）**与**重测/修复挽回率（Recovery Rate）**。
- **工程落地注意**：由于重测文件可能跨天到达，DWD 层明细表必须保留全量测试轮次，并通过窗口函数（`ROW_NUMBER() OVER (PARTITION BY wafer_id, die_x, die_y, test_stage ORDER BY test_end_time DESC)`）在 T+1 批处理或 Paimon/StarRocks 主键更新流中刷新历史 `is_final` 状态。

### 3.4 Lot 族谱（Genealogy）建模与追溯机制

在晶圆厂，一个母批（Parent Lot，如 25 片）在流片过程中经常发生：
- **拆批（Split）**：发现 3 片异常，拆出子批 `Lot_A.1` 去工程验证或 Hold，其余 22 片继续流片。
- **合批（Merge）**：两个同产品同工艺小批次合并为一个大 Lot 提高机台装载率。
- **返工（Rework）**：光刻套刻偏差超标，退回清洗重做光刻，同一 Lot 多次经过同一 Step。

```mermaid
flowchart LR
    P["母批 Lot_001 (25片)"] -->|Split 22片| C1["子批 Lot_001.1 (22片)"]
    P -->|Split 3片| C2["子批 Lot_001.2 (3片 Hold)"]
    C1 -->|Rework 返工2次| C1R["Lot_001.1 (重走光刻 Step)"]
    C1R -->|Merge 合并| M1["合并批 Lot_009 (25片)"]
    O["其他批 Lot_008 (3片)"] -->|Merge 合并| M1
```

#### 三种核心建模与追溯机制对比

1. **父子关系边表（Adjacency List）**：`dwd_mfg_lot_genealogy_edge_df`，记录 `(parent_lot_id, child_lot_id, event_type, split_wafer_cnt, event_time)`。写入简单，但查全链路祖先/后代需要递归（SQL `WITH RECURSIVE`），深度大于 5 层或高并发查询时性能较差。
2. **预计算闭包表（Closure Table，推荐用于 Lot 级高速追溯）**：离线由 Spark/GraphFrames 或迭代 SQL 预先展开所有可达路径，存储 `(ancestor_lot_id, descendant_lot_id, path_depth, root_lot_id, share_ratio)`。查询“某异常母批影响了哪些下游成品批”或“某低良率成品批追溯所有上游母批”时，**单次索引等值查询即可毫秒返回**，彻底消除运行时递归。
3. **Wafer 履历宽表（以物理 `wafer_id` 为锚点，最彻底的防重算设计）**：Lot 只是逻辑容器，物理晶圆 `wafer_id` 永不分裂。只要 MES/EAP 采集完整，在 DWD 层将每次过站展开到 **Wafer 粒度**（`(wafer_id, step_seq, rework_cnt)`），无论 Lot 拆合多少次，按 `COUNT(DISTINCT wafer_id)` 统计投片、产出、良率天然**零重复计数**，且可以直接沿着 `wafer_id` 串联起前道 300 道工序机台腔体与最终 CP 良率，做机台共性归因（Commonality Analysis）。

---
## 4. 高频复杂业务场景实操与落地

### 4.1 核心表 StarRocks DDL 草图（7 张关键模型）

> [!WARNING] 待核实：以下 DDL 基于 StarRocks 3.3+/3.5 通用语法编写（如 `PRIMARY KEY`、`DUPLICATE KEY`、`ORDER BY`、`colocate_with`、动态分区属性等），部分具体属性名称与默认值（如动态分区前缀、自动分桶 `BUCKETS` 策略、`MAP` 类型索引支持边界）在落地前须按实际部署的 StarRocks 具体小版本官方文档核实。

#### 表 1：设备-腔体拉链维表（`dim_eqp_chamber_zip`，SCD2）
- **粒度**：1 个机台腔体的 1 个历史版本；**存储位置**：数据湖 + StarRocks 同步全量（支持高并发关联）。
```sql
CREATE TABLE dim_eqp_chamber_zip (
    chamber_sk        BIGINT       NOT NULL COMMENT '代理键(全局唯一，供事实表关联)',
    eqp_id            VARCHAR(64)  NOT NULL COMMENT '机台编号',
    chamber_id        VARCHAR(64)  NOT NULL COMMENT '腔体编号',
    eqp_group         VARCHAR(64)           COMMENT '机台组/机型',
    bay_code          VARCHAR(32)           COMMENT '所在厂区Bay',
    process_module    VARCHAR(32)           COMMENT '归属工艺模块(Litho/Etch/ThinFilm)',
    eff_start_time    DATETIME     NOT NULL COMMENT '版本生效时间',
    eff_end_time      DATETIME     NOT NULL COMMENT '版本失效时间(当前为9999-12-31 23:59:59)',
    is_current        TINYINT      NOT NULL COMMENT '是否当前有效: 1是 0否',
    dw_load_time      DATETIME              COMMENT '数仓更新时间'
)
PRIMARY KEY (chamber_sk)
DISTRIBUTED BY HASH(chamber_sk) BUCKETS 8
ORDER BY (eqp_id, chamber_id, is_current, eff_start_time)
PROPERTIES ("replication_num" = "3");
```

#### 表 2：Lot 过站事务事实表（`dwd_mfg_lot_track_di`，事务事实）
- **粒度**：1 个 Lot 在 1 道 Step 的 1 次 Track-Out 过站事件；**存储位置**：数据湖全量保留 + StarRocks 保留近 90 天热数据。
```sql
CREATE TABLE dwd_mfg_lot_track_di (
    fab_date          DATE         NOT NULL COMMENT '工厂日(业界常见08:00切日)',
    lot_id            VARCHAR(64)  NOT NULL COMMENT '批次号',
    step_seq          INT          NOT NULL COMMENT '工序序号',
    track_out_time    DATETIME     NOT NULL COMMENT '出站时间',
    track_in_time     DATETIME              COMMENT '进站时间',
    product_id        VARCHAR(64)           COMMENT '产品ID',
    route_sk          BIGINT                COMMENT '工艺路线版本代理键(SCD2)',
    chamber_sk        BIGINT                COMMENT '机台腔体版本代理键(SCD2)',
    rework_cnt        SMALLINT              COMMENT '返工次数(0=正常首过)',
    wafer_in_cnt      INT                   COMMENT '进站晶圆片数',
    wafer_out_cnt     INT                   COMMENT '出站晶圆片数',
    scrap_wafer_cnt   INT                   COMMENT '本站报废片数',
    proc_duration_sec INT                   COMMENT '机台加工耗时(秒)',
    queue_duration_sec INT                  COMMENT '进站前排队耗时(秒)'
)
DUPLICATE KEY (fab_date, lot_id, step_seq, track_out_time)
PARTITION BY RANGE(fab_date) ()
DISTRIBUTED BY HASH(lot_id) BUCKETS 32
PROPERTIES (
    "replication_num" = "3",
    "colocate_with" = "cg_lot_mfg",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-90",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p"
);
```

#### 表 3：WIP 小时周期快照事实表（`dwd_mfg_wip_snapshot_hi`，周期快照）
- **粒度**：每个整点快照时刻 × 每个在制 Lot；**存储位置**：StarRocks（保留 180 天，更早归档至数据湖）。
```sql
CREATE TABLE dwd_mfg_wip_snapshot_hi (
    fab_date          DATE         NOT NULL COMMENT '工厂日',
    snapshot_hour     TINYINT      NOT NULL COMMENT '快照小时(0-23)',
    product_id        VARCHAR(64)  NOT NULL COMMENT '产品ID',
    stage_code        VARCHAR(32)  NOT NULL COMMENT '工艺大站(Stage)',
    lot_id            VARCHAR(64)  NOT NULL COMMENT '在制Lot ID',
    step_id           VARCHAR(64)           COMMENT '当前所在Step',
    lot_status        VARCHAR(16)           COMMENT 'RUN/WAIT/HOLD/BANK',
    hold_reason_code  VARCHAR(32)           COMMENT 'Hold原因码',
    wip_wafer_cnt     INT                   COMMENT '在制晶圆片数(半可加度量)',
    stay_hours        DECIMAL(10,2)         COMMENT '当前站点滞留时长(小时)'
)
DUPLICATE KEY (fab_date, snapshot_hour, product_id, stage_code)
PARTITION BY RANGE(fab_date) ()
DISTRIBUTED BY HASH(lot_id) BUCKETS 16
PROPERTIES ("replication_num" = "3");
```

#### 表 4：Lot 全生命周期累积快照表（`dwd_mfg_lot_lifecycle_df`，累积快照）
- **粒度**：1 个 Lot 1 行，随生产推进不断 Upsert 更新；**存储位置**：Paimon 湖表 + StarRocks Primary Key 内表。
```sql
CREATE TABLE dwd_mfg_lot_lifecycle_df (
    lot_id            VARCHAR(64)  NOT NULL COMMENT '批次号(主键)',
    root_lot_id       VARCHAR(64)           COMMENT '源头母批ID',
    product_id        VARCHAR(64)           COMMENT '产品ID',
    lot_type          VARCHAR(16)           COMMENT 'PROD/ENG/DUMMY',
    start_fab_date    DATE                  COMMENT '投片工厂日',
    start_time        DATETIME              COMMENT '投片时间',
    first_litho_time  DATETIME              COMMENT '首层光刻完成时间',
    wat_finish_time   DATETIME              COMMENT 'WAT完成时间',
    cp_finish_time    DATETIME              COMMENT 'CP测试完成时间',
    ship_time         DATETIME              COMMENT '完工入库时间',
    start_wafer_cnt   INT                   COMMENT '投片片数',
    out_wafer_cnt     INT                   COMMENT '完工片数',
    total_ct_days     DECIMAL(10,2)         COMMENT '总周期时间(天)',
    current_status    VARCHAR(16)           COMMENT 'ACTIVE/FINISHED/SCRAPPED',
    dw_update_time    DATETIME              COMMENT '最近更新时间'
)
PRIMARY KEY (lot_id)
DISTRIBUTED BY HASH(lot_id) BUCKETS 32
ORDER BY (start_fab_date, product_id, current_status, lot_id)
PROPERTIES (
    "replication_num" = "3",
    "colocate_with" = "cg_lot_mfg"
);
```

#### 表 5：CP Die 级测试明细事实表（`dwd_test_cp_die_result_di`，事务事实 + 半结构化混合）
- **粒度**：1 颗 Die 的 1 次测试记录（支持首测/重测/修复后复测）；**存储位置**：数据湖保留全量（3年+），StarRocks 仅保留近 15~30 天热数据供深度下钻。
```sql
CREATE TABLE dwd_test_cp_die_result_di (
    fab_date          DATE         NOT NULL COMMENT '测试完成工厂日',
    product_id        VARCHAR(64)  NOT NULL COMMENT '产品ID',
    wafer_id          VARCHAR(64)  NOT NULL COMMENT '物理晶圆唯一码',
    die_x             SMALLINT     NOT NULL COMMENT 'Die X坐标',
    die_y             SMALLINT     NOT NULL COMMENT 'Die Y坐标',
    test_stage        VARCHAR(16)  NOT NULL COMMENT 'CP1/CP2_REPAIR/FT1',
    test_seq          TINYINT      NOT NULL COMMENT '同一Die同阶段测试序号(1,2,3...)',
    lot_id            VARCHAR(64)           COMMENT '测试时所属Lot',
    tester_id         VARCHAR(64)           COMMENT '测试机台ID',
    test_prog_ver     VARCHAR(64)           COMMENT '测试程序版本',
    hard_bin          SMALLINT              COMMENT 'Hard BIN编码',
    soft_bin          SMALLINT              COMMENT 'Soft BIN编码',
    is_pass           TINYINT               COMMENT '1=Pass 0=Fail',
    is_first_pass     TINYINT               COMMENT '1=首测(算Prime Yield)',
    is_final          TINYINT               COMMENT '1=最终有效结果(算Final Yield)',
    idd_leakage_ua    DOUBLE                COMMENT '高频核心标量列: 漏电流',
    vth_mv            DOUBLE                COMMENT '高频核心标量列: 阈值电压',
    ext_params        MAP<VARCHAR(32), DOUBLE> COMMENT '其余稀疏测试项集合(避免千列宽表膨胀)',
    test_end_time     DATETIME              COMMENT '测试结束时间'
)
DUPLICATE KEY (fab_date, product_id, wafer_id, die_x, die_y)
PARTITION BY RANGE(fab_date) ()
DISTRIBUTED BY HASH(wafer_id) BUCKETS 64
PROPERTIES (
    "replication_num" = "3",
    "colocate_with" = "cg_wafer_test"
);
```

#### 表 6：Lot 族谱预计算闭包表（`dwd_mfg_lot_genealogy_closure_df`）
- **粒度**：任意一对存在血缘可达关系的 `(ancestor_lot_id, descendant_lot_id)`；**存储位置**：StarRocks Primary Key 表（支持毫秒级正反向追溯）。
```sql
CREATE TABLE dwd_mfg_lot_genealogy_closure_df (
    ancestor_lot_id   VARCHAR(64)  NOT NULL COMMENT '祖先Lot ID',
    descendant_lot_id VARCHAR(64)  NOT NULL COMMENT '后代Lot ID',
    path_depth        SMALLINT     NOT NULL COMMENT '血缘深度(0=自身,1=直接父子)',
    root_lot_id       VARCHAR(64)           COMMENT '最顶层母批ID',
    relation_path     VARCHAR(512)          COMMENT '血缘链路类型(如SPLIT->REWORK->MERGE)',
    shared_wafer_cnt  INT                   COMMENT '两者共同承载的物理晶圆片数',
    dw_update_time    DATETIME              COMMENT '闭包重算时间'
)
PRIMARY KEY (ancestor_lot_id, descendant_lot_id)
DISTRIBUTED BY HASH(ancestor_lot_id) BUCKETS 16
ORDER BY (ancestor_lot_id, path_depth, descendant_lot_id)
PROPERTIES ("replication_num" = "3");
```

#### 表 7：Wafer 级良率与 Wafer Map 汇总表（`dws_yld_wafer_summary_di`，DWS 公共宽表）
- **粒度**：1 片 Wafer 在 1 个测试阶段的汇总（供良率大屏、趋势监控、Wafer Map 点查高并发读取）；**存储位置**：StarRocks 内表（长期保留 2~3 年）。
```sql
CREATE TABLE dws_yld_wafer_summary_di (
    fab_date          DATE         NOT NULL COMMENT 'CP完成工厂日',
    product_id        VARCHAR(64)  NOT NULL COMMENT '产品ID',
    lot_id            VARCHAR(64)  NOT NULL COMMENT '批次号',
    wafer_id          VARCHAR(64)  NOT NULL COMMENT '物理晶圆唯一码',
    test_stage        VARCHAR(16)  NOT NULL COMMENT 'CP1/CP2_REPAIR',
    gross_die_cnt     INT                   COMMENT '理论总Die数(来自产品维SCD2)',
    tested_die_cnt    INT                   COMMENT '实际实测去重Die数',
    prime_pass_cnt    INT                   COMMENT '首测Pass Die数(is_first_pass=1)',
    final_pass_cnt    INT                   COMMENT '最终Pass Die数(is_final=1)',
    repaired_pass_cnt INT                   COMMENT '修复挽回Pass Die数',
    top_fail_bin      SMALLINT              COMMENT '头号失效Soft BIN',
    wafer_map_bins    ARRAY<SMALLINT>       COMMENT '按固定行列序展开的Wafer Map压缩数组',
    key_litho_chamber VARCHAR(64)           COMMENT '关键光刻层经过腔体(用于共性归因)'
)
DUPLICATE KEY (fab_date, product_id, lot_id, wafer_id)
PARTITION BY RANGE(fab_date) ()
DISTRIBUTED BY HASH(wafer_id) BUCKETS 16
PROPERTIES (
    "replication_num" = "3",
    "colocate_with" = "cg_wafer_test"
);
```

---
### 4.2 指标体系建设与统一数据服务层

#### 1. 指标三层体系与口径评审流程
- **原子指标（Atomic Metric）**：不可再分的业务度量，如 `final_pass_die_cnt`（最终良品 Die 数）、`gross_die_cnt`（理论总 Die 数）、`wafer_out_cnt`（完工晶圆片数）。**铁律：原子指标必须绑定唯一 DWD/DWS 来源表与统计粒度。**
- **派生指标（Derived Metric）**：`原子指标 + 时间周期 + 修饰词`，如“最近 7 个工厂日 · 量产 Lot（PROD）· 某 DDR5 产品的最终良品 Die 数”。
- **衍生/复合指标（Compound Metric）**：由多个原子/派生指标经比率、环比、同比等公式合成，如 `Final Yield = SUM(final_pass_die_cnt) / SUM(gross_die_cnt)`。**底层严禁预存“平均良率”再做二次平均**，必须保留分子分母原子值支持任意维度动态上卷（Roll-up）。
- **指标字典与四方口径评审流程**：`业务提出需求 → 数仓抽象原子/修饰词 → 工艺(PIE)/良率(YE)/生管(PC)/质量(QA)四方会签（明确是否剔除工程片/控片、是否按工厂日、分母用 Gross Die 还是 Tested Die） → 录入元数据指标中心固化 SQL 与血缘 → 上线前双跑核账（误差=0 或在约定容差内）`。

#### 2. 良率、产能、缺陷三类核心指标口径定义表（12 项）

| 类别 | 指标名称 | 计算口径（业界常见定义） | 关键防坑点（口径边界） |
| :--- | :--- | :--- | :--- |
| **良率** | **Line Yield（线良率）** | `完工出站片数 / 投片片数`（按物理 `wafer_id` 去重） | 需明确是否剔除工程片（ENG）与控片（Dummy）；拆合批不能重复算投片 |
| **良率** | **Prime Yield（首测良率）** | `SUM(is_first_pass=1 AND is_pass=1) / SUM(gross_die_cnt)` | 必须取 `test_seq=1`，严禁混入重测和修复后结果 |
| **良率** | **Final Yield（最终良率）** | `SUM(is_final=1 AND is_pass=1) / SUM(gross_die_cnt)` | 分子分母需明确用 `gross_die_cnt`（业界常见）还是 `tested_die_cnt`（部分工程分析用） |
| **良率** | **Retest / Repair Recovery（重测/修复挽回率）** | `(final_pass_cnt - prime_pass_cnt) / gross_die_cnt` | 区分探针重测挽回（测机问题）与冗余熔丝修复挽回（工艺容错） |
| **良率** | **Overall Yield（综合良率）** | `Line Yield × CP Final Yield × FT Final Yield` | 跨阶段合成时需对齐 Lot/Wafer 批次窗口，避免不同步周期错配 |
| **产能** | **Wafer Starts（投片量）** | 指定工厂日内新投产的量产 Wafer 去重片数 | 按 MES 投片确认时间归属 `fab_date`，剔除补片/重投重复计数 |
| **产能** | **Wafer Out（完工产出）** | 指定工厂日内完成最终入库/出货工序的 Wafer 片数 | 与生管月结封账口径保持一致 |
| **产能** | **WIP（在制品量）** | 某快照时刻在制状态（RUN/WAIT/HOLD）的 Wafer 片数 | **半可加度量**：时间维度求日均/月末值，严禁跨天 `SUM` |
| **产能** | **Cycle Time & X-Factor（周期与倍率）** | `实际总耗时 / 理论纯加工耗时（Raw Process Time）` | 剔除人工长期 Bank 封存时间与否必须在指标字典写明 |
| **产能** | **OEE（设备综合效率）** | `时间稼动率 × 性能稼动率 × 良品率`（基于 SEMI E10 状态） | 计划保养（PM）与工程实验（ENG）时长是否计入分母需与设备部对齐 |
| **缺陷** | **Defect Density（缺陷密度, D0）** | `有效缺陷总数 / 晶圆检测有效面积 (defects/cm²)` | 需剔除晶圆边缘排除区（Edge Exclusion）与伪缺陷（False Defect） |
| **缺陷** | **Kill Ratio（缺陷杀伤率）** | `与缺陷坐标重叠且最终 Fail 的 Die 数 / 与缺陷重叠的总 Die 数` | 需将 Inline Klarf 缺陷坐标与 CP Wafer Map 坐标统一坐标系对齐 |

#### 3. 统一数据服务层：支撑 BI、自助分析与 AI 应用
- **统一语义与指标 API 层**：对外屏蔽底层 StarRocks/湖表物理结构，通过统一数据服务网关（OneService / SpringBoot API + 语义层）提供认证、限流、缓存与统一口径输出，确保 BI 看板、大屏、移动端与邮件推送取自同一份 DWS/ADS 口径。
- **工程自助分析（YMS/多维下钻）**：StarRocks 对高频良率/缺陷宽表构建异步物化视图（Async MV）与 Colocate Join，支持 YE/PIE 工程师按产品、腔体、工艺版本、Soft BIN 毫秒级联动切片。
- **AI 与大模型应用底座**：
  - **传统 ML/DL 特征库**：DWS 层直接输出 Wafer 级机台履历特征、FDC 统计特征与缺陷空间分布特征，供良率异常归因（Commonality Analysis）与缺陷自动分类（ADC）模型训练/推理。
  - **大模型 Text2SQL / RAG 底座**：将**指标字典、维度编码字典、表血缘与口径说明**作为结构化知识灌入 RAG 向量库；大模型生成 SQL 时强制约束只查询经治理的 DWS/ADS 视图与统一指标 API，防止直接盲查 ODS/DWD 算错工厂日、重测去重与拆合批。

### 4.3 半导体数仓 0→1 落地路线与常见失败模式

#### 分阶段 0→1 落地路线（务实节奏）
1. **阶段一（0~3 个月）：规范先行 + 跑通核心链路**
   - 确立分层/命名/工厂日/时区规范；搭建“湖仓 + StarRocks + 调度”底座；优先打通 **MES 过站/WIP** 与 **CP 良率** 两条最高价值链路，上线首批 10~15 个核心指标，替代手工 Excel 晨会报表。
2. **阶段二（3~6 个月）：维度治理 + 全链路串联**
   - 补齐 SCD2 工艺/腔体拉链表、Lot 族谱闭包表与 Wafer 履历宽表；接入 WAT、Inline Defect（Klarf）与设备 E10 状态，支持跨工序良率归因与 OEE 分析；上线 DQC 数据质量强门禁。
3. **阶段三（6~12 个月）：性能优化 + 统一服务与 AI 赋能**
   - 推进 StarRocks 深度治理（Colocate、物化视图、冷热分层、Catalog 湖仓联邦）；建设统一指标服务层与自助分析；向良率归因算法、Text2SQL/智能问数输出高质量特征与语义知识。

#### 常见五大失败模式（反模式警示）
1. **“烟囱式快速出数”失控**：初期为赶报表直接从 ODS 写大 SQL 堆砌 ADS，无 DWD/DWS 沉淀，半年后上千张报表互相依赖、改一个口径牵一发动全身。
2. **把 StarRocks 当全量数据湖用**：把几年历史 STDF 全量 Die 参数和 FDC 原始高频数据无差别灌入 StarRocks，导致存储成本飙升、Compaction 风暴拖垮白天核心看板。
3. **忽视业务特殊语义直接套用互联网模型**：按自然日 00:00 切日、未建 SCD2 拉链、未处理 CP 重测与拆合批，导致业务方对数仓失去信任（“数仓算出来的良率和 MES/YMS 对不上”）。
4. **先建全量宏大底座，迟迟不交付业务价值**：闭门造车 6 个月做平台不接核心业务场景，失去管理层与工艺部门支持。
5. **只管开发不管质量与运维**：缺少 DQC 对账、迟到数据重刷机制和资源隔离，一次大查询或文件延迟就能导致早会大屏开天窗。

> [!NOTE] 案例性质说明：跨行业 0→1 落地方法论迁移（基于 `PROFILE_FACTS.md` 已确认事实）。
> 我在瑞纳智能带领 5~10 人团队从 0 到 1 打造供暖行业数据中台产品，并作为太原数据中台项目总体负责人完成正式验收。虽然供暖硬件与半导体 Fab 业务域不同，但**“设备高频采集 + 批流混合加工（Flink/Spark/Paimon）+ OLAP 高并发服务（Doris）+ 统一口径治理与业务验收”**的 0→1 工程落地节奏高度一致。具体项目交付周期与团队分工细节：【待你填写：瑞纳中台各阶段里程碑耗时、核心表规模与验收对账方式】。

---
## 5. 生产异常故障深度排查与根因分析

> [!NOTE] 案例性质说明：本节所述 5 类半导体数仓建模与口径事故均为基于晶圆厂数据平台共性规律构建的“教学推演案例”，用于系统演练根因定位与架构止血方案，不代表个人过往真实任职经历。

### 5.1 建模类数据准确性事故排查决策树

```mermaid
flowchart TD
    Alert["业务告警: 报表数值异常 / 历史数据漂移 / 跨部门对不上账"] --> Step1["第1步: 锁定异常范围 (单日异常 vs 历史多日同步漂移)"]
    Step1 --> Branch{"异常特征判定"}
    Branch -->|"历史多日口径被改写"| CheckSCD["核查维表变更与关联键: 是否误用 SCD1 覆盖或直接 Join 最新维表"]
    Branch -->|"当日指标翻倍/偏高"| CheckDup["核查粒度与去重标记: 拆合批 Lot 重复 / CP 重测未过滤 is_final"]
    Branch -->|"单日边界对不上 MES"| CheckDate["核查时间切日与时区: 08:00 工厂日 vs 00:00 自然日 / UTC 偏移"]
    Branch -->|"当日偏低次日恢复"| CheckLate["核查数据完整度与延迟: 测试机 STDF/MES 迟到数据 vs 快照截断窗口"]
```

### 5.2 五大高频建模事故实战复盘

#### 事故一：维度未拉链（SCD1 覆盖）导致历史良率归因被改写
- **现象**：周三早会发现，上周某光刻机台腔体 `ETCH-01-CH2` 的历史良率报表突然凭空消失了一半记录，而另一工艺模块的良率曲线被拉低，引发工艺工程师误判。
- **根因分析**：机台工程师在周二将 `ETCH-01-CH2` 改机调整到了新的工艺模块（`process_module` 变更）。数仓 `dim_eqp_chamber` 采用 SCD1 直接覆盖更新，且 DWS/ADS 报表实时按自然键 `(eqp_id, chamber_id)` 关联维表，导致过去数月的历史过站全部被“穿越”归属到新模块。
- **止血与根治**：
  1. 立即从湖层历史快照还原该腔体变更前的维表切片，回刷受影响分区；
  2. 将 `dim_eqp_chamber` 与 `dim_prd_route_step` 强制升级为 **SCD2 拉链表**，DWD 落盘时按 `event_time` 固化代理键 `chamber_sk`，下游禁止直接用自然键 Join 最新维表。

#### 事故二：拆批/合批未做 Wafer 物理锚定，导致投片/产出与良率重复计数
- **现象**：某产品线月度投片统计比生管 MES 台账多出 12%，同期 Line Yield 异常偏低。
- **根因分析**：某母批（25 片）在光刻站发生 3 次拆批（Split）后又与另一批次合批（Merge）。数仓按 `lot_id` 汇总 `start_wafer_cnt`，把母批 25 片和拆出的子批片数全部累加，造成同一片物理晶圆被统计 2~3 次。
- **止血与根治**：
  1. 投片、产出、良率等物理数量指标，**强制下钻到物理 `wafer_id` 去重统计**（`COUNT(DISTINCT wafer_id)`）；
  2. 建设 `dwd_mfg_lot_genealogy_closure_df` 族谱闭包表，明确标记母批初始投片事件（`is_initial_start=1`），拆合批生成的子批严禁计入新投片。

#### 事故三：CP 重测与修复后复测未隔离，导致 Die 总数翻倍、良率失真
- **现象**：某新产品导入（NPI）阶段，良率看板中 Final Yield 突然跌破 50%，或单片 Wafer 的 Pass Die 数竟然超过了理论 `gross_die_cnt`。
- **根因分析**：新测试机台探针卡接触不稳定，触发大量二次重测（Retest），且 DRAM 经过激光修复后又跑了一轮 CP2。上游 STDF 解析脚本仅按文件追加写入 `dwd_test_cp_die_result_di`，下游聚合 SQL 未加 `WHERE is_final = 1` 过滤，导致同一 `(wafer_id, die_x, die_y)` 的多条记录全部参与 `SUM`。
- **止血与根治**：
  1. DWD 层强制增加 `test_stage`、`test_seq`、`is_first_pass`、`is_final` 四个标准字段，并在 DQC 门禁中增加强规则：`tested_die_cnt <= gross_die_cnt` 与 `final_pass_cnt <= gross_die_cnt`；
  2. 对外发布的 DWS/ADS 视图默认内置 `is_final = 1`（Final Yield）或 `is_first_pass = 1`（Prime Yield）逻辑，禁止前端 BI 直接裸查原始 STDF 明细表。

#### 事故四：工厂日（08:00 切日）与自然日（00:00 切日）混用，导致跨班次对账失败
- **现象**：生管部门的 MES 产出日报与数仓看板每天都有 5%~15% 的波浪形差异（今天多、明天少，但按周合计基本一致）。
- **根因分析**：MES 业务系统按工厂日（08:00 切日）统计产出，而数仓 Flink 实时链路中某开发人员直接用 `DATE(track_out_time)` 按自然日 00:00 切分分区，导致每天 00:00~07:59 夜班产出被错归到次日。
- **止血与根治**：
  1. 封装全局统一的日期 UDF/公共维表关联逻辑：`fab_date = DATE(DATE_SUB(event_time, INTERVAL 8 HOUR))`（按厂区实际切日点配置），并在 SQL 审核门禁中禁止对业务时间裸调 `DATE()` / `TO_DATE()`；
  2. 在 DWD 表中同时保留 `event_time`（精确秒）、`natural_date` 与 `fab_date`，所有工厂报表强制按 `fab_date` 分区与聚合。

#### 事故五：迟到数据（Late Arriving Data）导致 WIP 快照与 T+1 日报不准
- **现象**：每天上午 08:30 晨会看的昨日 CP 良率日报，到中午 12:00 再查时数字变了；某些整点 WIP 快照出现“幽灵在制品”。
- **根因分析**：测试机台在夜班网络抖动或大文件上传积压，导致部分凌晨 06:00 测完的 STDF 文件直到上午 09:30 才落盘对象存储；而 T+1 批处理任务在 08:15 就已跑完昨日分区，漏掉了这批迟到文件。
- **止血与根治**：
  1. **引入“滚动重算窗口（Rolling Backfill）”**：T+1 离线任务默认重算 `[T-2, T-1]` 最近 2~3 个工厂日分区（或按文件到达水印触发增量回刷），吸收常见迟到数据；
  2. **接入完成度门禁与数据版本标记**：对关键报表展示“数据完整度（如已到文件数/MES 完测 Lot 数）”与“预估版/封账版”标签；迟到超过窗口的数据触发告警并走人工审批回刷，防止月结封账数据被静默篡改。

---

## 6. 技术选型对比、架构演进与成本ROI

### 6.1 关键建模与架构选型对比矩阵

| 决策点 | 方案 A（推荐主流） | 方案 B | 方案 C | 选型结论与权衡 |
| :--- | :--- | :--- | :--- | :--- |
| **整体存储分工** | **湖仓（Hive/Paimon/Iceberg）+ StarRocks** | 全量数据进 StarRocks 内表 | 纯 Hive + Spark/Presto | 推荐 A：冷明细与海量 STDF 留湖控成本，热汇总与多维分析进 StarRocks 保并发；兼顾 External Catalog 联邦直查 |
| **Die 测试参数建模** | **核心标量列 + MAP/垂直分表混合** | 千列大宽表 | 纯纵表（EAV） | 推荐 A：热点参数享受极致列裁剪，冷门/新增测试项进 MAP 避免频繁加列 DDL 与行数千倍膨胀 |
| **Lot 族谱追溯** | **预计算闭包表 + Wafer 履历宽表** | 仅存边表 + 运行时 `WITH RECURSIVE` | 仅靠 MES 实时接口查询 | 推荐 A：闭包表把深度递归转为毫秒点查，Wafer 履历表从根源杜绝拆合批重复计数 |
| **SCD2 历史还原** | **DWD 固化代理键 `sk_id`** | 查询时按时间区间 Range Join 拉链表 | SCD1 直接覆盖 | 推荐 A：DWD 加工时一次性付出 Range Join 成本，换取下游上千次报表查询的极速等值 Join |

### 6.2 架构演进路径与成本 ROI 分析

- **存储成本 ROI（冷热分层）**：半导体数据具备极强的“热冷衰减特征”——近 30~90 天的数据承载了 90% 以上的工程排查与看板查询，90 天以上主要用于质量审计与长周期良率趋势对比。通过将 StarRocks 内表严格控制在热周期（动态分区自动淘汰）+ 数据湖（对象存储/HDFS + ZSTD 列存压缩）承担全量历史，存储硬件总体投入通常可比“全量 SSD OLAP 集群”降低 60%~75%（具体比例随压缩比与副本策略浮动）。
- **计算与运维 ROI（存算分离与统一元数据）**：StarRocks 3.x 支持存算分离（Shared-Data）架构与湖仓 Catalog 联邦，结合 Paimon/Iceberg 统一湖格式，可避免同一份数据在离线数仓和实时 OLAP 间维护多套复杂同步链路，降低 5~10 人中小型数仓团队的日常值班与排障人力成本。

---

## 7. 技术经理与架构师实战管控（SOP与规范）

### 7.1 数仓建模评审与上线门禁（硬管控）

1. **三不准架构红线**：
   - **严禁跨层乱引用**：ADS/DWS 禁止跳过 DWD 直接裸查 ODS（除非经审批的极速临时排障视图，且设 7 天自动下线 TTL）；
   - **严禁无粒度说明建表**：每张表上线评审必须明确写入注释：`业务粒度 + 唯一键 + 切日口径 + SCD 策略 + 保留周期`；
   - **严禁无 DQC 校验上线**：核心良率/产能/WIP 表必须绑定自动化数据质量校验（主键唯一性、行数波动阈值、分子≤分母、`fab_date` 分区完整度），强规则失败自动阻断下游看板刷新并触发告警，宁可延迟 10 分钟也不发错误数据。
2. **评审卡点（Modeling Review）**：所有新增主题域表、维表 SCD 变更、指标口径修改，必须经过数仓架构师 PR/评审单签字，重点审查分桶键倾斜风险、Colocate 对齐与 `is_final` 去重逻辑。

### 7.2 跨部门指标口径治理与变更 SOP

- **建立“指标口径评审会”机制**：数仓团队不做业务口径的“裁判员”，而是做“标准化记录者与裁决推动者”。当工艺（YE）与生管（PC）对“良率分母是否含工程片”产生分歧时，推动四方会签：要么统一为一个公司级标准指标（如 `Final Yield - Mass Prod`），要么拆分为明确带修饰词的两个派生指标（`Final Yield - All` vs `Final Yield - Prod`），彻底消除“同名不同义”。
- **变更影响血缘评估与月结封账**：修改底层 DWD 逻辑前，必须通过元数据血缘拉出所有下游受影响报表与 API 清单，提前 3 天通知业务方并行核账；涉及财务/KPI 考核的月度产能与良率表实行**次月固定日封账（Snapshot Freeze）**，后续迟到补数仅记入调整表，不直接覆写已封账历史数字。

### 7.3 个人管理与中台经验向半导体数仓的迁移（面试表达框架）

> [!NOTE] 案例性质说明：以下仅基于 `PROFILE_FACTS.md` 已确认事实（瑞纳智能 5~10 人团队管理、从 0→1 数据中台产品化与太原项目正式验收、Flink/Kafka/Spark/Doris/Paimon/DolphinScheduler 技术栈），具体未确认量化指标留空供个人补充。

- **技术底座同构迁移**：在瑞纳智能主导构建的 `Kafka + Flink + Spark + Paimon + Doris + DolphinScheduler` 中台，与长鑫存储的 `Kafka + Flink + Spark + Hive/Paimon + StarRocks + DolphinScheduler` 属于同一代湖仓一体架构；Doris 到 StarRocks 在核心分布式列存原理、分区/分桶/Colocate/物化视图治理上具备高度可迁移性。
- **工程管控与跨团队对齐迁移**：在瑞纳智能负责太原数据中台项目从 0→1 交付验收的实践中，沉淀了完整的建模规范、数据质量核账机制与跨业务部门需求收敛 SOP（具体核账标准与团队协作案例：【待你填写：瑞纳太原项目中解决多方口径分歧或保障验收稳定性的 1 个真实案例】），这套方法论可以直接复用到晶圆厂 PIE/YE/PC/设备部多方协同的数仓治理中。

---
## 8. 互联网大厂高频面试真题库

以下 8 道高频题围绕半导体制造（DRAM）数仓架构与维度建模设计，融合一线大厂数仓面试高频考点与长鑫存储 JD 核心场景。每题均注明来源层级，并在第 9 节提供逐题三层深度解答。

### 8.1 基础架构与分层规范（初筛/一面）
1. **Q1**：ODS、DWD、DWS、ADS 为什么要严格分层？在半导体制造场景下，为什么需要“数据湖（Hive/Paimon/Iceberg）+ StarRocks”分工，而不是全放 StarRocks 或全放 Hive？（公开面经考点 + 半导体场景延伸）
2. **Q2**：维度建模中的缓慢变化维（SCD1/SCD2/拉链表）如何选型？晶圆厂的工艺路线（Route/Step）和机台腔体（Chamber）变更为什么必须做 SCD2，如果误用 SCD1 会导致什么后果？（公开面经考点 + 延伸题）

### 8.2 事实表与半导体特色复杂建模（资深技术面）
3. **Q3**：事务事实表、周期快照事实表、累积快照事实表和无事实事实表在半导体制造中分别对应哪些业务场景？为什么 WIP（在制品）不能只靠过站流水实时累加，而必须建周期快照？（延伸题（本库设计））
4. **Q4**：CP 测试中单片 Wafer 有数千颗 Die、每颗 Die 有上千个电性测试参数，且存在首测、重测与修复后复测，数仓表结构怎么设计才能兼顾写入吞吐、存储成本、列裁剪效率与良率准确性？（延伸题（本库设计））
5. **Q5**：晶圆厂生产过程中 Lot 经常发生拆批（Split）、合批（Merge）和返工（Rework），数仓如何建模才能既防止投片/产出/良率重复计数，又支持毫秒级的正反向族谱追溯？（延伸题（本库设计））

### 8.3 指标治理与生产异常排障（架构与排障面）
6. **Q6**：面对良率、产能、缺陷三类核心指标，工艺（YE/PIE）、生管（PC）、质量（QA）部门经常口径打架，加上工厂日（08:00 切日）和迟到数据问题，你如何通过架构与规范治理落地统一口径？（公开面经考点 + 延伸题）
7. **Q7**：某天早会发现良率日报中某产品线的 Final Yield 突然比昨天掉了 3 个百分点，而且奇怪的是历史一周的良率数字也跟着变了。作为数仓负责人，你的系统化排查步骤和止血方案是什么？（延伸题（本库设计））

### 8.4 0→1 架构规划与跨行业能力迁移（终面/总监面）
8. **Q8**：你此前没有半导体行业经验，且主要用的是 Doris 而不是 StarRocks。如果让你从 0 到 1 负责晶圆厂数仓总体架构与建模落地，你的前 90 天怎么推进，有哪些必须提前规避的失败模式？（公开面经考点 + 延伸题）

---

## 9. 结构化深度参考答案

### 题目1　数仓分层价值与“湖仓 + StarRocks”分工架构

#### 简洁回答
数仓严格分层（ODS/DIM/DWD/DWS/ADS）的核心目的是**解耦源系统变化、复用公共清洗与聚合逻辑、隔离复杂计算与前台高并发查询**，避免演变成无法维护的“烟囱式大 SQL”。在半导体场景下采用“数据湖 + StarRocks”分工，本质是**成本与并发延迟的权衡**：海量原始明细与历史追溯数据（STDF、FDC、多年过站）留在廉价开放的数据湖（Hive/Paimon/Iceberg）由 Spark/Flink 重算；高频多维聚合与交互式分析（DWS/ADS 及近 30~90 天热明细）放在 StarRocks 承接高并发亚秒级查询，冷数据则通过 StarRocks External Catalog 联邦直查。

#### 深入回答
从物理负载看，ODS/DWD 层面临的是超高吞吐写入、复杂非结构化解码（如 STDF 二进制文件解析）、超长周期回刷与图计算（Lot 族谱闭包），这些重型批处理交由 Spark/Flink 在 HDFS/对象存储的 Parquet/Paimon 湖表上执行，既经济又不会打爆在线查询集群的 CPU 和磁盘 IO。而产线早会看板、YE 工程师良率多维下钻、WIP 实时监控属于高并发、低延迟、多维切片负载，StarRocks 的向量化执行引擎、Pipeline 调度、Colocate Join 和异步物化视图能将其稳定控制在秒级以内。如果全放 Hive，查询延迟无法满足工程分析；如果全放 StarRocks，PB 级历史明细会造成高昂的 SSD 存储成本与严重的 Compaction 抖动，反而拖垮核心看板。

#### 架构师/技术管理视角
我在瑞纳智能主导数据中台 0→1 建设时，用的正是 `Flink + Kafka + Spark + Paimon + Doris + DolphinScheduler` 的同构湖仓架构：设备高频明细落 Paimon 湖表，公共汇总与热明细进 Doris 服务前台应用。落到半导体数仓管理上，我会设立两条硬性成本与 SLA 红线：一是严格执行冷热分层 TTL（StarRocks 内表只留热周期，历史归湖）；二是禁止 ADS 直接跳过 DWD 查 ODS，通过血缘治理控制全仓表数量和重复计算，保证同等硬件预算下兼顾高并发 SLA 与长期存储 ROI。

### 题目2　缓慢变化维（SCD）选型与工艺/腔体拉链表设计

#### 简洁回答
SCD1 是直接覆盖最新值，适合纯纠错或业务只看当前状态的辅助属性；SCD2（拉链表）通过生效/失效时间区间保留历史每个版本的切片，适合**影响历史归因和趋势对比**的核心维度。晶圆厂的工艺路线（Route/Step）和机台腔体（Chamber）归属会因工艺升级、改机、换模块而频繁变化，必须做 SCD2；如果误用 SCD1，机台一改机，历史上所有过站记录都会被“穿越”归属到新模块，导致历史良率曲线和机台归因报表被静默改写。

#### 深入回答
工程落地中，SCD2 拉链表包含代理键 `sk_id`、业务自然键、`eff_start_time`、`eff_end_time`（当前有效为 `9999-12-31 23:59:59`）和 `is_current`。每天或按 CDC 变更流将当日变化与历史有效集做比对：属性变化的旧记录截断 `eff_end_time` 并置 `is_current=0`，同时插入新版本号记录。最关键的性能优化点在于**关联时机**：千万不要让下游报表查询时每次都用 `fact.event_time BETWEEN dim.eff_start_time AND dim.eff_end_time` 做非等值 Range Join（OLAP 性能极差），而是在 **DWD 加工落盘阶段一次性完成区间关联，将代理键 `chamber_sk` / `route_sk` 固化到事实表中**。这样下游所有 DWS/ADS 查询都退化为极速的等值 Join，且能同时支持“按历史口径还原（Join `sk_id`）”和“按最新归属查看（Join 自然键 + `is_current=1`）”两种业务视角。

#### 架构师/技术管理视角
在维度治理中，我会把“核心维表是否需要 SCD2”作为建模评审（Modeling Review）的一票否决项。同时要注意拉链表的存储膨胀与回刷复杂度：对每天无意义抖动的非关键属性（如设备当前状态、操作员备注）剥离出 SCD2 监控列，只对真正影响归因的静态/慢变属性（机型、腔体归属模块、工艺版本、Gross Die 数）触发开链，避免拉链表无谓膨胀。

### 题目3　四类事实表在半导体的映射与 WIP 周期快照必要性

#### 简洁回答
半导体制造中四类事实表各司其职：**事务事实表**记录 Lot 过站、Inline 缺陷、CP Die 测试等离散事件；**周期快照事实表**记录整点/每日的 WIP 在制品和设备 E10 状态；**累积快照事实表**记录 Lot 从投片、光刻、WAT、CP 到出货的全生命周期里程碑；**无事实事实表**记录机台-配方资质认证矩阵、光罩绑定等合法覆盖关系。WIP 必须建周期快照，因为它是一个**半可加的状态度量**，靠实时重放历史几个月过站流水既慢又容易因迟到/修正事件导致历史快照不可复现。

#### 深入回答
具体来看：
1. **WIP 周期快照**：在每个整点（或 08:00 切日点）对 MES 在制池拍一张“照片”（`dwd_mfg_wip_snapshot_hi`），直接固化每个 Lot 当时的 `stage_code`、`lot_status`（RUN/WAIT/HOLD）与 `wip_wafer_cnt`。查询过去 30 天每天早班的 WIP 趋势，只需单表分区扫描，耗时从分钟级降到毫秒级；而且它天然提醒分析师 WIP 跨时间只能取日均或期末值，不能直接 `SUM`。
2. **Lot 累积快照**：用 StarRocks Primary Key 或 Paimon 主键表，1 个 Lot 占 1 行，随着生产推进做 Partial Update 填入各关键工序完成时间，天然适合计算端到端 Cycle Time、X-Factor 和各阶段瓶颈耗时。
3. **无事实事实表**：比如“某腔体是否经过某产品 Recipe 认证”，平时没有数值度量，但与过站事务表做 `LEFT ANTI JOIN` 就能立刻抓出“越权跑片”的重大工艺违规风险。

#### 架构师/技术管理视角
区分四类事实表不是为了背教科书，而是为了**给不同的查询模式匹配最低成本的存储与计算形态**。我在做数仓规范时，会强制要求每张事实表在建表评审单里注明属于哪一类、刷新方式（Append vs Upsert vs 快照覆写）以及半可加度量的聚合禁忌，防止分析师把 WIP 跨天求和闹出业务笑话。

### 题目4　CP Die 级千参数大数据与首测/重测/修复结果建模

#### 简洁回答
面对单片数千 Die、单 Die 上千参数的海量 CP 测试数据，纯宽表会引发千列元数据膨胀和频繁加列 DDL，纯纵表（EAV）会让行数放大千倍、存储与自关联成本爆炸。最优解是**“核心标量宽列 + 半结构化 MAP/垂直分表 + 湖仓冷热分层”的混合方案**；同时通过 `test_stage`、`test_seq`、`is_first_pass`、`is_final` 四个标准字段彻底隔离首测、重测与修复后复测，保证良率口径绝对准确。

#### 深入回答
拆解为四个工程关键点：
1. **列裁剪与混合结构**：将高频查询的公共维度（`fab_date, product_id, wafer_id, die_x, die_y, hard_bin, soft_bin, is_pass`）及 Top 30~50 个核心电性参数拉平为独立标量列，享受列存极致的压缩与裁剪；其余上千个稀疏或随测试程序变更的参数收拢到 `MAP<VARCHAR, DOUBLE>` 列（或在数据湖按参数组垂直拆分），既不丢细节又不引发 Schema 频繁变更。
2. **冷热分层**：3 年全量 Die 级参数明细留在数据湖（Parquet/Paimon），StarRocks 内表只保留近 15~30 天热明细，且按 `fab_date` 分区、`wafer_id` 分桶并配置 Colocate Group，确保同 Wafer 关联零 Shuffle。
3. **Wafer Map 专项优化**：在 DWS 层的 Wafer 级汇总表中，把整片晶圆的 Die BIN 分布按固定坐标序压缩成 `ARRAY<SMALLINT>`，前端渲染 Wafer Map 只需点查 1 行，无需实时扫描数千行 Die 明细。
4. **首测/重测/修复建模**：DRAM 存在 CP1 首测 → 激光/熔丝修复 → CP2 复测及探针重测。DWD 层保留全量轮次，用窗口函数按 `(wafer_id, die_x, die_y, test_stage)` 排序打标 `test_seq`、`is_first_pass`（算 Prime Yield）和 `is_final`（算 Final Yield），重测跨天到达时通过增量回刷更新历史 `is_final` 标记。

#### 架构师/技术管理视角
这里最大的管理坑是“业务想要全参数实时查，但预算只够买几台 OLAP 机器”。架构师必须用数据访问热力说话：90% 的日常查询只看 Wafer 级良率和 Top BIN，只有不到 10% 的异常排查才钻到 Die 级冷门参数。通过 DWS 预聚合 + StarRocks 热明细 + Catalog 查湖三层漏斗，既满足 YE 工程师深度分析诉求，又把集群成本压在可控范围内。

---
### 题目5　Lot 拆合批/返工族谱建模与防重复计数

#### 简洁回答
要彻底解决拆批（Split）、合批（Merge）和返工（Rework）带来的重复计数与追溯难题，核心是**“物理晶圆（Wafer）锚定 + 预计算闭包表（Closure Table）”双轨建模**：所有涉及数量（投片、产出、良率）的统计一律下钻到永不分裂的物理 `wafer_id` 去重；所有涉及 Lot 级别正反向血缘追溯的查询，通过离线预计算的闭包表将多层递归转为单次索引等值查询，实现毫秒级响应。

#### 深入回答
具体落地分三层：
1. **原始边表（`dwd_mfg_lot_genealogy_edge_df`）**：贴近 MES 拆合批事件，记录 `(parent_lot_id, child_lot_id, event_type, split_wafer_cnt, event_time)`，保证事实不丢失。
2. **预计算闭包表（`dwd_mfg_lot_genealogy_closure_df`）**：如果直接用 SQL `WITH RECURSIVE` 在线递归查 6~8 层拆合批，不仅 OLAP 内存开销大，而且遇到异常循环引用还可能死循环。我们在 Spark 批任务中预先展开所有祖先-后代可达对 `(ancestor_lot_id, descendant_lot_id, path_depth, root_lot_id, shared_wafer_cnt)`，存入 StarRocks Primary Key 表。查“某异常母批影响了哪些成品批”只需 `WHERE ancestor_lot_id = ?`，查“某低良率成品批追溯全部上游母批”只需 `WHERE descendant_lot_id = ?`，毫秒返回。
3. **Wafer 履历宽表**：Lot 是逻辑容器，物理晶圆 `wafer_id` 才是唯一物理实体。在 DWD 层把过站记录展开到 `(wafer_id, step_seq, rework_cnt)`，标记返工次数（`rework_cnt=0` 为首过），既能通过 `COUNT(DISTINCT wafer_id)` 根除拆合批重复计数，又能直接沿 `wafer_id` 串联前道 300 道机台腔体与最终 CP 良率，支撑机台共性归因（Commonality Analysis）。

#### 架构师/技术管理视角
半导体数仓里，拆合批和返工是导致“数仓报表与 MES 对不上账”的头号杀手。在团队规范中，我会明确规定：任何按 Lot 粒度汇总投片或产出的 SQL，在评审阶段如果未经过 `is_initial_start` 过滤或未核对 Wafer 去重口径，一律打回。同时在 DQC 中建立“日投片 Wafer 总数 = 完工 + 在制 WIP + 报废”的物理守恒核账规则，每天自动抓漏。

### 题目6　多部门指标口径对齐、工厂日与迟到数据治理

#### 简洁回答
指标打架靠**“原子/派生/衍生三层拆分 + 跨部门四方会签 + 统一数据服务层”**治理；工厂日差异靠**全局统一 `fab_date` 字段与禁止裸切自然日门禁**解决；迟到数据靠**“滚动重算窗口（Rolling Backfill）+ 完整度标识 + 月结封账”**兜底。

#### 深入回答
1. **口径统一落地**：在指标字典中把公式拆到不可再分的原子指标（如 `final_pass_die_cnt`、`gross_die_cnt`），底层 DWS 只存分子分母原子值，禁止存平均良率。遇到工艺（YE）要剔除工程片、生管（PC）要看全量产出的分歧，不强行二选一，而是拆成修饰词清晰的两个标准派生指标（`Final Yield - Prod` vs `Final Yield - All`），并在指标中心固化 SQL 逻辑，所有 BI 与 API 统一调用，消灭“同名不同义”。
2. **工厂日治理**：晶圆厂业界常见按 08:00 切日，我们在 DWD 清洗层统一封装公共切日逻辑生成 `fab_date`，并在代码评审与 SQL 门禁中严禁下游对 `event_time` 裸调 `DATE()`。
3. **迟到数据治理**：测试机台 STDF 或 MES 文件可能跨早班延迟到达。离线 T+1 调度默认滚动重算 `[T-2, T-1]` 最近 2~3 个工厂日分区，吸收常规迟到数据；同时在早会看板显式标注“数据完整度（已到文件/应到 Lot）”，对财务与 KPI 月结报表实行次月固定日封账（Snapshot Freeze），后续迟到差异走补录调整表，绝不静默篡改已封账历史。

#### 架构师/技术管理视角
口径治理本质上是**组织协同问题，而不是纯技术问题**。我在瑞纳智能负责太原数据中台项目验收时，也面临过业务部门、工程团队与客户对同一指标口径理解不一致的挑战；我的做法是由数据团队牵头输出一份可视化的“指标口径对照与核账表”，拉齐各方签字确认后再固化到统一指标 API 层（具体核账细节：【待你填写：瑞纳项目中推动多方口径对齐的具体做法】），这套 SOP 同样适用于晶圆厂的多部门协同。

### 题目7　良率日报暴跌且历史数据漂移的系统化排查

#### 简洁回答
遇到“当日良率暴跌 3 个点 + 历史一周数据同时变化”，**第一直觉高度怀疑是数仓口径/维表/任务变更引发的数据事故，而非单纯产线良率波动**（真实工艺异常不会改写已经测完的历史一周数据）。排查按四步走：**先通知业务暂停基于该报表决策（止血）→ 核对发布变更与维表拉链 → 抽样对比 ODS 原始 STDF 与 DWD/DWS 分子分母 → 回滚修复并补齐 DQC 门禁**。

#### 深入回答
具体按故障树分层定位：
1. **为什么历史一周都变了？重点查三处**：① **维度未拉链（SCD1 覆盖）**：例如 `dim_prd_product` 的 `gross_die_cnt` 被改大，或 `dim_test_bin` 中某个 Soft BIN 的 `is_pass` 标志被误改，或 `dim_eqp_chamber` 改机归属覆盖，导致关联该维表的历史分区重算或实时 Join 全部漂移；② **滚动回刷逻辑变更**：昨晚有新上线的 DWD/DWS 代码改动，触发了近 7 天分区重跑，新代码漏掉了 `WHERE is_final = 1`（重测未去重）或错过滤了某个测试阶段；③ **STDF 重测文件延迟回流**：大批量历史 Lot 做了 CP2 重测/修复，新文件刷新了历史 `is_final` 标记。
2. **抽样逐层对账**：挑 1 片数值变化最大的 `wafer_id`，分别核对 ODS 原始记录、DWD 明细（查 `COUNT(*)`、`is_final=1` 行数、分子分母）与 DWS 汇总，5 分钟内即可锁定是分子变少、分母变大、还是维度归属漂移。
3. **快速止血**：若是代码或维表误操作，立即回滚维表历史版本/回滚作业代码并重刷受影响 7 天分区；同步在看板挂“数据核验中”公告，避免工艺团队误停机台（Fab 停机成本极高）。

#### 架构师/技术管理视角
在制造业，**错报比晚报更致命**——错误的数据可能导致工艺团队误 Hold 几十个 Lot 甚至误停关键机台。复盘后我会推动三项长效加固：一是核心维表与指标代码变更必须走灰度双跑核账（对比近 7 天历史分区 Diff，变动超过 0.1% 自动阻断发布）；二是 DQC 增加“历史分区漂移监控”（非预期情况下 T-2 以前分区指标波动超过阈值立即告警）；三是明确异常响应 SLA 与业务通告机制。

### 题目8　无半导体背景与 Doris→StarRocks 迁移下的 0→1 前 90 天规划

#### 简洁回答
我会坦诚自己的边界：**我没有半导体生产经历，生产上用过 Doris、没用过 StarRocks，但我有 14 年研发架构经验和瑞纳智能数据中台从 0 到 1 产品化与正式验收的完整经历**（技术栈 Flink/Kafka/Spark/Paimon/Doris/DolphinScheduler）。Doris 与 StarRocks 同源，底层架构与调优思维高度相通；半导体业务语义可以通过前 30 天扎根产线与系统快速补齐。前 90 天我按**“30 天摸底定规范 → 60 天跑通核心样板链路 → 90 天固化口径与质量门禁”**稳步推进。

#### 深入回答
- **第 1~30 天（摸清底牌、立下规矩）**：
  - 深入访谈 PIE/YE/PC/设备部与 MES/YMS 运维，摸清数据源（MES/EAP/STDF/Klarf）、工厂日切日规则、拆合批与 CP 重测业务逻辑；
  - 输出《半导体数仓总体架构与建模规范 v1.0》，敲定湖仓（Hive/Paimon/Iceberg）与 StarRocks 分工边界、命名规范、7 大主题域与总线矩阵；
  - 结合 StarRocks 最新版本特性，把我在 Doris 上的分区、分桶、Colocate、物化视图与 Query Profile 排查经验快速映射对齐，并针对 StarRocks 特有机制（如存算分离、Primary Key 局部更新、Catalog 湖仓直查）做 PoC 压测验证。
- **第 31~60 天（小步快跑、交付高价值 MVP）**：
  - 绝不闭门造车，优先打通 **MES 过站/WIP** 与 **CP 良率** 两条最高频核心链路，建设首批核心维表（含 SCD2 工艺/腔体拉链）、Lot 族谱闭包表与 Wafer 良率 DWS 宽表，替代手工晨会报表，让业务方看到真实收益。
- **第 61~90 天（质量兜底、建立长效护城河）**：
  - 上线自动化 DQC 强校验与对账机制（守恒核账、重测校验、迟到数据滚动回刷）；
  - 建立跨部门指标口径评审会与建模 PR 评审门禁，输出运维手册与故障 SOP，为后续接入 WAT/Inline Defect 与 AI 良率归因底座打下坚实基础。
- **必须提前避开的 3 个坑**：① 避免“烟囱式快速出数”跳过 DWD/DWS；② 避免把 PB 级原始 STDF/FDC 全量灌入 StarRocks 导致成本与稳定性双崩；③ 避免直接套用互联网自然日与无拉链习惯导致与 MES 对不上账。

#### 架构师/技术管理视角
跨行业做资深数仓负责人，企业看重的不仅是背熟几个半导体缩写，更是**把复杂无序的原始数据变成可信、稳定、低成本、可扩展数据资产的工程治理能力**。我在瑞纳智能带 5~10 人团队从 0 到 1 做出可交付验收的数据中台产品，证明了我在技术选型、规范落地、跨部门推进和稳定性兜底上的实战能力；进入半导体领域后，我会以极低姿态向工艺与良率专家学习业务细节，用成熟的湖仓工程体系把业务价值快速放大。

---

## 10. 知识自检与口述推演清单

### 10.1 脱稿白板自检清单
- [ ] 能否在白板上 3 分钟画出“数据源 → CDC/Kafka/文件 → 湖仓 → Spark/Flink → StarRocks（内表+Catalog）→ 统一数据服务/BI/AI + 横切治理”全景图，并讲清为何湖仓与 StarRocks 分工？
- [ ] 能否脱稿列出半导体 7 大主题域、9 大一致性维度，并说明为什么工艺路线和机台腔体必须做 SCD2？
- [ ] 能否清晰对比事务、周期快照、累积快照、无事实四类事实表在晶圆厂的对应表与刷新方式？
- [ ] 能否讲透 CP Die 级千参数宽表/纵表/MAP 混合取舍、Wafer Map 压缩存储以及 `is_first_pass`/`is_final` 去重口径？
- [ ] 能否用 2 分钟讲清拆合批/返工的“Wafer 物理锚定 + 预计算闭包表”方案？
- [ ] 能否流畅复盘“维度未拉链、拆合批重算、重测未过滤、工厂日混用、迟到数据”五大建模事故的排查与根治？

### 10.2 面试官高频连环追问演练（无编号防混淆）
- **追问 A（深挖拉链性能）**：如果 DWD 加工时每天有上亿条过站记录，和 SCD2 拉链表做区间 Range Join 很慢怎么办？
  - *要点*：在 Spark 中对拉链表按生效日期展开或使用 Broadcast Join（机台腔体/工艺维表通常仅万级~十万级行，完全可广播到 Executor 内存做极速区间匹配，避免 Shuffle）。
- **追问 B（深挖湖仓直查延迟）**：StarRocks 通过 External Catalog 查湖表如果慢了怎么优化？
  - *要点*：检查文件格式（Parquet/ORC）与小文件合并（Compaction）、开启 StarRocks Data Cache（本地 SSD/内存缓存热文件块）、利用分区裁剪与谓词下推（Min/Max 统计信息）、对高频湖表建 StarRocks 异步物化视图（Async MV）做透明查询改写。
- **追问 C（深挖 AI 数据底座）**：JD 提到“支撑 AI 应用/大模型数据底座”，数仓建模阶段怎么配合？
  - *要点*：一是 DWS 层标准化沉淀 Wafer 级机台履历、FDC 统计与缺陷分布特征表，供良率归因算法直读；二是把指标字典、维度编码含义、业务口径说明和表血缘结构化沉淀，作为 Text2SQL 与企业 RAG 的权威语义知识源，并强制大模型通过语义层/ADS 视图取数。

---

## 11. 知识脉络与技术图谱关联

```mermaid
flowchart LR
    P1["数据平台蓝图与元数据治理"] --> Cur["半导体制造数仓架构与维度建模 (本篇)"]
    P2["Doris/Paimon 湖仓一体架构"] --> Cur
    Cur --> N1["数据质量与全链路血缘治理"]
    Cur --> N2["OLAP 集群调优 (StarRocks/Doris)"]
    Cur --> N3["企业级数据服务 API 与安全管控"]
```

- **知识库关联文档**：
  - [企业级数据平台蓝图](../02-data-platform/01-platform-blueprint.md)
  - [元数据治理与指标体系](../02-data-platform/02-metadata-governance.md)
  - [数据质量与血缘追踪](../02-data-platform/03-quality-lineage.md)
  - [数据服务 API 与安全权限](../02-data-platform/05-data-api-security.md)
  - [Apache Doris 实时 OLAP 架构](../01-bigdata/08-doris-lakehouse/01-doris-realtime-olap.md)
  - [Apache Paimon 流式湖仓架构](../01-bigdata/08-doris-lakehouse/03-paimon-hudi-streaming-lakehouse.md)
  - [Doris 面试六问参考范例](../08-interview-questions/03-doris.md)
  - [个人履历真实性事实清单](../PROFILE_FACTS.md)

---

## 12. 权威参考与官方进阶资料

1. **StarRocks 官方文档（表设计、湖仓联邦与物化视图）**：[StarRocks Documentation](https://docs.starrocks.io/docs/introduction/StarRocks_intro/)
2. **Apache Doris 官方文档（对比迁移参考）**：[Apache Doris Documentation](https://doris.apache.org/docs/gettingStarted/what-is-apache-doris)
3. **Apache Paimon 官方文档（流式湖仓与主键表）**：[Apache Paimon Documentation](https://paimon.apache.org/docs/master/)
4. **维度建模经典体系**：[Kimball Group - Dimensional Modeling Techniques](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/)
5. **Apache Spark SQL 与性能调优官方文档**：[Apache Spark Documentation](https://spark.apache.org/docs/latest/sql-programming-guide.html)
6. **SEMI 制造设备状态标准参考（E10 设备可靠性与稼动率定义）**：[SEMI Standards](https://www.semi.org/en/products-services/standards)
