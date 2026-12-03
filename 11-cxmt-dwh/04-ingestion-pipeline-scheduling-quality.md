---
id: "cxmt-dwh-ingestion-pipeline-scheduling-quality"
title: "半导体数据接入、批流管道、调度容错与数据质量治理"
module: "11-cxmt-dwh"
category: "04-ingestion-pipeline-scheduling-quality"
version_target: "Flink 1.19+/2.0、Flink CDC 3.x、Kafka 3.6+、Spark 3.5+、StarRocks 3.3+/Doris 2.1+、Paimon 1.x、DolphinScheduler 3.2+、Airflow 2.x/3.x"
doc_status: "已完成"
learning_status: "未学习"
importance: "P0"
last_reviewed: "2026-12-03"
tags: ["长鑫存储", "半导体数仓", "数据接入", "STDF", "Flink CDC", "Kafka", "Flink", "Spark", "DolphinScheduler", "Airflow", "数据质量", "运维复盘"]
---

# 半导体数据接入、批流管道、调度容错与数据质量治理

> **学习目标定位**：对应长鑫数据仓库工程师 JD 第 2 条（CP/WAT/Inline/Defect/WIP/BIN 接入、清洗、转换、加载，Spark 离线 + Kafka/Flink 实时，质量与一致性）和第 5 条（运维监控、故障处置复盘、接入规范/运维手册）。基础原理不在本篇重复，请链接阅读：[Flink 状态与 Checkpoint](../01-bigdata/01-flink/02-flink-state-checkpoint.md)、[Flink 反压与 Watermark](../01-bigdata/01-flink/03-flink-backpressure-watermark.md)、[Kafka 高可用与事务](../01-bigdata/02-kafka/02-kafka-ha-transactions.md)、[Spark Shuffle](../01-bigdata/03-spark/01-spark-core-shuffle.md)、[Paimon/Hudi 流式湖仓](../01-bigdata/08-doris-lakehouse/03-paimon-hudi-streaming-lakehouse.md)、[调度系统](../02-data-platform/04-orchestration-scheduler.md)、[质量与血缘](../02-data-platform/03-quality-lineage.md)、[可观测与高可用](../02-data-platform/06-observability-ha.md)。本篇只讲 **半导体场景 + 生产坑 + 面试表达**。

> [!NOTE] 案例性质说明：本文中长鑫/晶圆厂内部系统细节均为“业界通常做法”的教学推演，不代表长鑫真实架构；所有故障复盘均为教学推演案例。涉及候选人瑞纳智能、思科经历时，只使用 [PROFILE_FACTS.md](../PROFILE_FACTS.md) 已确认事实与用户提供的技术栈，具体数字一律用【待你填写】占位。

---

## 1. 知识概述与业务价值

### 1.1 是什么（What）

半导体数仓的“接入—管道—调度—质量”是一条把 **产线机台、测试机、MES 事务** 变成 **可信良率/产能/缺陷指标** 的流水线。和互联网数仓相比，它有三个显著不同：

| 维度 | 互联网数仓典型情况 | 半导体（DRAM 前道 + 中测）数仓典型情况 |
| :--- | :--- | :--- |
| 数据来源 | App 埋点、业务库 binlog | MES/SPC/YMS 等商用系统库（Oracle/SQL Server 居多）、EAP/FDC 设备事件、测试机 **文件**（STDF/Klarf/CSV/XML） |
| 数据粒度 | 用户/订单/事件 | Lot → Wafer → Die（每片晶圆数百到上千颗 die，CP 每颗 die 有 bin 与多项参数） |
| 数据到达 | 基本按时 | 测试文件可能 **几小时到几天** 后才到；会 **重测/补测**；同一片晶圆会多次出现 |
| 正确性要求 | 指标允许少量误差 | 良率差 0.5% 可能就是一次工艺异常的信号，**重复一份文件就会让良率“翻倍”或分母膨胀** |
| 时间口径 | 自然日 | **工厂日/班次日**（业界常见按 7:30 或 8:00 切日，以企业定义为准） |

### 1.2 解决什么核心业务痛点（Why）

- **良率工程师要在早会前看到昨天的良率与 bin 分布**：早 8 点的良率日报是硬 SLA，倒推回去就是接入、清洗、汇总、质检全部要在凌晨完成。
- **工艺/设备工程师要实时知道机台异常**：FDC 参数漂移、SPC 判异、设备宕机要在分钟级告警，否则一批 lot 继续流片，报废成本巨大。
- **数据要能追溯**：Defect 与 CP 失效要能按 lot/wafer/坐标关联到 Inline 量测与经过的机台（Equipment/Chamber），这要求接入阶段就保住关联键和时间。
- **数据不能错**：数仓一旦把重复文件、时区错位、半写入文件吞进去，良率分析就会误导工艺决策。所以“不丢不重 + 可审计 + 可回灌”是第一原则。

### 1.3 适用场景与技术边界（Where & When）

| 数据类型 | 典型来源 | 时效需求 | 推荐链路 |
| :--- | :--- | :--- | :--- |
| WIP（在制品状态、站点、Hold） | MES 库 / MES 事务消息 | 分钟级 | CDC 或 MQ → Kafka → Flink → StarRocks 主键表 |
| 设备状态 / OEE | EAP 事件（SEMI E10 状态） | 分钟级 | Kafka → Flink → StarRocks |
| FDC trace（传感器高频） | FDC 系统 / 设备接口 | 秒级采集，分析可分钟级 | Kafka → Flink 降采样/特征 → Paimon/StarRocks |
| SPC 量测点 | SPC 系统库 / 量测 XML | 分钟级判异 | CDC/文件 → Flink 规则判异 |
| Inline 量测、Defect（Klarf） | 量测机/检测机文件 | 小时级 | 文件采集 → 解析 → 湖/仓 |
| WAT、CP（STDF/CSV） | 测试机文件 | 小时级（日报 T+1） | 文件采集 → 解析 → 幂等加载 → Spark 加工 |
| 维度与主数据（产品、工艺路线、BIN 定义） | MES/YMS 库 | 天级 | 定时增量/全量抽取 |

**反模式**：
- 用“定时扫描目录 + 直接读取”接测试文件，不做完整性判定——必然读到半写入文件。
- 对 MES 生产库跑大范围 `SELECT *` 全量抽取——压垮生产库，MES 卡顿影响产线是重大事故。
- 所有任务按时间点 cron 触发而不检测数据就绪——上游晚到 10 分钟，下游就算出一份“少一半 lot”的日报。

---

## 2. 核心概念与关系

### 2.1 核心概念全景表

| 概念 | 英文/缩写 | 在接入与治理中的含义 |
| :--- | :--- | :--- |
| 制造执行系统 | MES | Lot 的投片、进出站（Track-in/Track-out）、Hold、工艺路线；WIP 的权威来源 |
| 设备自动化程序 | EAP | 连接机台（SECS/GEM），上报设备状态、事件、配方 |
| 故障检测与分类 | FDC | 设备传感器 trace（温度、压力、RF 功率等）实时监控 |
| 统计过程控制 | SPC | 量测数据的控制图与判异规则（Western Electric/Nelson 规则） |
| 良率管理系统 | YMS | 汇总 WAT/CP/Defect 做良率分析（商用或自研） |
| 晶圆验收测试 | WAT | 划片道上测试结构（test key）的电性参数，如 Vt、Idsat、Rs、漏电，每片测若干 site |
| 中测/晶圆探针测试 | CP | 每颗 die 的功能/参数测试，输出 hard bin / soft bin 与参数 |
| 在线量测/检测 | Inline | 膜厚、CD、Overlay 等量测；缺陷检测机输出缺陷坐标（Klarf） |
| 标准测试数据格式 | STDF | 测试机通用二进制格式（V4 常见），记录 MIR/WIR/PIR/PTR/PRR/HBR/SBR/WRR/MRR 等 |
| KLA 结果文件 | Klarf | 缺陷检测结果文本格式，含缺陷坐标、尺寸、分类 |
| 变更数据捕获 | CDC | 基于数据库日志（Oracle LogMiner/XStream、SQL Server CDC、MySQL binlog）抓增量 |
| 文件指纹 | File Fingerprint | 文件内容哈希 + 业务键，用于判重 |
| 隔离区 | Quarantine | 解析失败/校验失败文件的隔离目录与登记表，人工或自动修复后重放 |
| 数据就绪 | Data Readiness | 依赖“分区/批次已完成且通过校验”的事实，而非时间点 |
| DQC | Data Quality Check | 嵌入调度的质量校验节点（强规则阻断、弱规则告警） |

### 2.2 系统拓扑与交互关系图

```mermaid
graph TD
    subgraph SRC["数据源"]
        MES["MES 库 (Oracle)"]
        SPC["SPC/YMS 库"]
        EAP["EAP/FDC 设备事件"]
        TST["测试机/量测机文件 (STDF/Klarf/CSV/XML)"]
    end
    subgraph ING["接入层"]
        CDC["Flink CDC / Debezium"]
        MQ["Kafka (KRaft)"]
        FC["文件采集器 (SFTP/共享盘/对象存储)"]
        PAR["解析服务 (STDF/Klarf 解析, Quarantine)"]
    end
    subgraph PROC["计算层"]
        FL["Flink 实时作业"]
        SP["Spark 离线作业"]
    end
    subgraph STORE["存储与服务"]
        ODS["ODS (Paimon/Hive 原始层)"]
        SR["StarRocks (DWD/DWS/ADS 主键表/明细表/物化视图)"]
    end
    SCH["DolphinScheduler / Airflow"]
    DQ["DQC 质量平台 + 对账"]
    MON["监控告警 (Prometheus/Grafana/值班)"]

    MES --> CDC
    SPC --> CDC
    CDC --> MQ
    EAP --> MQ
    TST --> FC --> PAR --> MQ
    PAR --> ODS
    MQ --> FL --> SR
    FL --> ODS
    ODS --> SP --> SR
    SCH --> SP
    SCH --> DQ
    DQ --> SR
    MON --- MQ
    MON --- FL
    MON --- SR
    MON --- SCH
```

### 2.3 三类接入方式对比

| 维度 | 数据库 CDC / 增量抽取 | 消息（Kafka） | 文件采集 + 解析 |
| :--- | :--- | :--- | :--- |
| 典型数据 | WIP、Lot 履历、SPC 点、主数据 | 设备事件、FDC、MES 事务消息 | CP/WAT（STDF/CSV）、Klarf、量测 XML |
| 时效 | 秒~分钟（CDC）；小时（定时增量） | 秒级 | 分钟~小时，迟到可达数天 |
| 一致性语义 | 基于日志位点可做到至少一次 + 下游主键幂等 ≈ 有效一次 | 至少一次（生产者幂等/事务可加强） | 至少一次 + 指纹去重 + 主键覆盖 |
| 对源端影响 | CDC 小（读日志），全量抽取大 | 无 | 读文件服务器 IO |
| 典型坑 | 归档日志/补充日志、大事务、DDL 变更、时区 | 分区倾斜、乱序、重复投递 | 半写入、重复上传、格式版本变化、编码、迟到 |

---

## 3. 底层工作机制与设计哲学

### 3.1 数据库来源：CDC 与定时增量抽取

```mermaid
flowchart LR
    ORA["MES Oracle (ARCHIVELOG + 补充日志)"] -->|"LogMiner/XStream 读 redo/归档"| CDC["Flink CDC 3.x / Debezium"]
    SQLS["SPC SQL Server (启用 CDC)"] --> CDC
    CDC -->|"按主键分区, 带 op/scn/ts"| K["Kafka topic: ods_mes_*"]
    CDC -->|"或直写"| PM["Paimon 主键表 (ODS)"]
    K --> FL["Flink 清洗 → StarRocks 主键表"]
    ORA -.->|"小表/维表: 定时增量 (按 update_time 水位)"| DS["DataX/SeaTunnel/Spark JDBC"]
    DS --> PM
```

**机制要点**：
- **Oracle CDC 前提**：数据库开启 ARCHIVELOG；开启数据库级最小补充日志（supplemental logging），对要抓取的表开启全列补充日志，否则 UPDATE 只带变更列、下游拿不到完整前后镜像。需要 DBA 授予 LogMiner 相关权限。这是和 MES DBA 沟通的第一件事，也是最容易卡住项目进度的点。
- **全量 + 增量无锁切换**：Flink CDC 的增量快照算法（基于 chunk 切分 + 高低水位合并）可以无锁全量读后无缝切到日志增量，不需要对 MES 库加全局读锁。
- **大事务**：LogMiner 模式下，连接器要缓存未提交事务的变更直到 COMMIT；MES 夜间批量作业（例如批量关闭 lot、历史归档）一次改几百万行时，会出现 **内存压力 + 提交后瞬间洪峰 + 延迟数小时**。
- **DDL 变更**：商用 MES 升级时加列/改类型，CDC 需要 schema 演进能力（Flink CDC 3.x pipeline 支持部分 schema evolution）；下游 StarRocks/Paimon 是否自动加列要有策略（建议：加列自动、改类型/删列人工审批）。
- **时区与时间字段**：Oracle `DATE` 无时区、`TIMESTAMP WITH TIME ZONE` 有时区，CDC 转换后常出现 8 小时偏差，**必须在 ODS 层统一为工厂本地时间 + 保留原始值**。
- **定时增量抽取**适用于小维表或不允许开 CDC 的系统：按 `update_time` 水位抽取，需回看窗口（如回看 2 小时）防止事务提交晚于 update_time 导致漏数，下游主键去重。

> [!WARNING] 待核实：Flink CDC 3.x 对 Oracle 源的 pipeline（YAML）连接器支持程度与 schema evolution 范围随版本变化较快，落地前需按实际版本核对官方文档；Debezium Oracle 连接器的大事务相关参数（如事务保留时长、LogMiner 批大小）名称和默认值需以所用版本文档为准。

### 3.2 消息来源：Kafka 承接设备事件与 MES 事务

- **分区键设计决定顺序性与均衡性**：设备事件按 `equipment_id` 分区，保证同一机台事件有序；FDC trace 量大，按 `equipment_id + chamber_id` 分区，避免“一台大机台 = 一个热点分区”。WIP 消息按 `lot_id` 分区，保证同一 lot 的进出站顺序。
- **乱序来源**：设备时钟不同步、EAP 重发、多分区并行消费、网络重试。处理原则：**业务时间（event_time）+ 序列号/版本号** 决定先后，而不是到达时间。
- **重复来源**：生产者重试、消费者重平衡后重复处理。处理原则：Kafka 生产端开启幂等（Kafka 3.x 客户端默认开启 `enable.idempotence`），下游以业务主键 + 版本做幂等写。
- **Topic 规范**：`<层>_<来源系统>_<实体>_<环境>`，例如 `ods_eap_equipment_event_prod`；消息体统一 Envelope：`source, event_type, event_time, ingest_time, key, version, payload, schema_version`。

### 3.3 文件来源专节：测试/量测文件接入（半导体特色）

测试数据是半导体数仓最“脏”、最关键的入口。CP 测试一片晶圆产出一个 STDF（或多个分段文件），WAT 输出 CSV/STDF，缺陷检测输出 Klarf，量测机输出 XML/CSV。

```mermaid
flowchart TD
    T["测试机/量测机写文件到 FTP/SFTP/共享盘"] --> W["采集器监听/轮询"]
    W --> C{"完整性判定: .done 标记? 大小 N 秒稳定? 校验和一致?"}
    C -->|"否"| W
    C -->|"是"| M["原子移动到 landing/ 并登记 file_registry (路径, 大小, md5, 到达时间)"]
    M --> D{"指纹表中已存在相同 md5?"}
    D -->|"是: 完全重复"| DUP["标记 DUPLICATE, 不再解析, 计数告警"]
    D -->|"否"| P["解析服务 (多进程/分布式, 按文件并行)"]
    P --> V{"解析成功且结构校验通过?"}
    V -->|"否"| Q["移入 quarantine/ + 登记错误原因 + 告警"]
    V -->|"是"| L["写 ODS 原始明细 (按 lot+wafer+test_seq 主键覆盖)"]
    L --> R["更新 file_registry 状态=LOADED, 发布就绪事件"]
    Q -->|"修复解析器/补文件后"| P
```

**(1) 落地完整性判定（防半写入）**——三种手段，按可靠性从高到低：
1. **完成标记**：测试机/上传程序写完 `xxx.stdf` 后再写 `xxx.stdf.done`（或先写 `.tmp` 再 rename）。最可靠，但需要设备/EAP 侧配合改造。
2. **校验和**：上传方附带 `.md5` 文件，采集器校验一致才处理。
3. **大小稳定**：两次轮询间隔 N 秒（如 30~60 秒）文件大小和修改时间不变才认为写完。兜底手段，大文件或慢网络下可能误判，需配合解析时的结构校验（STDF 必须有 MIR 开头、MRR 结尾）。

**(2) 解析服务**：
- STDF 是二进制记录流：MIR（批次信息：lot、产品、测试程序、开始时间）→ WIR（wafer 开始）→ PIR/PTR/FTR/PRR（每颗 die 的参数与结果、坐标、bin）→ WRR（wafer 汇总）→ HBR/SBR（bin 汇总）→ MRR（结束）。解析时把 **PRR 的 die 级 bin + 坐标** 与 **PTR 的参数值** 展开为宽表或长表。
- 技术选型：Python（社区有 STDF 解析库，开发快，适合中等量）或 Java/Go（性能高，适合大量文件）；按文件粒度并行，Worker 横向扩展，可放在 K8s 上按队列长度弹性。
- **坏文件隔离**：解析异常、记录截断、必填字段缺失（lot_id 为空）、未知测试程序版本 → 进入 quarantine 并登记，不阻塞其他文件。隔离区要有 SLA（如 4 小时内处理），否则它就会变成“数据黑洞”。
- **格式版本**：测试程序升级后列名/参数名变化、CSV 分隔符或编码（GBK/UTF-8 BOM）变化。解析器按 `tester_type + program_name + version` 选择映射配置，未知版本进隔离区而不是“猜着解析”。

**(3) 幂等加载**：
- **文件指纹表** `file_registry(file_md5, file_path, file_size, lot_id, wafer_id, test_type, test_seq, status, arrive_time, load_time, parser_version)`：同 md5 文件只处理一次；同一路径内容变了（重新上传覆盖）则作为新版本。
- **业务主键覆盖**：CP 明细主键 `(lot_id, wafer_id, test_type/insertion, test_seq, die_x, die_y)`，WAT 主键 `(lot_id, wafer_id, test_seq, site_id, param_name)`。用 StarRocks 主键表 / Paimon 主键表 upsert，或在 Spark 中 `INSERT OVERWRITE` 到 `lot+wafer` 粒度。这样同一文件重放 N 次，结果不变。

**(4) 重测与补测**：CP 常见首测（first pass）后对失效 die 重测（retest），或换探针卡/换机台补测。数仓需要两套口径并存：
- **明细保留全部 test_seq**（可追溯）；
- **最终 bin 口径**：按 die 坐标取“最后一次测试结果”或“最好 bin”（按企业良率口径定义）合成 final bin，计算 final yield；同时保留 first-pass yield 用于测试机/探针卡健康分析。口径必须写入指标字典，否则良率会被重复计算或被重测“美化”。

**(5) 迟到文件与回灌重跑**：
- 测试文件因网络、设备离线、人工补传可能 **几天后** 才到。设计：ODS 按 `test_date` 分区，迟到文件落入对应历史分区，并在 `file_registry` 记录“影响分区”；调度系统每天扫描“过去 N 天内有新增/变更的分区”，自动触发这些分区的 DWD/DWS 重算（**增量回刷**），并在报表上标注“数据已修订”。
- 回灌要求整条链路幂等：ODS 主键覆盖 → DWD 分区覆盖 → DWS/ADS 分区覆盖，所以重跑任意次结果一致。

### 3.4 实时管道：Kafka → Flink → StarRocks / Paimon

| 实时场景 | 计算要点 | 落地表 |
| :--- | :--- | :--- |
| WIP 实时状态 | 按 lot_id keyBy，保留最新站点/状态/Hold；以 MES 事务时间 + 事务序号作版本，防乱序回退 | StarRocks 主键表 upsert（可用条件更新只接受更大版本），Paimon 主键表（`sequence.field`） |
| 设备状态与实时 OEE | 按 equipment_id 维护当前状态（SEMI E10：生产/待机/工程/计划停机/非计划停机等），状态切换时输出时长段；窗口聚合可用时间、性能、良品率三因子 | 状态段明细表 + 分钟级聚合表 |
| SPC 实时判异 | 按 (参数, 机台/腔室, 产品) keyBy，状态里维护控制限与最近 N 个点 | 判异事件表 + 告警推送 |
| FDC trace 降采样/特征提取 | 每个 run/step 的高频 trace 聚合为 mean/max/min/std/斜率/积分等特征，原始 trace 降采样或冷存 | 特征表进 StarRocks，原始 trace 进 Paimon/对象存储 |

**SPC 判异（Western Electric 规则）用 Flink 状态实现的思路**：
- 规则：①1 点超出 ±3σ；②连续 3 点中 2 点落在同侧 2σ 外；③连续 5 点中 4 点落在同侧 1σ 外；④连续 8 点落在中心线同侧。（Nelson 规则在此基础上扩展到 8 条。）
- 实现：`KeyedProcessFunction`，key = 控制图 ID；`ValueState` 存控制限（中心线、σ，来自 SPC 系统配置，用 **广播流** 下发更新）；`ListState` 或环形缓冲存最近 8 个点的“区域编码”（A/B/C 区 + 上下侧）。每来一个点，计算区域编码，逐条规则判断，命中则输出判异事件（带触发规则编号和窗口内点）。
- 注意：按 **量测时间** 排序而不是到达时间；乱序点需要在小缓冲内排序（例如 watermark 驱动的定时器出点）；状态设置 TTL（停用的控制图自动清理）。

**端到端 exactly-once 的两条路线**：

```mermaid
sequenceDiagram
    autonumber
    participant K as Kafka Source
    participant F as Flink 算子
    participant JM as JobManager (Checkpoint 协调)
    participant S as StarRocks/Doris Sink
    JM->>K: 注入 barrier (checkpoint n)
    K->>F: barrier 随数据流动, 偏移量写入状态
    F->>S: 本周期数据以事务方式写入 (Stream Load 事务, label=前缀+n), 预提交不可见
    S-->>JM: 快照完成 (记录 label/事务ID)
    JM->>JM: 所有算子确认, checkpoint n 完成
    JM->>S: notifyCheckpointComplete → commit 事务, 数据可见
    Note over S: 作业失败: 从 checkpoint n-1 恢复, 未提交事务被 abort 或按 label 判重
```

1. **事务两阶段提交（2PC）**：Flink checkpoint 作为全局协调；Sink 在 checkpoint 时预提交（Doris Flink Connector 的 2PC Stream Load、StarRocks Flink Connector 基于 Stream Load 事务接口的 exactly-once 模式），checkpoint 完成后提交。**label** 是幂等键：同一 label 重复提交会被拒绝/判定已存在，从而防重。代价：数据可见延迟 = checkpoint 间隔；checkpoint 间隔太短会产生大量小版本（见 5.2 故障一），太长则延迟高、事务超时风险。
2. **至少一次 + 幂等 upsert**：Sink 用 at-least-once，目标表是主键表，重放的数据按主键覆盖，结果等价于 exactly-once。前提：**写入是覆盖语义而非累加**（明细/最新状态可以；计数器类聚合不可以，需改为“写明细、查询时聚合”或带版本的覆盖）。工程上更简单、延迟更低，是 WIP、设备状态这类场景的首选。

> [!WARNING] 待核实：StarRocks Flink Connector 的 exactly-once 依赖 StarRocks 的 Stream Load 事务接口，对 StarRocks 与 Connector 的最低版本有要求，参数名（如 `sink.semantic`、`sink.label-prefix`）及事务超时设置以所用版本官方文档为准。

**乱序与迟到**：
- Watermark = 事件时间进度的承诺，`forBoundedOutOfOrderness(容忍乱序时长)` 按实测乱序分布（P99）设置，不要拍脑袋；设备时钟不准的源单独处理（用 EAP 接收时间修正或按设备维度 watermark 对齐，并开启 idle source 检测防止空闲分区拖住全局 watermark）。
- `allowedLateness`：窗口触发后再保留一段时间，迟到数据会触发窗口更新（下游需能接受更新 → 主键表 upsert）。
- **侧输出（side output）**：超过允许迟到的数据进入迟到流，写入“迟到明细表”，由离线 T+1 任务合并修正，**保证日报最终准确**。
- 原则：**实时追求及时、离线追求准确**，实时结果标注“初步”，离线订正后覆盖。

### 3.5 离线管道：Spark 3.5+ / Hive / MaxCompute 加工

- **AQE（自适应查询执行）**：运行时根据 shuffle 统计合并小分区、把 sort-merge join 动态转成 broadcast join、拆分倾斜分区（`spark.sql.adaptive.skewJoin.enabled`）。Spark 3.2 起 AQE 默认开启。
- **动态分区裁剪（DPP）**：事实表（CP die 明细，按 test_date/product 分区）关联过滤后的维表（只看某产品某工艺）时，运行期把维表过滤结果下推为事实表分区过滤，大幅减少扫描。
- **倾斜**：半导体的典型倾斜是 **某个大产品/某个热点 lot 的 die 数远多于其他**，或 join 键大量为空（未匹配到 BIN 定义的 `bin_code=NULL`）。处理：AQE skew join 打底；空值打散或提前过滤；热点 key 加盐 + 两阶段聚合；小维表广播。
- **增量合并**：
  - Hive/MaxCompute：分区级 `INSERT OVERWRITE`（天然幂等），回刷历史分区就是重跑对应分区。
  - Iceberg/Paimon：`MERGE INTO` 行级 upsert，适合迟到文件只影响少量 wafer 的场景，避免整分区重写。
- **回刷历史分区**：由“受影响分区清单”驱动（来自 file_registry 或 CDC 变更范围），而不是人工估计；回刷走单独的资源队列，避免与当天日报抢资源。

### 3.6 Lambda vs Kappa vs 湖仓流批一体（Paimon）

| 架构 | 做法 | 优点 | 缺点 | 半导体场景适用 |
| :--- | :--- | :--- | :--- | :--- |
| Lambda | 实时链路出近似结果，离线链路 T+1 全量订正 | 离线结果权威、回灌简单 | 两套代码口径易不一致、成本双份 | 良率日报类强准确性指标仍最常见 |
| Kappa | 只保留流，回溯靠 Kafka 重放 | 一套代码 | Kafka 长保留成本高、大范围重算慢、文件型迟到数据难处理 | 设备状态、WIP 这类“最新状态”场景 |
| 湖仓流批一体（Paimon + Flink/Spark） | 同一张 Paimon 主键表流式写入、流读增量、批读快照；离线用 Spark 批读订正 | 一份存储，流批同源；changelog 支持下游增量；回刷用批作业覆盖 | 小文件与 compaction 治理、运维复杂度 | 适合作为 ODS/DWD 统一底座，ADS 进 StarRocks 服务 |

**对账机制（实时近似 vs 离线订正）**：每天离线完成后，对同一口径（例如昨日每产品 CP 测试 wafer 数、良率）做“实时结果 vs 离线结果”比对，差异超过阈值（如 wafer 数差 >0、良率差 >0.1 个百分点）告警，并记录差异原因（迟到、乱序丢弃、重复）。长期看这个差异率就是实时链路质量的 KPI。

### 3.7 调度机制：数据就绪驱动 + SLA 倒推

- **时间触发 vs 数据就绪触发**：时间触发只保证“几点开始跑”，不保证“输入齐了”。半导体测试文件晚到普遍，必须用 **就绪信号**：上游任务成功 + DQC 通过 + 文件到达率达标（例如“昨日 MES 出站且应测的 wafer 中，CP 文件到达率 ≥ 99%”或到达截止时间），满足后再触发下游。
- **SLA 基线倒推**：从“早 8:00 良率日报”倒推：ADS 7:30 完成 ← DWS 6:30 ← DWD 5:00 ← ODS 测试数据截止 4:00 ← 文件到达 3:30。每个节点设置“预计完成时间 + 预警余量”，任何上游节点晚于基线就提前告警，而不是等 8 点报表空了才发现。
- **调度器关键能力**：DolphinScheduler 的 Master/Worker 去中心化 + 注册中心（ZooKeeper，3.x 也支持其他注册中心实现）做故障转移；任务组（Task Group）限制同类任务并发；补数（Complement Data）支持串行/并行；依赖节点（Dependent）实现跨工作流依赖；失败重试与告警组；Worker 分组与环境（Environment）隔离。Airflow 则是 DAG as code、Scheduler + Executor、Sensor（推荐 reschedule/deferrable 模式避免占槽）、pool 限流、catchup/backfill。详见第 6 节对比。

---

## 4. 高频复杂业务场景实操与落地

### 4.1 场景一：CP 测试数据从文件到良率日报的完整链路

```mermaid
flowchart LR
    A["测试机 STDF + .done"] --> B["采集器 (完整性判定)"]
    B --> C["file_registry 指纹登记"]
    C --> D["解析服务 (并行, quarantine)"]
    D --> E["ODS: ods_cp_die_raw (Paimon 主键表, 分区 test_date)"]
    E --> F["DWD: dwd_cp_die_test (清洗、BIN 映射、时区统一、关联 MES lot 维度)"]
    F --> G["DWD: dwd_cp_die_final (按坐标合成 final bin)"]
    G --> H["DWS: dws_cp_wafer_yield / dws_cp_lot_bin_dist"]
    H --> I["ADS: ads_yield_daily (StarRocks, 物化视图)"]
    J["DQC 节点"] -.-> F
    J -.-> H
    K["调度: 就绪检测 + SLA 基线"] -.-> F
    K -.-> I
```

**关键设计**：
1. ODS 只做“忠实落地”：保留原始字段、文件名、file_md5、parser_version、ingest_time，便于追溯与重解析。
2. DWD 做标准化：BIN 代码映射到 BIN 定义表（pass/fail、失效类别）、die 坐标标准化（不同测试机坐标原点/方向不同，需按产品的 wafer map 定义转换）、时间统一为工厂时区并派生 `fab_date`（工厂日）。
3. Final bin 合成：按 `(lot, wafer, die_x, die_y)` 取企业定义的最终测试结果；输出 first-pass 与 final 两套良率。
4. DWS 汇总到 wafer、lot、产品、工厂日粒度：gross die、good die、yield、各 bin 计数。
5. 每层都是分区覆盖或主键覆盖，任意分区可安全重跑。

### 4.2 场景二：WIP 实时看板与设备 OEE

- 来源：MES 事务表 CDC（lot 进出站、Hold/Release）+ EAP 设备状态事件。
- Flink：WIP 按 lot_id 维护最新状态，输出到 StarRocks 主键表 `rt_wip_lot(lot_id PK, step, equipment_id, status, hold_flag, qty, version, event_time)`；用 **版本条件更新** 防止乱序旧事件覆盖新状态。
- 设备状态：把离散状态事件转成“状态段”（start_time, end_time, state），跨窗口的状态段用定时器在整点/整分钟切开，保证分钟级 OEE 聚合正确。
- 看板查询走 StarRocks 聚合（按站点/区域/产品统计 WIP 数量、Hold 数、滞留超时 lot）。

### 4.3 生产级配置基线（示意，需按集群压测调整）

```properties
# ---------- Flink 实时作业 ----------
execution.checkpointing.interval: 60s          # 写 StarRocks/Doris 时不宜过短，避免版本过多；延迟要求高的用 at-least-once + 主键 upsert
execution.checkpointing.mode: EXACTLY_ONCE
execution.checkpointing.timeout: 10min
execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
state.backend.type: rocksdb                    # 大状态 (SPC/OEE 多 key) 用 RocksDB + 增量 checkpoint
execution.checkpointing.incremental: true
restart-strategy.type: exponential-delay       # 指数退避重启，防止外部系统故障时疯狂重启
table.exec.source.idle-timeout: 30s            # 空闲分区不拖住 watermark
# ---------- Spark 离线作业 ----------
spark.sql.adaptive.enabled: true
spark.sql.adaptive.skewJoin.enabled: true
spark.sql.optimizer.dynamicPartitionPruning.enabled: true
spark.sql.sources.partitionOverwriteMode: dynamic   # 只覆盖本次写到的分区，防止误删其他分区
# ---------- Kafka 生产端 ----------
enable.idempotence: true
acks: all
```

> [!WARNING] 待核实：Flink 1.19/1.20/2.0 中部分配置键名有调整（如 checkpoint 相关键从 `execution.checkpointing.*` 与 `state.*` 之间的迁移），上线前按所用版本官方配置页核对。

### 4.4 数据质量体系落地：六维度 × 半导体规则

| 维度 | 半导体规则示例 | 强/弱 | 处置 |
| :--- | :--- | :--- | :--- |
| 完整性 | 每个已出站 lot 的 CP wafer 数 = MES 记录的 wafer 数（常见满批 25 片，但可能拆批/并批，**以 MES 为准**）；昨日测试文件到达率 ≥ 99% | 强（日报前） | 不达标阻断 ADS 发布，或降级发布并标注 |
| 唯一性 | `(lot, wafer, test_seq, die_x, die_y)` 无重复；同一 md5 文件只加载一次 | 强 | 阻断，触发去重排查 |
| 准确性 | 每片 wafer 测试 die 数 = 产品 gross die（允许边缘 die 规则差异）；良率 ∈ [0,1]；WAT 参数在物理合理范围（如电阻不为负、Vt 在工艺窗口宽松上下限内） | 强/弱 | 越界值隔离到异常表，指标阻断或告警 |
| 一致性 | 跨系统对账：MES 出站 wafer 数 vs 测试数据 wafer 数；实时 WIP 数 vs MES 快照；DWS 汇总 good die 合计 = DWD 明细合计 | 强 | 差异进对账平台，超阈值阻断 |
| 及时性 | ODS 测试分区 4:00 前就绪；Kafka lag < 5 分钟；WIP 看板数据新鲜度 < 3 分钟 | 弱（告警）/SLA | 超时预警、升级值班 |
| 有效性 | BIN 必须在 BIN 定义表中；产品代码在主数据中；测试时间不早于投片时间、不晚于当前时间；lot_id 符合编码规则 | 强/弱 | 无效记录隔离，未知 BIN 自动告警给测试工程 |

**强规则 vs 弱规则**：强规则失败 = 结果一定错（重复、主键冲突、对账不平、良率越界）→ **阻断下游**；弱规则失败 = 可能异常（行数环比下降 30%、某机台数据量骤降）→ **告警 + 人工确认**，不阻断。阻断要非常克制：阻断太多会导致日报经常卡住、大家绕开质量平台。

**波动检测**：行数、良率、bin 占比做同比（上周同日）、环比、3σ（近 30 天移动均值 ± 3σ）检测；注意半导体有“产品切换、产能爬坡、PM 保养日”等正常波动，规则要按产品/区域分组，并支持维护窗口静默。

**DQC 嵌入调度**：每个关键表的产出任务后挂“后置校验节点”，强规则失败则节点失败、下游不触发；弱规则写结果表并告警。质量结果汇总成 **表级质量分**（例如按规则权重扣分），在数据地图展示，作为“数据是否可用”的信号。

**数据兜底方案（多级降级）**：
1. 一级：上游部分迟到 → 按已到数据发布，报表显著标注“数据完整度 97%，缺失 lot 清单见附表”。
2. 二级：当天数据强规则失败 → 不发布新数据，保留上一可用快照（StarRocks 中用版本化分区或视图切换），标注“数据截至前一日”。
3. 三级：需人工修正 → 走 **手工修正通道**（修正申请 → 审批 → 修正 SQL/补录文件 → 自动重跑 → 审计日志），严禁直接在生产表 update。所有修正可追溯到人、时间、原因。

### 4.5 容错治理清单

| 风险 | 机制 |
| :--- | :--- |
| 任务重跑造成重复 | 分区 `INSERT OVERWRITE`、主键表覆盖、Stream Load label 去重；禁止 `INSERT INTO` 追加到无主键明细表 |
| 中途失败 | 断点续跑：DAG 从失败节点重跑；长任务拆小（按产品/按小时），失败只重跑子分区 |
| 上游延迟 | 就绪检测 + 超时降级（用上一版本数据并标注）+ 延迟告警到上游责任人 |
| Flink 作业故障 | checkpoint 自动恢复；变更前打 savepoint；状态算子设置稳定 `uid`，保证升级后状态可恢复；状态 schema 演进用兼容类型（POJO/Avro） |
| Kafka 积压 | 先判断是消费慢还是生产突增：扩分区 + 扩并行度（分区数是并行度上限）、临时降级（FDC 先只算关键参数特征）、限流回放 |
| 回刷影响当天 | 回刷走独立队列/任务组、低优先级、错峰执行 |

### 4.6 核心监控指标（SLA 黄金指标）

| 层级 | 指标 | 告警阈值示例 |
| :--- | :--- | :--- |
| 任务级 | 成功率、执行时长 vs 历史基线、关键链路完成时间 vs SLA 基线 | 时长 > 历史 P90 × 1.5；基线余量 < 30 分钟 |
| 数据级 | 新鲜度（max(event_time) 与当前差）、行数波动、文件到达率、quarantine 积压数 | 新鲜度 > 10 分钟；隔离区 > 0 持续 1 小时 |
| Kafka | consumer lag（条数与时间）、分区 lag 偏差、Under-Replicated Partitions | lag 时间 > 5 分钟；单分区 lag > 均值 5 倍 |
| Flink | checkpoint 时长/失败次数、背压比例、重启次数、watermark 延迟 | 连续 3 次 checkpoint 失败；背压 > 50% 持续 10 分钟 |
| StarRocks | 导入失败率、tablet 版本数、compaction score、查询 P99、FE/BE 存活 | 导入失败 > 0；compaction score 持续升高 |
| HDFS/对象存储 | 小文件数量、目录文件数、NameNode RPC 延迟 | 单分区文件数 > 阈值 |

---

## 5. 生产异常故障深度排查与根因分析

> [!NOTE] 案例性质说明：本节 6 个故障均为基于业界常见问题的 **教学推演案例**，不是长鑫或候选人的真实事故。面试时可借用其“定位思路与治理框架”，讲自己的故障时请替换为真实经历。

### 5.1 故障处置总流程与排查决策树

处置四步：**止血 → 定位 → 恢复 → 复盘**。止血优先于定位：先保证日报/看板不给出错误结论（暂停发布、切上一快照、标注延迟），再慢慢找根因。

```mermaid
flowchart TD
    A["告警: 报表延迟 / 数据异常 / 作业失败"] --> B{"是延迟还是数据错?"}
    B -->|"延迟"| C{"卡在哪一层?"}
    C -->|"源端"| C1["CDC 延迟 (大事务/归档) / 文件未到 (设备离线/网络)"]
    C -->|"Kafka"| C2["lag 分布: 全分区高=消费能力不足; 个别分区高=倾斜"]
    C -->|"Flink"| C3["背压源头算子 / checkpoint 超时 / 频繁重启"]
    C -->|"调度"| C4["Worker 打满 / 任务组排队 / 依赖未就绪"]
    C -->|"StarRocks"| C5["导入失败 (版本过多) / compaction 落后 / 查询慢"]
    B -->|"数据错"| D{"错的形态?"}
    D -->|"数量翻倍/偏多"| D1["重复文件 / 重复消费 / 追加写非幂等"]
    D -->|"数量偏少"| D2["迟到未回刷 / 半写入文件 / 过滤条件 / 解析失败进隔离区"]
    D -->|"日期错位"| D3["时区 / 工厂日切日口径"]
    D -->|"值异常"| D4["单位/格式版本变化 / BIN 映射缺失"]
```

### 5.2 六个生产故障复盘（教学推演）

**故障一：Flink 写 StarRocks 报 “too many versions”，导入失败、看板停更**
- **现象**：实时 WIP/设备状态看板停止更新，Flink 作业反复重启，Sink 报错提示 tablet 版本数超限。
- **影响**：产线主管看到的 WIP 数据停留在 40 分钟前，调度决策（派工）参考了过期数据。
- **定位**：查看 StarRocks 导入频率与 compaction 指标：Flink checkpoint 间隔被调成 5 秒，且 Sink 并行度 32，表分区 × 分桶多，每次 checkpoint 每个 tablet 产生一个新版本，compaction 跟不上，版本数迅速堆积到上限。
- **止血**：调大 checkpoint 间隔到 60 秒，Sink 侧开启攒批（按条数/字节/时间刷写），降低 Sink 并行度；必要时临时提高 compaction 线程。
- **根治**：重新评估“分钟级”需求，看板实际只需 1 分钟刷新；分桶数按数据量重新设计（避免过多小 tablet）；实时写入统一走攒批 + 主键表。
- **预防**：新实时作业上线评审项增加“导入频率 × tablet 数”估算；监控 tablet 最大版本数与 compaction score，提前告警。

> [!WARNING] 待核实：StarRocks 单 tablet 最大版本数参数（如 BE 配置 `tablet_max_versions`）的名称与默认值、以及 3.x 中主键表导入版本合并行为，需以所用版本文档为准；Doris 对应参数为 `max_tablet_version_num`，默认值随版本变化。

**故障二：Oracle CDC 遇大事务，WIP 数据延迟数小时**
- **现象**：凌晨 2 点后实时 WIP 看板与 MES 不一致，CDC 延迟指标从秒级涨到 3 小时；连接器内存告警。
- **影响**：夜班 WIP 报表不可信，早会 WIP 盘点数据延迟。
- **定位**：与 DBA 核对发现 MES 夜间归档作业在一个事务里更新/删除数百万行；LogMiner 模式需要缓存未提交事务，事务提交后瞬时洪峰，CDC 与下游一起被打满；同时归档日志切换频繁、挖掘速度跟不上。
- **止血**：临时对归档表在 CDC 中过滤（归档表本来就不需要实时）；扩大 Flink 下游并行度消化洪峰；向业务通报 WIP 看板延迟。
- **根治**：推动 MES 侧把归档作业改为分批提交（每批 1~5 万行）；CDC 只订阅必要表；为大事务配置合理的事务缓冲与超时策略；评估 XStream/日志解析方案。
- **预防**：与 DBA 建立“大批量变更提前通知”机制；CDC 延迟（源端 SCN/提交时间与处理时间之差）纳入核心监控；大事务行数阈值告警。

**故障三：测试文件重复上传，良率“翻倍”/分母膨胀**
- **现象**：某产品昨日 CP 良率报表中 gross die 是平时 2 倍，部分 wafer 良率计算出 >100% 或 bin 分布异常。
- **影响**：良率日报发出后被良率工程师发现，报表撤回；影响数据团队信誉。
- **定位**：测试机网络中断后人工补传，同一批 STDF 被以不同文件名再传了一次；采集器以“文件名”判重，没有内容指纹；DWD 用 `INSERT INTO` 追加，汇总时同一 die 被计两次。
- **止血**：撤回报表并公告；按 md5 识别重复文件，删除重复批次，对受影响分区重跑 DWD→ADS。
- **根治**：判重改为 **内容 md5 + 业务键(lot, wafer, test_seq)**；DWD 改为主键覆盖；DQC 增加强规则“同一 wafer 测试 die 数 ≤ gross die × 测试次数”和“唯一性校验”，失败阻断发布。
- **预防**：接入规范明确“所有加载必须幂等”；上线前做“同一文件重放 3 次结果不变”的测试用例。

**故障四：上游时区错误，工厂日错位**
- **现象**：日报中 0:00~8:00 的测试数据被计入前一日（或后一日），日产出量和良率与 MES 报表对不上。
- **影响**：产能日报与 MES 系统差异，跨部门对账争议。
- **定位**：某量测系统升级后时间字段由本地时间改为 UTC 输出；CDC 转换 `TIMESTAMP` 时又按 JVM 默认时区处理；同时工厂日以 8:00 切日，三者叠加导致错位。
- **止血**：对受影响时间段做时间修正并回刷相关分区，日报标注修订。
- **根治**：ODS 保留原始时间 + 原始时区标识，DWD 统一转换为工厂本地时间并派生 `fab_date`、`shift`；工厂日口径写入公共维度 `dim_fab_calendar`，所有任务引用同一维表，禁止各自硬编码切日。
- **预防**：DQC 增加“按小时分布与历史对比”“测试时间不早于投片、不晚于当前”规则；源系统变更纳入接入变更评审。

**故障五：调度 Worker 被大任务打满，早 8 点良率日报延迟**
- **现象**：7:50 基线告警，日报链路 DWS 任务一直“等待调度”。
- **影响**：良率早会推迟或使用前一日数据。
- **定位**：有人在凌晨发起了 90 天的历史补数（并行模式），几十个大 Spark 任务占满了同一个 Worker 分组与 YARN 队列；日报任务与补数任务无优先级区分。
- **止血**：暂停补数工作流，手动提升日报链路优先级并重跑；必要时临时扩容 Worker。
- **根治**：日报核心链路使用专用 Worker 分组 + 专用资源队列；补数统一用 **任务组** 限并发、走低优先级队列、限制在白天低峰窗口；补数需要审批。
- **预防**：SLA 基线监控提前预警（如 6:30 DWS 未完成即告警）；补数 SOP 写入运维手册。

**故障六：Kafka 分区倾斜，FDC 数据延迟**
- **现象**：FDC 特征看板部分机台延迟 30 分钟，其余正常；consumer lag 集中在 2 个分区。
- **影响**：刻蚀区某机台 FDC 异常告警滞后，存在漏拦截风险。
- **定位**：topic 以 `equipment_type` 作为分区键，某类高频刻蚀机台数量多、采样频率高，大量数据落在少数分区；Flink 对应 subtask 背压。
- **止血**：临时增加消费并行度无效（分区内串行），改为对热点分区数据在 Flink 中先 rebalance 再计算（牺牲顺序前先确认特征计算只需机台内有序 → 二次 keyBy 到 `equipment_id+chamber_id`）。
- **根治**：分区键改为 `equipment_id + chamber_id`，扩分区（注意扩分区会改变 key → 分区映射，需在低峰切换并处理顺序）；FDC 在边缘侧先降采样/按 step 聚合，降低原始流量。
- **预防**：接入评审估算每个分区键的流量分布；监控“分区 lag 偏差”而不仅是总 lag。

### 5.3 复盘模板（5 Whys）

```markdown
# 故障复盘：<标题>（P1/P2/P3）
- 时间线：发现 → 响应 → 止血 → 恢复（精确到分钟）
- 影响范围：哪些报表/看板/下游、影响时长、是否给出错误结论
- 直接原因：
- 5 Whys：为什么数据重复？→ 为什么判重失效？→ 为什么按文件名判重？→ 为什么没有幂等测试？→ 为什么接入规范没要求？
- 根本原因（技术 / 流程 / 管理）：
- 改进项（Owner + 截止日期 + 验收标准）：短期止血、长期根治、监控补齐、规范更新
- 经验沉淀：更新接入规范 / 运维手册 / DQC 规则库
```

---

## 6. 技术选型对比、架构演进与成本ROI

### 6.1 DolphinScheduler vs Airflow

| 维度 | DolphinScheduler 3.2+ | Airflow 2.x/3.x |
| :--- | :--- | :--- |
| 架构 | Master/Worker 去中心化，注册中心（ZooKeeper 等）做服务发现与故障转移，元数据存 MySQL/PostgreSQL | Scheduler + Executor（Local/Celery/Kubernetes）+ Webserver/API Server + 元数据库；3.x 拆分出 DAG Processor、Triggerer 等组件 |
| 定义方式 | 可视化拖拽为主，也支持 Python SDK（PyDolphinScheduler） | DAG as code（Python），天然 Git 化、可测试 |
| 依赖 | 工作流内 DAG + Dependent 节点做跨工作流/跨项目依赖 | DAG 内依赖；跨 DAG 用 ExternalTaskSensor 或数据感知调度（Dataset/Asset） |
| 数据就绪 | 依赖节点 + 自定义 Shell/SQL 检查节点 | Sensor（reschedule/deferrable 模式）、Asset 事件触发 |
| 补数 | 内置“补数”：选日期范围、串行/并行、并行度 | catchup（自动补历史调度）+ backfill（CLI/3.x 由调度器管理） |
| 限流 | 任务组（Task Group）并发控制、Worker 分组、任务优先级 | Pool、priority_weight、并发参数 |
| 多租户/权限 | 项目、租户、资源中心、告警组较完善，适合中文团队与业务方自助 | 权限基于 RBAC，多租户能力相对弱 |
| 适合团队 | SQL/数仓开发为主、需要可视化运维和业务自助 | 工程能力强、偏代码化与 CI/CD 的团队 |

> [!WARNING] 待核实：Airflow 3.x 对 backfill 的实现（由调度器管理、支持 UI/API 触发）及 Dataset 更名为 Asset 等变化，DolphinScheduler 3.2+ 注册中心可选实现（ZooKeeper/etcd/JDBC），请以各自官方发布说明为准。

**选型理由（面试表达）**：如果团队以 SQL 数仓开发为主、任务量大、需要运维人员可视化补数和业务方自助，选 DolphinScheduler（国内制造业落地多，中文社区活跃，任务组/补数开箱即用）；如果团队偏平台工程、希望所有 DAG 代码化走 Code Review 和 CI，选 Airflow。我在瑞纳用的是 DolphinScheduler（技术栈已确认），可以讲“为什么它适合数据中台产品化：可视化、租户隔离、补数”。

### 6.2 CDC 工具对比

| 工具 | 机制 | 优点 | 缺点 |
| :--- | :--- | :--- | :--- |
| Flink CDC 3.x | 内嵌 Debezium 引擎，增量快照，支持 YAML pipeline 整库同步 | 全量+增量无锁切换、直接在 Flink 内清洗写 StarRocks/Paimon，链路短 | Oracle 源依赖 LogMiner，性能受限；版本演进快 |
| Debezium + Kafka Connect | 读日志写 Kafka | 解耦、多消费方复用、生态成熟 | 多一套 Connect 集群运维 |
| Oracle GoldenGate (OGG) | 商业日志复制 | 对 Oracle 支持最好、大事务与高吞吐表现稳定 | 授权费用高、需要专门运维 |

**半导体场景建议**：MES 是核心生产系统，若厂内已有 OGG 授权与 DBA 运维能力，优先复用 OGG → Kafka，稳定性最好；否则 Flink CDC/Debezium，但必须和 DBA 一起评估归档日志量与 LogMiner 开销。

### 6.3 成本与 ROI 思考

- **实时 vs 离线成本**：实时作业 7×24 占用资源，按“业务价值是否需要分钟级”分级：WIP/设备/FDC/SPC 需要实时；CP/WAT 良率日报 T+1 足够，用离线即可。不要把所有表都做实时。
- **FDC 原始 trace 存储**：高频 trace 是数据量大头，策略是 **特征进热存（StarRocks），原始降采样进湖，全量原始冷存（对象存储低频层）并设生命周期**。
- **质量体系 ROI**：一次重复文件导致的良率误报，可能让工艺团队花几天排查一个不存在的问题；DQC 和幂等设计的投入远低于一次误判的成本。

---

## 7. 技术经理与架构师实战管控（SOP与规范）

### 7.1 《数据接入规范》目录骨架（JD 要求编写）

```markdown
1. 总则：适用范围、接入原则（不丢不重、幂等、可追溯、最小侵入源系统）
2. 接入申请与评审：需求方、数据Owner、时效等级、数据量与峰值估算、安全等级
3. 数据库接入：CDC 前置条件（归档/补充日志/账号权限）、抽取窗口、禁止全表扫描生产库、DDL 变更通知流程
4. 消息接入：Topic 命名、分区键选择与流量估算、消息 Envelope 与 schema 版本、保留时长
5. 文件接入：目录约定、完成标记/校验和、文件命名规则、编码、格式版本登记、指纹表、隔离区与处理 SLA
6. 时间与编码规范：时区统一、工厂日/班次口径、主键与业务键规则（lot/wafer/die）
7. ODS 落地规范：原始保留、技术字段（ingest_time、source、file_md5、parser_version）、分区与生命周期
8. 质量规则：接入必配规则（唯一性、完整性、及时性）、强弱规则定义
9. 上线检查清单：重放测试、迟到测试、异常文件测试、监控告警配置、运维手册登记
10. 变更与下线：源系统变更通知、字段变更兼容、下线审批
```

### 7.2 《数仓运维手册》目录骨架

```markdown
1. 系统清单与架构图：组件版本、部署拓扑、责任人
2. 值班制度：值班表、告警分级（P1/P2/P3）、响应时限与升级路径
3. 日常巡检：调度成功率、SLA 基线、Kafka lag、Flink checkpoint、StarRocks 导入与 compaction、存储水位、隔离区积压
4. 标准操作：补数/回刷 SOP、Flink 作业升级（savepoint）SOP、Kafka 扩分区 SOP、StarRocks 扩缩容与 schema change SOP
5. 常见故障处置手册（Runbook）：每类故障的现象、检查命令/看板、止血动作、回滚方式
6. 降级预案：上游延迟、强规则失败、集群故障时的发布策略与通告模板
7. 手工修正通道：申请、审批、执行、审计
8. 复盘制度与模板、改进项跟踪
9. 联系人：源系统 Owner（MES/EAP/YMS/测试工程）、DBA、基础设施
```

### 7.3 告警分级与值班

| 级别 | 定义 | 示例 | 响应 |
| :--- | :--- | :--- | :--- |
| P1 | 核心报表错误或核心实时看板中断 | 良率日报数据错误、WIP 看板中断 > 15 分钟 | 15 分钟内响应，电话升级，负责人到场 |
| P2 | 核心链路有延迟风险或非核心报表异常 | SLA 基线余量不足、Kafka lag 持续上升 | 30 分钟内响应 |
| P3 | 弱规则告警、单个非关键任务失败 | 某机台数据量环比下降 | 工作时间处理 |

治理告警疲劳：告警必须有 Owner 和处置手册链接；同类告警合并；一周无人处理的告警要么调阈值要么删除。

### 7.4 补数/回刷 SOP 与调度雪崩治理

- **补数 SOP**：①明确影响范围（分区清单来自 file_registry/CDC 变更范围）；②评估资源与对 SLA 的影响，申请审批；③使用专用任务组/低优先级队列，按日期串行或有限并行；④补数后跑 DQC 与对账；⑤通知下游与报表使用方“数据已修订”。
- **雪崩治理**：避免所有任务都定在 0:00 触发（错峰、按依赖就绪触发）；任务组限制同类任务并发；核心链路专用 Worker 分组；失败重试设置退避与最大次数，避免外部系统故障时集中重试放大压力。

### 7.5 变更红线

- 禁止在生产库上执行未评审的全量抽取；禁止直接修改生产数仓表数据（只能走修正通道）。
- Flink 作业升级必须先打 savepoint，算子必须有稳定 `uid`；不兼容状态变更需评审回滚方案。
- 解析器升级必须做历史文件回归（抽样旧格式文件，比对解析结果）。
- 交接班/早会前（如 6:00~9:00）冻结非紧急变更。

### 7.6 怎么讲自己的经历（候选人提示）

> [!IMPORTANT]
> 以下仅为“表达框架”，事实以 [PROFILE_FACTS.md](../PROFILE_FACTS.md) 为准。已确认：瑞纳智能大数据部门负责人，从 0 到 1 做数据中台产品，技术栈 Flink + Kafka + Spark + Doris + Paimon + DolphinScheduler；思科做视频会议室数据采集、计算和存储，技术栈 Flink + Spark + Kafka + HBase。**没有半导体经验、没用过 StarRocks**，要坦诚并强调迁移能力。

- **瑞纳 → 半导体映射**：供暖设备/换热站的测点数据 ≈ 产线机台 FDC/设备状态数据（高频时序、设备维度、乱序与断点续传）；DolphinScheduler 编排离线批处理 ≈ 良率日报链路；Paimon 做流批一体 ≈ ODS/DWD 底座；Doris ≈ StarRocks（同源 MPP 架构，主键模型、Stream Load、物化视图概念相通）。
  - 可讲素材：接入了哪些数据源【待你填写：设备数/测点数/日数据量】；如何处理设备数据乱序与重复【待你填写：具体做法】；DolphinScheduler 上多少工作流、如何做补数【待你填写】。
- **思科 → 半导体映射**：视频会议室设备数据的采集 → 计算 → 存储（Kafka 采集、Flink 实时、Spark 离线、HBase 存储）≈ EAP/FDC 设备事件链路。
  - 可讲素材：数据规模与延迟要求【待你填写】；你负责的模块和遇到的难点【待你填写】。
- **话术**：“我没有做过半导体，但设备数据接入的核心问题是相同的：乱序、重复、迟到、设备时钟不准、高频数据降采样、批流口径一致。半导体额外的是文件型测试数据和 lot/wafer/die 层级，我已经按这个思路梳理过 STDF 接入的完整性判定和幂等设计。”

---

## 8. 互联网大厂高频面试真题库

> 说明：标注“公开面经考点”的题目对应大厂数仓/实时开发面试中反复出现的通用考点（不附具体帖子链接）；标注“延伸题（本库设计）”的题目结合长鑫 JD 与半导体场景设计。

1. **Q1**：设计 CP/WAT 测试文件（STDF/CSV）的接入链路，如何保证不丢、不重、可回灌？（延伸题（本库设计））
2. **Q2**：Flink 写 StarRocks/Doris 如何保证端到端 exactly-once？和“至少一次 + 主键幂等”怎么选？（公开面经考点）
3. **Q3**：实时链路中迟到数据和乱序怎么处理？怎么保证良率日报最终准确？（公开面经考点）
4. **Q4**：DolphinScheduler 和 Airflow 怎么选？补数/回刷怎么设计才不影响当天日报？（延伸题（本库设计））
5. **Q5**：调度任务失败或上游延迟时，如何做容错和 SLA 保障（例如早 8 点良率日报必须产出）？（公开面经考点）
6. **Q6**：半导体数仓的数据质量体系怎么建？哪些规则必须阻断，哪些只告警？出问题如何兜底？（延伸题（本库设计））
7. **Q7**：讲一次你处理过的线上数据故障：现象、定位、止血、根治、复盘。（公开面经考点）
8. **Q8**：Kafka 积压、Flink 反压如何排查和处理？以 FDC 高频数据为例。（公开面经考点）

---

## 9. 结构化深度参考答案

### 题目1　CP/WAT 测试文件接入链路：不丢、不重、可回灌

#### 简洁回答

我会把链路分成五段：**完整性判定 → 指纹登记 → 并行解析 + 隔离区 → 幂等加载 → 就绪通知与回刷**。不丢靠完成标记/校验和、到达率对账（MES 出站 wafer 应测清单 vs 实到文件）和隔离区 SLA；不重靠内容 md5 指纹表加业务主键 `(lot, wafer, test_seq, die)` 覆盖写；可回灌靠 ODS 保留原始文件与解析版本、全链路分区/主键覆盖，任意分区可重跑。

#### 深入回答

- **完整性判定**：首选上传方写 `.done` 或 tmp→rename，其次 md5 校验文件，兜底“大小与修改时间 N 秒稳定”，解析时再做结构校验（STDF 必须 MIR 开头、MRR 结尾，WRR 中的 die 数与 PRR 数一致）。
- **指纹与版本**：`file_registry` 记录 md5、路径、大小、业务键、状态机（ARRIVED → PARSING → LOADED / QUARANTINED / DUPLICATE）。同 md5 直接丢弃计数；同业务键不同 md5 视为重测或重传覆盖，按 test_seq 判定。
- **解析**：按文件并行，解析器按测试机类型 + 程序版本选映射配置；未知版本、截断文件、必填缺失进 quarantine，不阻塞其他文件。
- **加载**：ODS 主键表覆盖；DWD 合成 final bin 时按坐标取最终结果，first-pass 与 final 双口径。
- **不丢的闭环**：每天对账“MES 已出站且路线上需要 CP 的 wafer”vs“实到并加载的 wafer”，缺失清单推给测试工程追文件。
- **迟到与回灌**：迟到文件落入历史分区，登记受影响分区，调度每天自动回刷过去 N 天变更分区，报表标注修订。

#### 架构师/技术管理视角

这条链路的难点不是技术而是 **跨团队约定**：完成标记、文件命名、格式版本要和设备/测试工程团队写进《接入规范》，否则数仓永远在“猜”。我会把到达率、隔离区积压、重复文件数做成接入质量看板，按测试区域/机台给源头团队看，让问题在源头解决。验收标准是“同一文件重放 3 次结果不变、删除一片 wafer 后补传能自动回刷、未知格式不会污染数据”。

### 题目2　Flink 到 StarRocks/Doris 的 exactly-once

#### 简洁回答

两条路：一是 **2PC 事务写入**——Flink checkpoint 时 Sink 预提交 Stream Load 事务，checkpoint 完成后提交，label 保证同一批次不重复；二是 **至少一次 + 主键表幂等 upsert**，重放的数据按主键覆盖。WIP、设备状态这类“最新状态”我优先选第二种，延迟低、简单；对必须严格不重的追加型明细（没有天然主键）才用 2PC。

#### 深入回答

- 端到端 exactly-once 要三段都满足：Source 可重放（Kafka offset 存进 checkpoint）、内部状态一致（checkpoint barrier 对齐）、Sink 事务或幂等。
- 2PC 机制：预提交的数据对查询不可见，commit 在 `notifyCheckpointComplete` 后执行；作业失败从上一个 checkpoint 恢复，未提交事务 abort，已提交事务因 label 已存在而不会重复写。
- 代价：可见延迟 ≥ checkpoint 间隔；checkpoint 太频繁会让每个 tablet 版本过多、compaction 跟不上（见故障一）；事务超时要大于 checkpoint 间隔 + 超时时间，否则事务被服务端回收。
- 幂等路线的前提：写入是覆盖语义；乱序用版本列条件更新（StarRocks 主键表条件更新、Doris sequence 列、Paimon `sequence.field`）防止旧值覆盖新值；聚合类结果改成“明细进表、查询时聚合”或“按窗口主键覆盖”。

> [!WARNING] 待核实：StarRocks 主键表“条件更新（merge_condition）”在不同导入方式（Stream Load/Flink Connector）中的支持范围与限制，需以所用版本文档为准。

#### 架构师/技术管理视角

我的选型原则是 **“能用幂等解决就不用分布式事务”**：事务链路越长，故障面越大、运维越难。平台层面统一提供两种 Sink 模板并规定适用场景，强制配置 label 前缀规范（作业名 + 表名，防止不同作业 label 冲突），并把导入频率、tablet 版本数纳入上线评审和监控。我在瑞纳用的是 Flink + Doris，可以讲 Doris 2PC/Unique 模型的实际选择【待你填写：当时选了哪种、为什么】。

### 题目3　迟到与乱序处理，保证日报准确

#### 简洁回答

实时层用 **事件时间 + watermark + allowed lateness + 侧输出** 处理乱序和适度迟到，结果写主键表可更新；超出容忍的迟到数据进入迟到表。日报以 **离线 T+1 为准**：离线按事件时间分区重算，并自动回刷“有迟到数据的历史分区”，再做实时 vs 离线对账。实时叫“初步数”，离线叫“正式数”。

#### 深入回答

- watermark 的乱序容忍按实测延迟分布（P99）设定，并开启空闲源检测；设备时钟漂移大的源按设备维度修正或用接收时间兜底。
- allowed lateness 期间窗口会重复触发更新，下游必须是 upsert；超过后进侧输出，写 `late_events` 表。
- 文件型迟到（几天后到）不走实时窗口，直接由 file_registry 记录影响分区，调度触发离线增量回刷。
- 日报准确性：DQC 校验“当天到达率”，未达标时日报按已到数据发布并标注完整度，或等待到截止时间；之后到达的数据回刷并发修订通知。
- 对账：每天比对实时结果与离线结果（wafer 数、良率），差异率作为实时链路 KPI。

#### 架构师/技术管理视角

关键是 **和业务约定口径**：日报以什么时间点的数据为准、允许修订到几天前、修订如何通知。我会推动业务方签字确认“截止时间 + 修订窗口（如 7 天）”，超过窗口的迟到数据只进明细不改历史报表，避免历史良率反复变化引起争议。

### 题目4　DolphinScheduler vs Airflow，补数如何设计

#### 简洁回答

以 SQL 数仓开发为主、需要可视化运维和补数、任务量大、多项目多租户的团队选 DolphinScheduler；以平台工程为主、希望 DAG 代码化走 CI/CD 的团队选 Airflow。补数设计核心是：**受影响分区自动识别 + 幂等任务 + 隔离资源 + 审批 + 补数后校验通知**。

#### 深入回答

- DolphinScheduler：Master/Worker 去中心化，注册中心做故障转移；内置补数（日期范围、串行/并行、并行度）、Dependent 跨工作流依赖、任务组并发控制、Worker 分组与环境隔离、告警组。
- Airflow：Python DAG，Scheduler 解析 DAG 并交给 Executor；catchup 自动补漏跑的调度区间，backfill 指定区间重跑；Sensor 用 reschedule/deferrable 模式避免长期占用 worker slot；pool 限并发。
- 补数前提是每个任务按“调度日期参数”处理对应分区并覆盖写，这样补数就是安全的重放。
- 隔离：补数工作流使用独立任务组（并发上限）+ 低优先级资源队列 + 避开日报窗口；按日期串行可减少资源峰值，按日期并行更快但要限并发。

#### 架构师/技术管理视角

工具选型要看 **团队结构和运维模式**，而不是谁“更先进”。我在瑞纳数据中台选 DolphinScheduler，是因为要给客户提供统一 Web 界面独立使用，可视化和租户能力更重要【待你填写：当时的具体考量】。补数流程上我会设“补数审批 + 影响评估”，因为历史上最常见的日报延迟就是有人凌晨发起大范围补数（见故障五）。

### 题目5　调度失败与上游延迟的容错及 SLA 保障

#### 简洁回答

三层保障：**事前** 用 SLA 倒推基线、核心链路专用资源与优先级；**事中** 任务幂等可安全重试、数据就绪触发、基线预警提前发现延迟；**事后兜底** 超时则降级发布（已到数据 + 完整度标注，或上一可用快照）并通知业务，同时复盘。

#### 深入回答

- **基线倒推**：8:00 日报 ← 7:30 ADS ← 6:30 DWS ← 5:00 DWD ← 4:00 ODS 截止；每个节点设预计完成时间，基线监控按历史时长预测“按当前进度会不会破线”，提前 1~2 小时预警。
- **失败重试**：重试次数 + 间隔退避；区分可重试错误（网络、资源不足）与不可重试错误（SQL 语法、强规则失败），后者立即告警人工。
- **幂等与断点续跑**：分区覆盖写，失败从失败节点续跑；长任务按产品/小时拆分，减少重跑代价。
- **上游延迟**：就绪检测带超时，超时后走降级分支：发布已到数据并标注缺失清单，或保持上一版本；向上游 Owner 自动发延迟告警。
- **资源保障**：核心链路专用 Worker 分组/队列，补数和探索任务限流；调度错峰，避免 0 点雪崩。

#### 架构师/技术管理视角

SLA 不是数仓单方面能保证的，要和上游（MES/测试工程）签 **上游数据到达 SLA**，和下游签 **报表产出 SLA 与降级口径**。我会每周看 SLA 达成率与破线原因 Top N，持续消除最长关键路径（例如把一个 2 小时的大任务拆成可并行的子任务）。这种“基线 + 降级 + 复盘”的闭环比单纯加机器更有效。

### 题目6　半导体数仓质量体系：规则、阻断与兜底

#### 简洁回答

按六维度建规则：完整性（lot 的 wafer 数与 MES 一致、文件到达率）、唯一性（die 级主键无重复）、准确性（die 数 = gross die、良率 ∈ [0,1]、WAT 参数在物理范围）、一致性（MES 出站 vs 测试 wafer 对账、汇总 = 明细）、及时性（分区就绪时间、Kafka lag）、有效性（BIN 在定义表中、测试时间不早于投片）。**结果一定错的规则阻断，可能异常的规则告警**；兜底是多级降级 + 上一快照 + 可审计的手工修正通道。

#### 深入回答

- 强规则（阻断）：唯一性、跨系统对账不平、良率越界、汇总与明细不一致、未知 BIN 占比超阈值。
- 弱规则（告警）：行数/良率同比环比与 3σ 波动、单机台数据量骤降、及时性预警。规则按产品/区域分组并支持维护窗口静默，减少误报。
- DQC 嵌入调度：关键表产出后挂校验节点，强规则失败则节点失败、下游不跑；结果写质量结果表，形成表级质量分。
- 对账平台：定义对账对（源系统 vs 数仓、实时 vs 离线、上层 vs 下层），每日自动跑，差异明细可下钻到 lot/wafer。
- 兜底：部分迟到 → 发布 + 标注完整度；强规则失败 → 保留上一可用快照；修正 → 申请审批、自动重跑、审计留痕。

#### 架构师/技术管理视角

质量体系成败在 **规则 Owner 和告警治理**：每条规则要有业务 Owner（良率工程/测试工程）确认阈值，否则会被当成“数据团队的噪音”。我会把阻断规则控制在少而精，定期复盘误报率；把质量分、对账差异率作为数据团队 KPI 公开，让业务方信任数据。参考 [质量与血缘](../02-data-platform/03-quality-lineage.md) 的通用框架，再落到半导体规则。

### 题目7　讲一次你处理过的线上数据故障

#### 简洁回答

用 **STAR + 故障四步** 结构，2 分钟讲完：背景（什么系统、什么数据、影响谁）→ 现象与影响 → 我如何定位（看了哪些指标、排除了什么）→ 止血动作 → 根治方案 → 复盘后做了哪些机制改进（监控、规范、自动化）。重点突出“先止血、数据可信优先、机制化预防”。

#### 深入回答

回答框架（请用真实经历填写，以下是占位）：
- **背景**：在瑞纳智能数据中台（或思科视频会议室数据链路）中，【待你填写：哪条链路，Flink/Kafka/Spark/Doris/Paimon/DolphinScheduler 中的哪部分】。
- **现象与影响**：【待你填写：例如报表延迟/数据重复/作业失败，影响了哪些用户、多长时间】。
- **定位过程**：【待你填写：先看的监控，例如 Kafka lag、Flink 背压与 checkpoint、Doris 导入日志、调度日志；如何缩小范围】。
- **止血**：【待你填写：例如暂停发布、回退版本、扩并行度、跳过坏数据进隔离】。
- **根治**：【待你填写：代码/配置/架构改动】。
- **复盘与预防**：【待你填写：新增了什么监控/规则/规范，后续是否再发生】。

> [!IMPORTANT]
> 请务必用自己在瑞纳或思科的真实事件替换占位；如果细节记不清，宁可说“量级大约在……，具体数字我需要回忆”，也不要编造。可借鉴第 5 节的推演案例来组织语言，但不要把推演案例说成亲身经历。

可讲方向提示（需你确认是否真实发生过）：Flink 作业 checkpoint 超时/状态过大、Kafka 消费积压、Doris 导入失败或版本过多、DolphinScheduler 任务失败或补数冲突、设备数据乱序/重复导致指标异常、时区问题。

#### 架构师/技术管理视角

面试官想听的是 **稳定性思维**：你是否区分止血与根治、是否关注“数据错了比数据晚了更危险”、是否把个人经验沉淀为团队机制（Runbook、DQC 规则、上线检查清单）、是否组织了无责复盘。作为负责人，还可以讲你如何对外沟通（通报业务方、给出恢复时间预估）和如何跟踪改进项落地。

### 题目8　Kafka 积压 / Flink 反压排查（FDC 高频数据）

#### 简洁回答

先看 **lag 分布**：所有分区都积压 → 消费能力不足或生产突增；个别分区积压 → 分区倾斜。再看 Flink **背压源头**：找到第一个“不背压但下游背压”的算子，判断是计算慢、状态访问慢、数据倾斜还是 Sink 写不动。处理顺序：止血（扩并行度/临时降级/限流）→ 根治（改分区键、预聚合、优化 Sink 攒批、边缘降采样）。

#### 深入回答

- **Kafka 侧**：对比生产速率与消费速率；检查分区数是否限制并行度（Flink Source 并行度 > 分区数无意义）；检查分区键分布与单分区流量；Broker 磁盘/网络是否打满。
- **Flink 侧**：Web UI/指标看 backpressure、busy time、checkpoint 时长与对齐时间；某个 subtask 记录数显著高于其他 → 倾斜，用二次 keyBy（`equipment_id + chamber_id`）或局部预聚合；RocksDB 状态访问慢 → 调整状态 TTL、增量 checkpoint、内存配置；Sink 慢 → 攒批、增加 Sink 并行度、检查 StarRocks 导入与 compaction。
- **checkpoint 受反压影响**：对齐时间长导致 checkpoint 超时，可考虑非对齐 checkpoint 或 buffer debloating，但先解决根因。
- **FDC 特有**：trace 采样频率高（可达每秒多点 × 数百参数），优先在边缘/接入侧按 step 聚合特征，原始 trace 降采样后再进 Flink；告警类计算只取关键参数，其余离线批处理。
- **积压恢复**：扩容后追数阶段注意下游 StarRocks 写入压力，限速回放；若业务只关心最新状态（设备状态），可评估跳过过期数据直接从最新 offset 消费，再离线补全历史。

#### 架构师/技术管理视角

容量问题要靠 **事前评估 + 分级降级**：接入评审时估算每个分区键的峰值流量；定义降级顺序（先保 SPC/FDC 告警，再保 WIP，最后是看板类聚合）。思科视频会议室数据链路用过 Flink + Kafka【待你填写：是否遇到过积压，如何处理】，可以作为类比素材，但细节必须真实。可延伸阅读 [Flink 反压与 Watermark](../01-bigdata/01-flink/03-flink-backpressure-watermark.md)、[Kafka 架构与吞吐](../01-bigdata/02-kafka/01-kafka-architecture-throughput.md)。

---


## 10. 知识自检与口述推演清单

### 10.1 核心机制与白板推演自检

- [ ] **STDF/CSV 文件接入状态机**：能否脱稿在白板上画出 `ARRIVED → PARSING → LOADED / QUARANTINED / DUPLICATE` 状态流转，并讲清“完整性判定（`.done`/tmp→rename/STDF MIR-MRR 校验）+ md5 指纹去重 + `file_registry` 迟到回刷 + MES 应测对账”如何形成不丢、不重、可回灌闭环？
- [ ] **端到端一致性权衡**：能否 1 分钟讲清 Flink 写 StarRocks/Doris 的“2PC 事务”与“至少一次 + 主键表幂等”的本质差异，并准确说出 2PC 在可见延迟、tablet 版本数（Compaction 压力）和事务超时上的真实代价？
- [ ] **迟到与乱序治理**：能否说清实时层（Event Time + Watermark + Allowed Lateness + Side Output）与离线层（T+1 分区覆盖 + 历史变更分区自动回刷）如何配合，并给出与业务方签字确认“日报截止时间 + 修订窗口”的管理口径？
- [ ] **调度选型与补数防踩踏**：能否从团队结构与运维模式出发对比 DolphinScheduler 与 Airflow，并讲清“受影响分区自动识别 + 幂等任务 + 独立任务组/低优先级队列 + 避开早高峰 + 补数审批”的完整防雪崩设计？
- [ ] **早 8 点良率日报 SLA 保障**：能否倒推给出 `8:00 日报 ← 7:30 ADS ← 6:30 DWS ← 5:00 DWD ← 4:00 ODS` 基线链路，并说明上游延迟或强规则阻断时的三级降级兜底方案（标注完整度发布 / 保持上一快照 / 可审计手工修正）？
- [ ] **半导体六维 DQC 与阻断边界**：能否准确区分必须阻断的强规则（主键唯一性、MES vs 测试 wafer 对账不平、良率越界、汇总≠明细）与仅告警的弱规则（同比环比/3σ 波动、机台量骤降），并讲清如何通过业务 Owner 机制治理告警疲劳？
- [ ] **Kafka 积压与 Flink 反压排障**：面对 FDC 高频数据积压，能否按“先看 Kafka lag 分布辨倾斜 → 再找 Flink 首个非背压上游算子定位瓶颈（计算/RocksDB 状态/Sink 攒批）→ 止血扩容限速回放 → 根治边缘降采样与二级分区键”的顺序流畅口述？

### 10.2 个人履历映射与真实素材自检（面试前必补齐）

> [!IMPORTANT]
> 以下自检项严格基于 [个人履历事实边界](../PROFILE_FACTS.md) 梳理。面试前请逐项补齐你的真实数据与细节，**未确认的数字严禁临场编造**。

- [ ] **瑞纳智能数据中台（从 0 到 1，技术栈：SpringBoot + Flink + Kafka + Spark + Doris + Paimon + DolphinScheduler）**：
  - 实时接入与一致性：当时 Flink 写 Doris/Paimon 选的是 2PC 还是“至少一次 + 主键/Unique 模型幂等”？为什么这么选？【待你填写：选型理由与踩过的版本/Compaction 坑】
  - 调度与补数治理：选择 DolphinScheduler 的核心考量（可视化、多租户、客户交付）是什么？上线后如何管理日调度任务量、任务组并发与历史补数？【待你填写：实际任务规模与补数规范】
  - 质量与对账：供暖设备上报存在丢包、乱序、断网补传时，你如何设计质量校验、异常隔离和面向业务/客户的口径说明？【待你填写：具体规则与对账方式】
- [ ] **思科合肥（视频会议室数据采集、计算、存储，技术栈：Flink + Spark + Kafka + HBase）**：
  - 高频事件与积压排障：当时消息吞吐量级和端到端延迟要求是多少？是否处理过 Kafka 分区倾斜、Flink 反压或 Checkpoint 超时？【待你填写：真实规模、定位过程与优化收益】
- [ ] **一道拿得出手的线上故障复盘（对应 Q7）**：
  - 准备好 1 个完全真实的线上数据故障（来自瑞纳或思科），按“背景 → 现象与影响 → 监控定位 → 止血动作 → 根治方案 → 机制沉淀（Runbook/DQC/SOP）”练熟 2 分钟口述版与 5 分钟追问版。【待你填写：具体故障事件与复盘沉淀】

---

## 11. 知识脉络与技术图谱关联

```mermaid
graph LR
    subgraph Pre["前置底座知识"]
        K1["Kafka 架构与事务语义"]
        F1["Flink 状态管理与 Checkpoint"]
        F2["Flink 反压与 Watermark"]
        S1["Spark Core 与 Shuffle 调优"]
    end

    subgraph Cur["本篇核心：半导体接入、管道、调度与质量"]
        C1["STDF/CSV 文件接入与幂等回灌"]
        C2["Flink/Spark 批流管道与 2PC/幂等"]
        C3["DolphinScheduler/Airflow 调度与 SLA"]
        C4["六维 DQC、对账与分级降级"]
    end

    subgraph Next["关联进阶与平台治理"]
        D1["Doris/StarRocks 实时 OLAP 存储"]
        D2["Paimon/Iceberg 流批一体湖仓"]
        P1["数据质量与血缘治理体系"]
        P2["调度编排平台工程化实践"]
        P3["平台可观测性与高可用容灾"]
    end

    K1 --> C2
    F1 --> C2
    F2 --> C2
    S1 --> C1
    S1 --> C2

    C1 --> D1
    C1 --> D2
    C2 --> D1
    C2 --> D2
    C3 --> P2
    C4 --> P1
    C3 --> P3
    C4 --> P3
```

### 仓库内关联知识文档索引

- **实时计算与流处理底座**：
  - [Flink 状态管理与 Checkpoint 容错机制](../01-bigdata/01-flink/02-flink-state-checkpoint.md)（深入理解 Barrier 对齐、RocksDB 增量快照与 2PC 一致性）
  - [Flink 反压机制与 Watermark 乱序治理](../01-bigdata/01-flink/03-flink-backpressure-watermark.md)（排查 FDC 高频流反压与空闲源 Watermark 卡死）
- **消息队列与批处理引擎**：
  - [Kafka 核心架构与高吞吐调优](../01-bigdata/02-kafka/01-kafka-architecture-throughput.md)（分区规划、消费积压与热点倾斜治理）
  - [Kafka 高可用与事务机制](../01-bigdata/02-kafka/02-kafka-ha-transactions.md)（端到端 Exactly-Once 的 Source 侧保障）
  - [Spark Core 调度与 Shuffle 优化](../01-bigdata/03-spark/01-spark-core-shuffle.md)（STDF 批量解析与离线大宽表聚合性能治理）
- **分析存储与湖仓一体**：
  - [Apache Doris 实时 OLAP 架构与实践](../01-bigdata/08-doris-lakehouse/01-doris-realtime-olap.md)（迁移类比 StarRocks 导入、Compaction 与主键表模型）
  - [Apache Paimon / Hudi 流批一体湖仓](../01-bigdata/08-doris-lakehouse/03-paimon-hudi-streaming-lakehouse.md)（结合瑞纳 Paimon 实践理解 `sequence.field` 与增量回刷）
- **数据平台治理与稳定性**：
  - [数据质量与全链路血缘治理](../02-data-platform/03-quality-lineage.md)（DQC 规则引擎、阻断策略与影响面血缘分析）
  - [任务编排与调度平台架构](../02-data-platform/04-orchestration-scheduler.md)（DolphinScheduler/Airflow 底层调度原理与多租户隔离）
  - [数据平台可观测性与高可用容灾](../02-data-platform/06-observability-ha.md)（SLA 基线监控、告警收敛与故障应急体系）

---

## 12. 权威参考与官方进阶资料

1. **StarRocks 数据导入与 Flink Connector 官方文档**：
   - [StarRocks Loading Overview](https://docs.starrocks.io/docs/loading/Loading_intro/)（Stream Load、Routine Load、Broker Load 适用场景与事务机制）
   - [Flink Connector StarRocks](https://docs.starrocks.io/docs/loading/Flink-connector-starrocks/)（Exactly-Once 2PC 与 At-Least-Once 攒批参数配置）
2. **Apache Doris 数据导入与生态官方文档（用于 Doris → StarRocks 对比迁移）**：
   - [Apache Doris Load Manual](https://doris.apache.org/docs/data-operate/import/load-manual)
   - [Flink Doris Connector](https://doris.apache.org/docs/ecosystem/flink-doris-connector)
3. **Apache Flink 官方文档（v1.19+）**：
   - [Apache Flink Official Documentation (Release 1.19)](https://nightlies.apache.org/flink/flink-docs-release-1.19/)（重点关注 Checkpointing、Unaligned Checkpoints、Event Time & Watermarks 与 Backpressure Monitoring）
4. **Apache Kafka 与 Apache Spark 官方文档**：
   - [Apache Kafka Documentation](https://kafka.apache.org/documentation/)（Producer 幂等/事务、Consumer Offset 管理与吞吐调优）
   - [Apache Spark 3.5 Documentation](https://spark.apache.org/docs/3.5.0/)（SQL 性能调优、AQE 自适应执行与 Structured Streaming）
5. **调度编排与湖仓官方文档**：
   - [Apache DolphinScheduler 3.2 文档](https://dolphinscheduler.apache.org/zh-cn/docs/3.2.0)（工作流补数、任务组、Worker 分组与 Dependent 跨流程依赖）
   - [Apache Airflow Stable Documentation](https://airflow.apache.org/docs/apache-airflow/stable/)（Backfill/Catchup、Deferrable Operators 与 Pools 资源隔离）
   - [Apache Paimon Documentation](https://paimon.apache.org/docs/master/)（Primary Key Table、Merge Engine 与流批一体读写）
6. **半导体行业标准参考**：
   - [SEMI Standards](https://www.semi.org/en/products-services/standards)（SECS/GEM 设备通信协议及半导体制造数据交换标准体系；STDF v4 规范可参阅 Teradyne 公开标准文档）
