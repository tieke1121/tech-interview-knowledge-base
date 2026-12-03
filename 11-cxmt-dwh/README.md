# 长鑫存储 · 数据仓库工程师（J21864）专项冲刺

> 这一组材料针对长鑫存储（CXMT，DRAM 制造）数据仓库工程师岗位。你熟悉 Doris、Flink、Kafka、Spark、Paimon、DolphinScheduler 和 HBase，但没有用过 StarRocks，也没有半导体经验。目标是在两周内补齐这两块，并把瑞纳、思科的真实经历讲成这个岗位需要的证据。
>
> 履历事实以 [PROFILE_FACTS.md](../PROFILE_FACTS.md) 为准。文中所有“【待你填写】”都要换成你的真实数字；数字没核实之前，面试时不要说出口。

---

## 一、JD 解读：面试官到底要什么人

| JD 条目 | 背后的考察点 | 你的现有证据 | 差距 | 补救文档 |
| --- | --- | --- | --- | --- |
| 架构与模型设计（ODS/DWD/DWS/ADS、主题域、维度建模、规范） | 能否独立设计一个制造业数仓，而不是只搬数 | 瑞纳数据中台从 0 到 1、分层与指标口径 | 半导体主题域和维度不熟 | [03 建模](03-fab-dwh-architecture-modeling.md) |
| CP/WAT/Inline/Defect/WIP/BIN 接入，Spark 离线 + Kafka/Flink 实时 | 多源异构接入、批流管道、质量与一致性 | Flink+Kafka+Spark（瑞纳、思科） | 测试文件（STDF 等）接入没做过 | [04 管道与治理](04-ingestion-pipeline-scheduling-quality.md)、[02 业务](02-semiconductor-fab-data-domain.md) |
| StarRocks 集群、SQL 优化、Colocate、物化视图、高并发稳定性 | 真会调 OLAP，不只是会写 SQL | Doris 生产经验 | **StarRocks 零经验**（最大技术缺口） | [01 StarRocks](01-starrocks-for-doris-users.md)、[05 SQL 调优](05-sql-tuning-and-handwritten-sql.md) |
| 良率、产能、缺陷指标体系与统一数据服务 | 业务敏感度，能否把指标和产线异常连起来 | 供暖设备指标口径与数据服务 | **半导体业务零经验**（最大业务缺口） | [02 业务](02-semiconductor-fab-data-domain.md)、[03 建模](03-fab-dwh-architecture-modeling.md) |
| 运维、监控告警、故障处置与复盘、规范和手册 | 稳定性思维与文档能力 | 部门负责人、项目验收 | 需要准备真实故障故事 | [04 管道与治理](04-ingestion-pipeline-scheduling-quality.md)、[06 答辩](06-project-deepdive-behavioral-strategy.md) |
| 5 年以上、至少 1 个完整数仓 0→1 | 项目真实性与个人角色 | 瑞纳 0→1（主证据） | 角色要讲清“我亲自做了什么” | [06 答辩](06-project-deepdive-behavioral-strategy.md) |
| 加分：半导体经验、大模型数据底座 | — | AI/RAG 已有资料积累 | 半导体无 | [RAG 架构](../06-ai-agent/03-rag-vector-search.md)（点到为止） |

> [!IMPORTANT]
> **定位风险**：这是资深个人岗位（IC），你最近是部门负责人。面试官会担心两件事：一是“很久没亲手写代码”，二是“资历高，待不久”。整场面试都要用细节证明你能动手：亲手写过的 SQL、调过的参数、读过的 Profile、排过的故障。管理经历只作为加分项，用来说明你能推动指标落地和跨团队协作。

---

## 二、文档导航与使用顺序

| 顺序 | 文档 | 读完应能做到 | 优先级 |
| --- | --- | --- | --- |
| 1 | [02 · DRAM 制造数据业务速成](02-semiconductor-fab-data-domain.md) | 用行话讲清 Lot/Wafer/Die、CP/WAT/Inline/Defect/WIP/BIN 及其关系；遇到良率突降，能说出数据侧的下钻路径 | P0 |
| 2 | [01 · StarRocks 速成（Doris 迁移视角）](01-starrocks-for-doris-users.md) | 说清 StarRocks 与 Doris 的差异，以及主键模型、Colocate、异步物化视图、资源组和导入版本治理 | P0 |
| 3 | [03 · 半导体数仓架构与维度建模](03-fab-dwh-architecture-modeling.md) | 在白板上画出半导体数仓的分层、主题域、总线矩阵和核心事实表 | P0 |
| 4 | [05 · SQL 调优与手写 SQL](05-sql-tuning-and-handwritten-sql.md) | 读懂执行计划和 Profile，手写良率、Cycle Time、SPC 判异、设备状态时长等 SQL | P0 |
| 5 | [04 · 接入、管道、调度与质量](04-ingestion-pipeline-scheduling-quality.md) | 设计测试文件接入链路，保证不丢不重；讲清端到端 exactly-once、补数 SOP 和质量防线 | P1 |
| 6 | [06 · 项目深挖与行为面试策略](06-project-deepdive-behavioral-strategy.md) | 讲好瑞纳和思科两个项目，答好故障复盘、跨团队协作和职业动机 | P0（最后打磨） |

手写 SQL 都在 SQLite 上实际执行过：`python3 scripts/verify_cxmt_sql.py`。

已有资料可以接着用：[Doris 原理](../01-bigdata/08-doris-lakehouse/01-doris-realtime-olap.md)、[Doris 面试六问](../08-interview-questions/03-doris.md)、[Paimon/Hudi](../01-bigdata/08-doris-lakehouse/03-paimon-hudi-streaming-lakehouse.md)、[Flink Checkpoint](../01-bigdata/01-flink/02-flink-state-checkpoint.md)、[Spark Shuffle](../01-bigdata/03-spark/01-spark-core-shuffle.md)、[调度系统](../02-data-platform/04-orchestration-scheduler.md)、[质量与血缘](../02-data-platform/03-quality-lineage.md)、[SQL 与建模题](../08-interview-questions/10-sql-modeling.md)。

---

## 三、14 天冲刺计划（每天约 2 小时）

| 天 | 主题 | 产出（能脱稿讲出来才算完成） |
| --- | --- | --- |
| D1 | 半导体流程与数据类型 | 5 分钟讲清从投片到出货的数据产生链路，背完术语表前 30 个 |
| D2 | 良率/产能/缺陷指标与异常关联 | 讲出 CP 良率突降的共性分析下钻路径，背完剩余术语 |
| D3 | StarRocks 架构与表模型 | 画出 FE/BE/CN 架构，说清四种表模型的选型 |
| D4 | StarRocks 分区分桶、Colocate、Join、物化视图 | 给 die 级测试表写出 DDL，并说明 Colocate 失效的几种情况 |
| D5 | StarRocks 导入、调优、资源组、运维坑 | 讲清版本过多、BI P99 抖动、BE OOM 三个排障故事 |
| D6 | 半导体数仓分层与主题域 | 白板画出整体架构和总线矩阵 |
| D7 | 维度/事实表设计、SCD、族谱、宽表与纵表 | 讲清 6 张核心表的粒度和存储选择 |
| D8 | 手写 SQL 第 1~6 题 | 不看答案写出来，用脚本验证 |
| D9 | 手写 SQL 第 7~11 题 + 慢 SQL 改写 | 同上，再口述 Profile 读法 |
| D10 | 接入链路、exactly-once、迟到数据 | 讲清测试文件不丢不重的方案 |
| D11 | 调度、容错、质量体系、运维手册 | 讲清 DolphinScheduler 补数 SOP 和质量防线 |
| D12 | 项目深挖：填完 15 个真实数字 | 瑞纳项目 3 分钟和 10 分钟两个版本 |
| D13 | 故障复盘与行为题 | 2 个真实故障、5 道行为题的录音复盘 |
| D14 | 全真模拟 | 自我介绍 + 项目 + 技术 + 反问，计时 60 分钟 |

如果面试只剩一周，D1、D3~D5、D6、D8、D12 优先；其余内容只读每篇第 8~9 节的题和答案。

---

## 四、答题通用技巧

1. **先给结论，再展开**：每道题先用 1 分钟讲简洁版，再问面试官“需要我展开讲机制，还是讲我们的实际做法？”，让对方决定往哪里深挖。
2. **用“证据 + 数字 + 取舍”说话**：说“我们 Doris 导入攒批从每秒一次改为 N 秒一次，版本数从 A 降到 B”，而不是说“做了优化”。没有真实数字就讲方法和观察指标，不要编。
3. **业务题要先排除数据问题**：任何“指标异常”类问题，第一步都是确认数据本身对不对（是否重测重复、口径或版本有变、有无迟到或缺失），再去下钻产线根因。这个习惯最能体现数据敏感度。
4. **没用过的技术，按三步回答**：先坦白边界（生产上没用过 StarRocks），再迁移经验（Doris 中对应的机制和我踩过的坑），最后补上差异和验证路径（StarRocks 在这点上的不同、我做过的学习或实验、上岗后怎么核实）。
5. **故障故事用固定结构**：影响面 → 发现方式 → 止血 → 根因（技术根因 + 流程根因）→ 预防 → 我的角色。止血一定要排在根因前面，体现生产意识。
6. **说清个人贡献**：项目里分开说“我做的”和“团队做的”，深挖时能讲到参数、SQL 和数据结构这一层。
7. **管理经验用在协作题上**：跨团队对齐口径、推动规范落地、和业务方分歧，这几类题正好用你做部门负责人的经历来答。

---

## 五、面试前必须向自己确认的信息

下面这些信息决定项目讲述能讲多深，请补到 [PROFILE_FACTS.md](../PROFILE_FACTS.md) 或直接告诉 Agent：

1. 瑞纳数据中台的真实规模：接入设备或测点数、日增数据量、Doris/Kafka/Flink 集群节点数、表和任务数量、核心查询 P99。
2. 瑞纳技术栈各组件的真实版本：Doris、Flink、Paimon、Spark、DolphinScheduler。
3. 你在瑞纳亲手做过哪些技术工作：建模、写 Flink 作业、Doris 调优、调度设计中，哪些是自己写的。
4. 瑞纳和思科各有 1~2 次真实线上故障：现象、影响、处理过程。
5. 思科视频会议室数据：采集的数据类型（设备状态、通话质量、使用率等）、数据量级、HBase 的 rowkey 设计、你负责的模块。
6. 面试时间、轮次安排，以及是否已有 HR 沟通信息（职级、薪资带宽）。

> [!NOTE] 案例性质说明：本模块的半导体场景、表结构与故障复盘均为教学推演，用于理解长鑫数仓业务与技术权衡，不代表长鑫内部真实系统，也不是候选人的亲身经历。
