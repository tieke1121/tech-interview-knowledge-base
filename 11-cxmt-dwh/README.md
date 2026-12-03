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

## 二、文档导航与使用顺序（85% 硬核技术 + 15% 业务速览）

> **策略调整（2026-12-03）**：没有半导体经历时，死背 DRAM 工艺流程投入产出比极低。把 **85% 的时间砸在通用硬核技术（分布式理论 CAP/PACELC/Raft/LSM + StarRocks/Doris + Flink/Spark/Kafka/Paimon/HBase + SQL 调优与建模 + 项目深挖）**，把面试战场拉回你的主场；半导体业务只需花 **15~20 分钟**扫一眼名词和异常排查思维，确保听懂面试官的提问即可。

| 顺序 | 文档 | 读完应能做到 | 优先级 |
| --- | --- | --- | --- |
| 1 | [07 · 大数据底座硬核复习与分布式理论](07-bigdata-core-and-distributed-theory.md) | 用 CAP/PACELC、Raft/Fencing、2PC/幂等、LSM-Tree 串联 Kafka/Flink/Spark/HBase/Paimon/Doris，吃透大厂高频真题 | **P0（首选）** |
| 2 | [01 · StarRocks 速成（Doris 迁移视角）](01-starrocks-for-doris-users.md) | 说清 StarRocks 与 Doris 的差异，以及主键模型、Colocate、异步物化视图、资源组和导入版本治理 | **P0** |
| 3 | [05 · SQL 调优与手写 SQL](05-sql-tuning-and-handwritten-sql.md) | 读懂执行计划和 Profile，掌握 Spark AQE/倾斜治理，手写窗口/去重/递归/拉链等高频 SQL | **P0** |
| 4 | [03 · 数仓架构与维度建模](03-fab-dwh-architecture-modeling.md) | 讲清湖仓 + StarRocks 分层、维度建模（SCD2 拉链、总线矩阵、快照事实表、宽表 vs 纵表）与口径治理 | **P0** |
| 5 | [04 · 接入、批流管道、调度与质量](04-ingestion-pipeline-scheduling-quality.md) | 讲清 CDC/Kafka/文件接入不丢不重、端到端 Exactly-Once、DolphinScheduler 补数 SOP 与数据质量兜底 | **P1** |
| 6 | [06 · 项目深挖与行为面试策略](06-project-deepdive-behavioral-strategy.md) | 讲好瑞纳和思科两个项目，答好技术选型取舍、线上故障复盘、跨团队协作与 IC 岗位动机 | **P0（考前打磨）** |
| 7 | [02 · DRAM 制造数据业务速览（选读）](02-semiconductor-fab-data-domain.md) | **只需花 15~20 分钟**：扫一眼 CP/WAT/Inline/Defect/WIP/BIN 是什么、良率怎么算、异常排查先排数据问题，不背工艺细节 | **P2（轻度了解）** |

手写 SQL 都在 SQLite 上实际执行过：`python3 scripts/verify_cxmt_sql.py`。

已有资料可以接着用：[分布式共识](../03-java-engineering/05-distributed-consensus-microservices.md)、[分布式正确性六问](../08-interview-questions/12-distributed-correctness.md)、[Doris 原理](../01-bigdata/08-doris-lakehouse/01-doris-realtime-olap.md)、[Doris 面试六问](../08-interview-questions/03-doris.md)、[Paimon/Hudi](../01-bigdata/08-doris-lakehouse/03-paimon-hudi-streaming-lakehouse.md)、[Flink Checkpoint](../01-bigdata/01-flink/02-flink-state-checkpoint.md)、[Kafka 高可用与事务](../01-bigdata/02-kafka/02-kafka-ha-transactions.md)、[Spark Shuffle](../01-bigdata/03-spark/01-spark-core-shuffle.md)、[HBase 与 LSM](../01-bigdata/06-hbase/01-hbase-architecture-lsm.md)、[调度系统](../02-data-platform/04-orchestration-scheduler.md)、[质量与血缘](../02-data-platform/03-quality-lineage.md)、[SQL 与建模题](../08-interview-questions/10-sql-modeling.md)。

---

## 三、14 天冲刺计划（技术硬核版 · 每天约 2 小时）

| 天 | 主题 | 产出（能脱稿讲出来才算完成） |
| --- | --- | --- |
| D1 | 分布式基础理论：CAP / PACELC / Raft / Fencing / 2PC | 结合 Kafka、HBase、StarRocks/Doris、ZK 讲清各自 CAP 落点与脑裂防护（07 第 1~3、9 节 Q1~Q3） |
| D2 | 存储与计算内核：LSM-Tree / 列存 / Kafka / HBase | 用 LSM 三大放大串联 Doris `-235`、HBase 热点、RocksDB、Paimon；讲清 Kafka 零拷贝与 Leader Epoch（07 Q4、Q7） |
| D3 | Flink & Spark 核心深挖 | 讲清 Flink 反压/Checkpoint 对齐与非对齐/RocksDB 调优、Spark SortShuffle/AQE/Exit 137（07 Q5~Q6 + 01-bigdata） |
| D4 | StarRocks 架构、表模型与 Doris 差异 | 画出 FE/BE/CN 架构，说清四种表模型与 Primary Key Delete+Insert（01 第 1~3 节） |
| D5 | StarRocks 分区分桶、Colocate、物化视图、资源组 | 讲清 Colocate 失效场景、异步 MV 透明改写、`too many versions` 治理与高并发保护（01 第 4~9 节） |
| D6 | SQL 调优方法论与 Profile 解读 | 读懂 StarRocks EXPLAIN/Profile 与 Spark 倾斜六法，复盘 6 个慢 SQL 改写（05 第 1~9 节） |
| D7 | 手写 SQL 集中演练 | 盲写窗口、去重、拉链、递归、帕累托、区间统计等 SQL，用 `verify_cxmt_sql.py` 核验（05 第 10 节） |
| D8 | 数仓架构、维度建模与 SCD2 拉链 | 讲清湖仓（Paimon/Hive）+ StarRocks 分工、ODS→ADS 分层、SCD2、快照表与宽/纵表取舍（03） |
| D9 | 批流管道、Exactly-Once 与调度容错 | 讲清 CDC/Kafka/文件接入不丢不重、DolphinScheduler 补数 SOP 与批流对账修正（04 + 07 Q8） |
| D10 | 数据质量治理与监控告警 SOP | 讲清六维质量规则、上线门禁、异常兜底降级与故障复盘模板（04） |
| D11 | 业务 30 分钟轻度扫盲（仅懂术语不背工艺） | 扫读 02 术语表与“先排数据问题再下钻业务”思维，能听懂 CP/WAT/Inline/Defect/WIP/BIN 即可 |
| D12 | 项目深挖：填实瑞纳 & 思科真实数字 | 打磨瑞纳 0→1（3 分钟/10 分钟版）与思科（HBase+Flink+Spark+Kafka）技术深挖（06） |
| D13 | 真实故障复盘与行为面试题 | 准备 2 个真实故障故事 + 5 道高频行为题（含负责人转 IC 动机、跨团队分歧）（06） |
| D14 | 全真模拟面试 | 自我介绍 + 项目深挖 + 分布式/StarRocks/Flink/Spark 追问 + 手写 SQL + 反问，计时 60 分钟 |

如果面试只剩 5~7 天，优先跑 **D1~D6 + D12~D13**，D11 业务扫盲压缩到考前 15 分钟。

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
