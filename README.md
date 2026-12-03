# 技术管理岗位面试知识库 (Tech Management Interview Knowledge Base)

> 面向已有约 14 年研发与技术管理经验的候选人，主攻数据平台研发负责人、大数据研发经理和高级数据架构师岗位。目标是能独立解释系统机制、用证据排障，并对方案的成本和业务结果负责。

**本轮从六个技术方向开始。** 先用 Flink 解释数据怎样流动与恢复，再用 Paimon、Doris 和数据湖解释更新如何入表、报表如何查询、历史如何回放。JVM 与 Spring 用于检验平台服务的诊断能力和事务边界。每道题先口答，再按题号核对机制与决策依据。[进入六方向面试题库](08-interview-questions/README.md)

---

## 本轮基础补强

**岗位专项：长鑫存储数据仓库工程师。** 七篇冲刺资料（85% 硬核技术与 CAP/PACELC/Raft/LSM 分布式理论 + StarRocks/Flink/Spark/Kafka/HBase/Paimon 大厂高频题 + SQL 调优与手写 SQL + 项目深挖；15% 业务术语速览），附 14 天计划。[进入长鑫专项](11-cxmt-dwh/README.md)

新增 [Linux](08-interview-questions/07-linux.md)、[网络](08-interview-questions/08-network.md)、[Docker](08-interview-questions/09-docker.md)三篇，共 18 道双角色练习，与原六方向 36 题配合复习。

另补 [SQL 与建模](08-interview-questions/10-sql-modeling.md)、[数据库](08-interview-questions/11-database.md)、[分布式正确性](08-interview-questions/12-distributed-correctness.md)三篇 18 题。分类题库合计 12 篇、72 题；SQL 六题附可运行输入和结果核验脚本。[数据库并发与故障实验](code-demos/correctness-lab/README.md)另有 13 项实测结果，包含 PostgreSQL 并发与应用进程崩溃恢复。[真实 Kafka 故障实验](code-demos/kafka-fault-lab/README.md)再补 5 项实测及六道双角色延伸题，覆盖 Broker 强杀、网络隔离和恢复对账。

## 一、项目背景与学习者画像

- **从业经验**：约 **14 年** 软件研发、大数据平台架构与技术管理经验。
- **履历沉淀**：
  - 美的集团大数据架构师，参与企业级数据平台与架构设计。思科中国（合肥）高级工程师，参与跨国分布式系统研发。
  - Zoom 高级工程师，参与大规模日志与平台研发。
  - 瑞纳智能大数据部门负责人，管理 5~10 人研发团队，从 0 到 1 主导企业级数据中台产品化研发，担任太原项目总体负责人并完成正式验收。个人经历以[已确认履历](PROFILE_FACTS.md)为准。
- **当前核心诉求**：
  - 过去重心在管理与交付，部分底层原理、源码与细节记忆模糊（如 Flink Checkpoint 内部流转、Kafka 底层 I/O、Shuffle 机制等）。
  - 需要将技术选型、架构权衡、研发效能管理与交付实战转化为结构化、高辨识度的面试表达。
  - 系统整合 AI Agent、Skills、MCP、RAG 等前沿生产力工具体系，打造差异化技术领导力。

---

## 二、目标岗位定位

```mermaid
mindmap
  root((目标岗位矩阵))
    核心主攻
      数据平台研发负责人
      大数据研发经理
      高级数据架构师
      AI 数据架构师
      技术研发负责人
    兼顾拓展
      技术总监 / VP of Engineering
      企业级软件研发负责人
      整体技术架构负责人
```

---

## 三、知识体系与目录导航

本知识库采用模块化、轻量级 Markdown 结构构建，支持 Git 版本追踪与 AI Agent 协同更新：

```text
tech-interview-knowledge-base/
├── README.md               # 项目说明、画像分析与全局导航入口
├── PLAN.md                 # 42天全周期学习冲刺计划 + AI数据架构拓展专题（每天90分钟）
├── PROGRESS.md             # 当前学习进度看板、状态机流转与掌握度清单
├── PROFILE_FACTS.md        # 个人履历真实性事实清单、能力边界与教学案例隔离规范
├── AGENTS.md               # AI Agent (Codex/Antigravity) 协同工作准则与质量红线
├── 00-foundations/         # 基础概念、学习方法论与面试表达心法
├── 01-bigdata/             # 模块01：大数据核心技术 (Flink/Kafka/Spark/Hadoop/Doris等)
├── 02-data-platform/       # 模块02：数据中台、数据治理、元数据、调度与架构设计
├── 03-java-engineering/    # 模块03：Java底层、JVM、并发编程、PostgreSQL/Redis与系统架构
├── 04-tech-management/     # 模块04：研发团队管理、团队招聘、绩效激励、效能与技术债务
├── 05-project-management/  # 模块05：项目管理与交付、需求控制、客户沟通、太原验收实战
├── 06-ai-agent/            # 模块06：LLM原理、Agent运行与线上部署架构、Skills、MCP、RAG与AI工程化
├── 07-project-review/      # 模块07：真实项目复盘 (瑞纳中台从0到1、太原交付、思科/美的/Zoom)
├── 08-interview-questions/ # 分类面试题库 (基础/原理/场景/系统设计/管理行为题)
├── 09-review/              # 错题记录、阶段复习自测与薄弱知识攻坚
├── 10-ai-data-engineering/ # 模块10：AI数据架构与非结构化数据工程 (解析/切分/索引/混合检索/RAG评估与闭环)
├── 11-cxmt-dwh/            # 模块11：长鑫存储数仓工程师专项 (StarRocks/半导体数据/建模/管道/SQL/答辩)
├── code-demos/             # 面试实战代码库 (Flink/Paimon/Spark/Kafka/Java 教学示例及集群提交脚本)
├── templates/              # 统一文档模板 (技术文档/管理文档/项目复盘模板)
└── scripts/                # 自动化检查脚本 (结构质量、引用路径与事实隔离三维质检)
```

---

## 四、文档编写标准与三层应答法则

每个技术知识点均严格按照面向技术总监与架构师的 **12 项高阶标准规范** 编写：
1. **知识概述与业务价值**（痛点、核心价值与技术边界）
2. **核心概念与关系**（术语表、概念拓扑、系统全景图）
3. **底层工作机制与设计哲学**（协议时序、状态流转、演进思想，对齐最新主流标准如 Flink 1.19+/2.0、Kafka 3.6+ 等）
4. **高频复杂业务场景实操与落地**（大促拓扑、生产参数基线、SLA黄金指标）
5. **生产异常故障深度排查与根因分析**（故障排查树、真实大促事故复盘）
6. **技术选型对比、架构演进与成本ROI**（多维矩阵、决策树、硬件与运维成本）
7. **技术经理与架构师实战管控（SOP与规范）**（多租户SLA隔离、变更红线、防雪崩降级预案）
8. **互联网大厂高频面试真题库**（精选阿里、字节、美团、快手等一线大厂 6~8 道核心真题）
9. **结构化深度参考答案（逐题三层应答）**（**所有真题逐题全解，严禁留白或只给部分示例**）
10. **知识自检与口述推演清单**（脱稿白板推演）
11. **知识脉络与技术图谱关联**（前后依赖与中台集成）
12. **权威参考与官方进阶资料**（最新官方文档与架构提案）

### 三层深度面试应答法
在面试表达中，针对第 8 板块的所有互联网大厂核心真题，在第 9 板块中**逐题提供完整解题答案**：
- **简洁回答（1分钟电梯破题）**：直奔核心，提炼本质原因与量化结论，适配电梯沟通与初步破题。
- **深入回答（机制推导与边界条件）**：深入协议交互、状态机流转与底层设计哲学，体现过硬技术深度。
- **架构师/总监视角（高维权衡与管理视野）**：从技术取舍、成本ROI、高可用防雪崩、多租户SLA与工程规范落地角度展现高管大局观。

---

## 五、42天学习法与时间管理

每日固定投入 **90分钟**，严守时间切片：
- **30分钟**：核心知识点与原理梳理
- **20分钟**：底层实现机制与源码细节探究
- **20分钟**：真实生产场景与架构取舍推演
- **15分钟**：面试题自测与口述训练（大声口述作答）
- **5分钟**：复盘总结、更新 `PROGRESS.md` 与错题入库

每 7 天安排一次阶段复盘与综合白板实战，确保知识内化。

---

## 六、质量检查与自动化辅助

本项目配套自动化质检工具，用于保障知识库规范性与严谨性：
```bash
# 运行知识库完整性与元数据校验
python3 scripts/verify_knowledge_base.py
```

---

## 七、快速开始

1. 阅读 [AGENTS.md](./AGENTS.md) 了解 AI 与学员协同规约。
2. 查阅 [PROFILE_FACTS.md](./PROFILE_FACTS.md) 确认个人真实经历基线与待核实清单。
3. 查看 [PLAN.md](./PLAN.md) 确认当日 90 分钟学习目标（必学/进阶/拓展）。
4. 打开对应知识点文档（如第一天：[01-flink-runtime-architecture.md](./01-bigdata/01-flink/01-flink-runtime-architecture.md)）进入深度学习。
5. 针对高频面试手写代码要求，可进入 [code-demos/](./code-demos/README.md) 实操编译并演练集群提交脚本（如 [flink-yarn-demo](./code-demos/flink-yarn-demo/README.md)）。
6. 学习后在 [PROGRESS.md](./PROGRESS.md) 中更新学习状态，错题写入 [wrong-questions.md](./09-review/wrong-questions.md)。

## 双角色面试练习

按“面试官提问 → 求职者初答 → 改变条件再追问 → 补充回答 → 评分”练习八轮，覆盖项目证据、正确性、SQL、排障、成本、团队、产品化和 Java 服务。[打开双角色答辩手册](07-project-review/03-interview-defense-playbook.md)
