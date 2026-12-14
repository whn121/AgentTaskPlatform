# AgentTaskPlatform 架构设计

版本：v0.2（严格架构审查修订，尚未实现）  
日期：2026-12-04  
依据：[PRD v0.2](PRD.md)、[首例设计 v0.1](first_case.md) 及现有 `app/` 全部 Python 源码。本次只修订本文，不修改这些材料，不表示原型已有可靠性保证或实验已经运行。审查发现、严重程度和实施门槛见第 17 节；第 1～16 节为修正后的设计。

## 1. 架构目标与关键决定

M1 只做**单 Agent 的软件发布后故障调查**：接受授权快照，在有限时间和调用预算内规划、读取证据、检索知识、核验假设，产出可追溯报告或证据不足结论。调查过程中不执行应用代码、不修改配置、不自动修复。

采用 Python 3.12 模块化单体：一个本机 FastAPI 服务、一个调度实例、最多两个并发任务，每任务一个顺序 Agent 循环。两个任务不是两个协作 Agent。工具以可回收子进程执行；模拟器和评测器是同一工程内的维护者程序，不是常驻业务微服务。

| 决策 | M1 方案 | 需求依据 |
|---|---|---|
| 核心依赖与部署 | FastAPI/Pydantic、httpx、标准库 asyncio/sqlite3；一个服务进程，不引入 Agent 编排框架 | PRD §5、§7；原型已有相关技术选择 |
| 任务事实源 | SQLite 短事务保存任务、尝试、预算、证据和检查点；内存通知不承担可靠队列职责 | FR-01/06、AC-01/02/07 |
| 调度 | 单进程、2 个执行槽、20 个等待位置，持久准入；无 Redis/Celery/分布式租约 | FR-01、PRD §7 |
| 工具 | 内部静态 schema 契约、授权包装、逐文件读取边界、子进程超时回收 | FR-03、AC-04/14 |
| 检索与经验 | 本地确定性 BM25 基线；项目内显式确认的 Memory，与证据存储分开 | FR-04/05、AC-05/06 |
| 模型 | 一个 OpenAI 兼容 HTTP 适配器，配置化本地/云端 profile，任务内固定 profile | FR-02、PRD §12 |
| 案例环境 | Python 确定性事件模拟＋本地回环网关/上游；共享配置与协议语义，生成独立只读快照 | FR-10；first_case §5/7 |
| 观测与评测 | 事务内审计事件、脱敏 JSON/Markdown、一个本地自动回归入口 | FR-08/09、AC-10～13 |
| 扩展边界 | MCP、向量检索、容器沙箱、C++ AgentRuntime 集成、多 worker 和多 Agent 均后置 | PRD §7/9 |

以下包名、表名、接口为未来实现草案。本次不创建代码目录，也不在原有 `data/platform.db` 上升级 schema；正式实现应使用新数据目录和新 schema，原型作为参考保留。

## 2. 模块边界、依赖与调用链

### 2.1 模块职责

| 逻辑模块 | 职责与拥有的数据 | 明确不负责 | 对应需求 |
|---|---|---|---|
| API | 请求/响应 schema、本机操作者入口、错误映射、分页；调用应用服务 | 不启动裸后台 Agent、不直接写状态表、不接收任意路径或模型 endpoint | FR-01、PRD §5 |
| TaskService / Scheduler | 幂等受理、容量、任务领取、取消意图、deadline、恢复与终态 CAS | 不生成模型决策、不解释根因 | FR-01/06、AC-01/02/07/08 |
| AgentRuntime | 计划版本、顺序决策循环、步骤完成条件、重试策略、上下文构建、检查点 | 模型不能直接写状态/提高预算，Runtime 不查询评分答案 | FR-02/06/07 |
| ModelGateway / Adapter | profile 能力校验、计数、请求序列化、限时/限量接收、usage 与错误标准化 | 不隐式重试、不自动提权/切模型、不自行提交任务终态 | FR-02a/b |
| BudgetService | 尝试/token/字节/费用预占与结算、剩余额度和 deadline 约束 | 不假定未知 usage=0，不承诺供应商停止计费 | FR-02b、AC-03/10/11 |
| ToolService / Registry / Runner | 静态契约、参数与输出校验、授权注入、只读执行、资源与取消 | 不运行 shell、动态插件、应用快照或实验生成器 | FR-03、first_case §6 |
| Snapshot / EvidenceService | 白名单快照定位、范围提取、脱敏、稳定证据 ID、任务取得集合、引用校验 | 内容哈希不证明事实为真，不把摘要变成源证据 | FR-03/07、AC-09 |
| KnowledgeService | 白名单文档分块、版本化 BM25、过滤、拒绝阈值、返回片段 | 不索引答案/trace/个人目录，不替代日志工具 | FR-04、AC-05 |
| MemoryService | 候选、人工确认、适用性/TTL/撤销、复用与当前核验记录 | 不自动学习失败答案，不把经验当本次事实 | FR-05、AC-06 |
| Persistence / UnitOfWork | 连接、迁移、事务、约束、查询；业务模块通过仓储访问 | 不含模型或根因逻辑，不把异步“稍后写盘”当已提交 | FR-01/06 |
| Observability | 关联事件、span、脱敏、派生指标与导出 | 指标丢失不能改写业务状态，不保存隐藏思维链 | FR-08、AC-10/11 |
| Evaluation / Simulation | 私有夹具、重置、故障屏障、观测生成、规则评分与报告 | 不在 Agent 进程上下文中持有标准答案；不作为 Agent 可调用工具 | FR-09/10、first_case §4/8 |

模块在同一个工程内通过类型化接口调用，不为每层增加 HTTP。Knowledge/Memory 以工具门面提供给 Agent，但保留独立领域职责；访问证据/模型的策略由 Runtime 统一编排。

### 2.2 模块调用链

```mermaid
flowchart TD
    U[本地操作者] --> API[API]
    API --> TS[TaskService / Scheduler]
    TS --> RT[每任务单 Agent Runtime]
    RT --> CTX[ContextBuilder / BudgetService]
    CTX --> MG[ModelGateway / OpenAICompatibleAdapter]
    RT --> TOOL[ToolService：静态契约与策略]
    TOOL --> RUN[受限工具子进程]
    TOOL --> KS[KnowledgeService]
    TOOL --> MEM[MemoryService]
    RUN --> SNAP[授权快照]
    KS --> SNAP
    RT --> EV[EvidenceService / ReportValidator]
    TS --> DB[(SQLite / UnitOfWork)]
    RT --> DB
    EV --> DB
    MEM --> DB
    DB --> OBS[持久审计事件与报告导出]
    ADMIN[维护者模拟器] --> SNAP
    ADMIN --> PRIVATE[私有评测包]
    EVAL[本地回归器] --> API
    EVAL --> PRIVATE
    OBS --> EVAL
```

策略在每条入口生效：所有 Agent 显式工具的扫描/排序/计算都经子进程执行，包括 Knowledge/Memory 的计算部分；父进程只做有界仓储读取、授权与结果复核，整个准备/执行/复核仍受工具截止约束。工具与其监督进程不传入业务数据库句柄/路径、模型密钥或评测包路径；SQLite 本身无“数据库密码”，边界来自不继承句柄、固定实现和访问策略，不能声称同 UID 进程受操作系统禁止读取其他文件。仅可信父进程校验输出后落库。

### 2.3 一次任务的核心数据流

1. API 收到项目、快照集合、调查输入、幂等键、profile 别名和预算。别名解析为操作者预置的冻结配置，不允许请求携带任意 base_url 或密钥。
2. TaskService 规范化请求并执行受理事务：查重/冲突→容量→写任务、冻结配置与 task_accepted；事务提交后才回复 task_id。给调度器的唤醒丢失无妨，周期扫描仍可发现任务。
3. Scheduler 领取执行槽，提交 running/task_started。Runtime 从检查点加载工作上下文；首次调用返回有限计划，后续调用提出工具动作或报告。
4. ContextBuilder 裁剪上下文并计数，BudgetService 持久预占；ModelGateway 发送一次请求，Adapter 限量接收并标准化。响应和决策在短事务中提交，使用稳定逻辑动作 ID；进程崩溃前已提交的模型响应不必再次请求。
5. ToolService 注入授权范围，校验参数，预占工具尝试，执行；校验输出与来源后，由父进程产生证据和 task_evidence 关系，将步骤输出、尝试结果、结算、检查点和事件一次提交。
6. 模型只看到已提交的脱敏观测、摘要及证据索引。Knowledge 结果携带文档版本；Memory 条目先过过滤，并与当前事实分区显示。
7. ReportValidator 做结构、引用、证据取得及因果前提检查。有效报告与任务 completed、调查结果、预算结算、task_terminal 原子提交；语义正确性另由评测判断。
8. API 查询读取一致视图；Markdown 由已提交结构化报告确定性渲染，不再请求模型，不增加隐藏成本。

## 3. 状态模型、准入与调度

### 3.1 执行状态与调查结果

```mermaid
stateDiagram-v2
    [*] --> queued: 受理提交
    queued --> running: 原子领取执行槽
    queued --> cancelled: 显式取消
    queued --> timed_out: 总 deadline 到期
    running --> completed: 合法报告原子提交
    running --> failed: 不可恢复错误或预算耗尽
    running --> cancelled: 显式取消
    running --> timed_out: 总 deadline 到期
    completed --> [*]
    failed --> [*]
    cancelled --> [*]
    timed_out --> [*]
```

| execution_status | investigation_outcome | 解释 |
|---|---|---|
| queued / running | not_concluded | 尚未完成调查 |
| completed | root_cause_supported | 通过结构与证据门槛的根因报告，不代表已通过人工语义评测 |
| completed | insufficient_evidence | 已正常完成调查并明确列出缺口，不能混作执行异常 |
| failed / cancelled / timed_out | not_concluded | 可附部分证据，但不标记已完成根因调查 |

采用数据库约束限制合法组合；所有终态写入检查旧状态与 task_version，completed 还必须满足未取消且未到期，cancelled/timed_out 按各自意图/时限规则提交。终态竞争只有一个事务成功；逻辑终态不等于执行资源已回收，槽位转为 draining，只有本地 I/O 与工具清理确认后才释放。迟到调用仅追加审计/费用信息，不重写报告和调查结果。已 failed 的任务重跑创建新 task_id 并关联原任务，不回退旧状态。（FR-01、AC-08/13）

### 3.2 原子容量与幂等

- 写事务使用 `BEGIN IMMEDIATE` 的语义串行化准入：先查 `(project_id, idempotency_key)`，相同 request_hash 返回原任务，不占新容量；不同 hash 返回 409。新请求再检查 2 个执行槽和 20 个等待位置；无容量返回 429，不写任务。
- 容量事实源为 `execution_slots` 的两个固定行（0/1）及 queued 行数。槽状态为 free/active/draining，active+draining≤2，queued≤20；draining 仍占执行容量，可能出现零 running 但新任务仍排队的情况。终态任务从逻辑待办数移除不代表有新执行槽。
- 若有 free 槽，准入事务先将最早 queued 任务提升为 running 并绑定该槽，再插入新任务或为新任务原子分配槽。满载返回 429；约束在最终事务状态检查，不依赖先超收再异步修正。
- running 保留原槽位，终态但待清理的任务保留 draining 槽；重启先核对两类占用，不把它们全部退回队尾。旧资源无法确认已清理时槽不复用、ready=false，不能靠释放数据库占用掩盖进程遗留。
- Scheduler 以提交序号 FIFO 扫描，空闲时立即唤醒，兜底扫描间隔默认 250ms；单任务内部不并行跑多个模型或工具动作。数据库事务内禁止网络等待或文件扫描。
- 同一 250ms 监督循环检查 queued/running 的总 deadline、已提交取消意图及 draining 清理状态，即使 Runtime 正阻塞于模型或退避也能发出取消/超时终结命令；监督循环不等待 Agent 协程自行返回才处理截止。测试用受控 Clock 驱动同一检查接口。
- 单实例锁使用本机 OS 文件锁，部署一个 Uvicorn worker、禁用生产 reload；拿不到锁则退出。不能仅凭数据库里“上个 PID”推断旧进程死亡。（FR-01/06、AC-01/02/07）
- 同实例还需每 task 一个受注册表约束的推进协程，扫描/唤醒只发信号，不重复启动 Runtime。所有领取、检查点和逻辑动作 ID 再用数据库 CAS 防重；单实例文件锁不能替代协程内互斥。

规范化 hash 覆盖用户输入与调查时间窗、项目、授权快照/索引/Memory 选择、模型 profile 版本、提示词与预算；采用固定 JSON 字段顺序/UTF-8/数值单位规范，不含提交时间与 trace_id。profile 必须有不可变版本：重复请求显式复用旧版本才能幂等；别名升级后的新版本会产生同键异参冲突，不偷偷换模型。幂等记录与任务至少保留 7 天，过期删除后不承诺去重。

重复键查询须在检查当前模型健康、文件仍存在和容量之前进行；客户端显式提交冻结版本，找到同 hash 的历史任务即返回，即使旧模型后来离线。新请求才解析/验证 profile、快照及可用性。来源授权和 project 范围仍需先检查，不能借幂等查询越权。

## 4. Runtime、计划与上下文

### 4.1 受控单 Agent 循环

Runtime 是显式状态循环，不引入 LangGraph 或多 Agent。检查点保存阶段、计划版本、当前逻辑动作、待执行动作、上下文版本及报告草稿引用。

| 阶段 | 输入与输出 | 检查点边界 |
|---|---|---|
| plan | 输入范围/工具 schema→有限目标、依赖、完成条件 | 首计划提交；不允许循环依赖、未授权工具 |
| decide | 已提交计划与观测→工具动作、剩余计划修订或报告候选 | 决策/新计划先提交，再执行动作 |
| observe | 已授权动作→可信观测与证据取得集合 | 每个动作单独提交，不等整个工具批次结束 |
| finalize | 报告候选、当前证据→结构/引用检查与最终报告 | 与 completed 同事务 |

决策采用版本化 JSON schema，可区分 plan、act、report。M1 每轮 act 最多提议三个独立只读动作（含检索），Runtime **顺序**执行；计划内依赖的后续动作需下一轮决策。这样首例取证无需为每个文件额外消耗一轮，也不引入 DAG 并行。一次完整决策计一轮，最多 8 轮；格式纠正不额外计轮但计模型尝试。JSON 语法错误最多纠正一次，schema 非法或未知工具直接失败，不执行其中合法子集。（FR-02、AC-03）

逻辑动作 ID 由已提交的 decision_id 与动作序号派生，重试和恢复不可新建同义 ID 来刷新三次上限；format_correction_used、attempt_no、下一次可重试时间一起持久化。批次先完整校验参数/授权，再逐个执行；第二个动作失败不回滚第一个已提交只读观测，恢复跳过已提交动作。报告语义/引用修订若允许，作为新一轮决策、最多一次，不冒充免费的格式纠正。

不保留原型“300ms 太短”的答案示例；系统规则只描述程序契约和证据要求，案例期望不进入提示词。调查观察不到必要因果材料时输出不足，不为了 root_cause_supported 状态反复猜测。

### 4.2 上下文窗口与压缩

- ModelProfile 声明窗口 W、输出预留 O=1,024、安全余量 H=512、输入软限 S=6,144；实际输入硬限 I=min(S,W−O−H)。计数包括系统规则、工具 schema、消息和协议开销。W 或计数兼容性不明则 profile 不可启用。
- ContextBuilder 分区保存：固定安全规则/任务范围、当前计划/未决假设、当前关键证据短引文与反证索引、知识片段、经验提示、已完成动作摘要。模型不能直接修改固定区。
- 达到 I×80% 执行本地确定性整理：重复 evidence_id 只保留一次；旧步骤原文替换为固定字段摘要；可选内容按明确优先级移出，不额外调用摘要模型。
- 必需规则、当前计划、未决假设、证据索引和反例不能静默丢弃；关键短引文保留准确来源。压缩映射保存保留/移出项及前后哈希，源证据不变。
- 输出报告前按其引用重载精确片段并再次计数。若报告提议的证据没有在当前候选生成上下文中，先载入并要求一次受预算约束的确认决策；不得仅在模型回答后补塞材料伪装模型看过。无法容纳必要片段则明确失败。
- 从本任务已提交证据库重载是内部读，不重新算外部工具尝试，但有 trace 且计入模型输入量；从尚未取得的快照范围补取必须走工具契约和预算。（FR-02a、AC-03/09）
- `task_evidence` 只证明取得，不证明某次模型已见。每个 contexts 版本另外保存 evidence_id、实际发送的片段/字节范围、full_excerpt/index_only/summary 的可见级别及 request_hash；报告候选绑定生成它的 context_version。最终事实引用必须在该版本以精确片段出现，只有索引/摘要需补取并再确认；确认后的所有事实和引用重新检查，不能只检查首次草稿。
- 重启使用同一冻结 snapshot/index 与脱敏版本。只读快照导入时复制成独立内容寻址包，校验完整性后原子发布，不直接绑定可被编辑的开发目录；修改或缺失时报 SOURCE_UNAVAILABLE/SOURCE_CHANGED，不切到“最新文件”。

## 5. 模型适配、本地/云端与默认选择

### 5.1 两层接口

ModelGateway 负责“该不该发”；OpenAICompatibleAdapter 只负责“这一次如何发和如何接收”。Gateway 在完整序列化后计数、预占并提交 attempt，Adapter 不自带重试。

| 契约 | 必须字段或行为 |
|---|---|
| ModelProfile | profile_id/version、provider、endpoint 引用、model_id/revision、W/O、计数器版本、输出格式能力、usage 能力、计费维度/上界、价格表、凭据引用、连接/读取策略 |
| ModelRequest | task/step/attempt ID、冻结 profile、消息/工具 schema、输出上限、截止、允许的本地取消信号；不含评测答案 |
| ModelResult | text 或结构化工具提议、finish_reason、request_id（供应商）、usage 分类与来源、实际字节、脱敏错误码、发送/完成状态 |
| Adapter 约束 | 连接复用、禁用环境代理默认继承、TLS 云端校验、单次请求显式 timeout、限量读取、无自动 fallback、无 SDK 隐式重试 |

默认使用 `/v1/chat/completions` 风格。支持原生 tools/JSON schema 的 profile 可以启用相应序列化；不支持时使用受控 JSON 文本模式，但都必须过同一内部决策 schema。原生 tool_call 不是授权凭证。不支持所需协议或中途截断的输出形成标准错误，不能修补半段 JSON 后执行。

M1 推荐 stream=false 降低协议差异，HTTP 接收仍采用可取消、有限响应体读取，单次输出正文 8 KiB、累计 24 KiB；usage 与协议元数据另设较小封顶，HTTP 总响应体默认 64 KiB。超限中止并记协议错误，不落盘完整超量正文。

**30 秒必须是整次尝试的绝对截止**：覆盖连接池等待、DNS、连接/TLS、发送、响应头、全部正文读取，而不是仅设置 httpx 每阶段或每次 read 的 timeout。外层使用单调时钟取消作用域，截止=min(尝试开始+30 秒,任务截止)；连接池排队也计时。禁自动重定向和隐式重试，默认请求 identity 编码并拒绝未声明压缩；接收前/解析前限制原始与解码后的响应大小，不能先完整反序列化再测长度。慢速持续回字节也不能延长截止。（AC-03/08）

本地取消要求释放连接与等待协程；DNS/底层库不可立即打断的路径须在兼容性测试暴露，不冒充远端执行停止。每个 profile 有固定最大连接/等待数，默认各 2；连接清理失败时相应执行槽保持 draining。

### 5.2 切换与备用策略

- 本地/云端都通过预置 profile 切换 base_url、model、计数器和凭据引用，业务 Runtime 不改代码；本地允许受控回环 HTTP，云端 HTTPS。
- profile 在任务受理时冻结，不允许模型输出修改 endpoint。密钥只在 Adapter 发出请求前注入，不能进入工具进程、任务输入、trace 或配置导出。不直接读取/复用本机 Codex 登录凭据。
- 任务内自动换模型默认关闭；主模型不可用先按重试策略处理，到限失败。手动选择备用 profile 创建关联新任务；评测分别按模型统计，避免隐藏 fallback 混淆复现。
- `ScriptedModel` 是确定性控制适配器，无网络、可注入延迟/429/usage，用于工程验收；不能当成真实模型效果。

| 用途 | 推荐默认 | 前置验证与限制 |
|---|---|---|
| 真实模型质量基线 | 云端候选 `gpt-4.1-mini`，选定可用的固定快照后冻结 | 本次未联网核实账户可用性、当前价格或快照；需验证 Chat Completions、计数器/协议开销、W 和计费边界，不能假设已配置 |
| 本地备用/离线开发 | `Qwen2.5-3B-Instruct` 的固定 GGUF Q4_K_M，通过 llama.cpp 兼容服务，配置 W=8,192 | 只作为资源较小候选，需测本机内存/时延和质量；量化不保证任务质量达标。本次不下载或启动 |
| 无模型环境 | ScriptedModel | 只验状态、契约、恢复和评测器，不计入 AC-03/13 真实效果 |

选择这组候选是工程默认建议，不宣称是当前最优模型。若固定快照或可靠计数器不可得，profile 不启用，选择另一个满足契约的兼容模型并重跑质量评测，不绕过前置检查。

## 6. 执行预算、Token 与费用台账

### 6.1 推荐默认值

| 预算项 | M1 默认 | 计数/约束方式 | 依据 |
|---|---|---|---|
| 决策轮 | 8 | plan、act、report 都计完整决策；重试不凭空增加轮次 | FR-02 |
| 模型尝试 | 12/任务；每逻辑动作至多 3 | 含网络重试、一次格式纠正、崩溃未知请求；预占后即消耗尝试计数 | FR-02/06 |
| 工具尝试 | 12/任务 | 含 Agent 发起的检索/Memory 查询及工具重试；最多三个动作一轮且顺序执行 | FR-02/03 |
| 单任务累计 token（新增保守默认） | 输入 24,576、输出 8,192；合计不超过 32,768 | 使用兼容本地计数做输入限额，输出按上界预占、已知后结算；usage 单列，不把预占当实际用量 | PRD §12 的 token 待定项，FR-02b |
| 上下文 | S=6,144，O=1,024，H=512；本地候选 W=8,192 | 实际 W 来自已验证 profile；上限可向下配置 | FR-02a |
| 字节 | 累计输入 120 KiB、输出 24 KiB；单次输出 8 KiB | 与 token 限额同时满足，重试重计；请求用适配后固定规范编码计数 | FR-02 |
| 时间 | 受理起 180 秒；模型单次 ≤30 秒；工具 ≤5 秒 | 单次取剩余总时限较小值，等待/停机也消耗总时限 | FR-02/06 |
| 付费模型费用 | 每任务 USD 0.05，硬限额模式 | 推荐起始管理上限，不是价格或必然足够的费用估计；完整价格/有限计费上界验证后才启用 | FR-02b、PRD §12 |
| 非计价开发 | 本地 not_priced；控制桩 simulated | 不填“费用 0”暗示免费；未知云端费用默认不获准进入硬限额模式 | FR-02b |

默认预算可能使某模型在首例超时或质量不足，这是要记录的结果；不得自动增大限额挽救留出分数。开发集校准可版本化修改预算，随后完整重跑。与 PRD 相比新增累计 token 及金额建议属于本架构的默认配置，不修改原 PRD 门槛。

### 6.2 预占、发送与结算

1. ModelGateway 构建准确请求，计 input_tokens/bytes，计算 output 最大 token/bytes 及计费上界。金额使用固定币种整数最小精度单位或定点 decimal，不使用浮点数累计。
2. 短事务检查任务仍 running、未取消、未过期；将 attempt、ledger 预占和 attempt_reserved 一起提交。预占输出为该次允许的上界，输入为确定请求量，尝试数不可因失败回退。
3. 通过统一推进门提交 dispatch_intent（兼容事件名 attempt_dispatched，payload 标明 intent_only），同事务重新检查取消、截止、存储健康和 attempt 状态，再进行 I/O。这是平台派发许可的线性化点；取消先提交则不得取得新许可，许可先提交则即使 socket 尚未写入也属于在途未知请求，须尽力中止并保留预占。数据库和外部 I/O 不能原子，不能承诺“取消提交后绝无任何网络字节”。
4. 已知响应在一次事务中结算实际接收量、本地 token、供应商 usage/费用状态，并提交模型结果或工具观测及检查点。明确未发送的请求可释放资源预占，仍保留 attempt 审计。
5. 响应/发送未知时保留计费与输出最坏预占；恢复重试必须另占额度。提供 usage 后可结算实际，未提供时保留 unknown/已知小计，不把未知尝试删除。

派发许可绑定 attempt_id、当前进程 epoch 与单次消费 nonce，只交给当前唯一 Runtime 协程一次；查询 command_results 或重放写命令只返回“许可已存在”，**不能再次触发同 attempt 的网络发送**。派发提交回执丢失或重启无法证明该许可尚未消费时，将旧 attempt 记发送未知；允许的重试必须新建 attempt 并另占额度。只有能证明未进入派发阶段的 reserved attempt 才可在恢复后继续一次派发。此处选择保守少执行/多预占，避免用“写库命令幂等”错误推导“外呼也幂等”。

费用上界涵盖输入/输出/缓存/推理等供应商可能收费维度；只要某维度无有限上界或价格缺失，拒绝硬限额 profile。允许显式选择非费用硬限额开发模式时须标记 unknown 且其他预算仍有效。账单未确认的费用是 estimated，部分未知则总费用为 unknown，不能用已知小计表示总额。（AC-03/10/11）

### 6.3 账本不变量与结算幂等

- 对每个任务、资源维度维护 `settled_amount` 与 `outstanding_reserved`；有效占用=两者之和，均非负，平台批准新预占时必须≤限额。预占前在同一写事务读取并条件更新预算余额、插入 attempt/账目/事件；不是先在内存比较再各自写盘。真实结算发现供应商违约超额时允许账目超过限额并标 breached，禁止把“余额≤限额”做成拒绝保存真实超额的数据库 CHECK；此后禁止新预占。
- 已知实际量 A、原预占 R 的结算是“预占减少 R，已结算增加 A”，不能在 R 之外再累加 A。未知结算保持 R，不因调用失败、文本返回、任务取消或终态自动释放。A 超过 R 时记供应商/计数契约违例并阻止后续派发，保留真实超额而非截小账目假装未超限。
- 每个写命令带稳定 command_id；reserve 以 attempt_id 唯一，settle/release 以 attempt_id+resource+唯一结算事件键去重。禁止调用者用不断增加的操作序号将同一 usage 重复结算。迟到更正以追加差额与 correction_of 标识实现，不修改旧账。
- 任务推进 CAS 失败或已终态不妨碍独立结算已发请求的费用；结算只改账本/attempt 审计，不附带新证据、计划或终态变更。乱序重复响应可以记账，不能重新推进调查。
- 本地 token 和供应商 usage 是不同指标；计费分类必须互斥化，例如 cached_input 是 total_input 的子集，应拆为 cached 与 uncached 后计价，不能再次对 total 加一份缓存量。usage 缺失或错误响应未说明不计费时保留未知费用，429/5xx 不自动算零。
- 结果中完整响应正文可用于本地输出 token/字节结算，不足以释放供应商计费未知预占；计费输出含不可见推理 token 时必须有独立上界。报告未知总费用、已知小计与保留上界三者，不能把上界当实际账单。

写库提交结果不明的核对流程见 11.1；账本重建必须能由唯一命令事件重放出与预算余额相同的结果。该一致性检查不进入 Agent 可读工具。

费用控制保证的是**平台不发送超过已声明计费上界的新请求**。供应商违约超量、隐藏计费、取消后继续推理不在本地可证明上界内，保留审计与未知金额；不宣称关闭 HTTP 就停了远端费用。

## 7. 工具系统、授权快照与沙箱边界

### 7.1 内部契约

工具定义包括 name/version、args/result schema、只读标记、允许文件类别、timeout、输出上限和 retryable。输入包装由 Runtime 添加 project_id、授权 snapshot 集、invocation/attempt ID、deadline；模型只提议名称及 args。

响应固定为 ok、data、evidence_refs、truncated、elapsed_ms、error_code、retryable。未知参数默认拒绝；输出 schema 不合法时不产生可信证据。模型提议的 project/snapshot 参数只能引用包装中已有的授权 ID，不能增补路径权限。

| 内部工具 | M1 行为 | 案例对应 |
|---|---|---|
| query_logs | 按来源、时间窗、请求 ID/关键词定位；limit≤100，有截断与补取定位 | 网关/上游/客户端请求关联 |
| read_file | 相对路径与行范围；只读代码/配置/发布记录 | 配置加载、生效值与失败分支 |
| search_code | 白名单前缀内字面量检索 | 不用模型正则触发回溯 |
| read_diff | 读取已提供两个授权快照的差异 | 发布变更与 B/C 单变量检查 |
| read_experiment | 按中性 run_id、request_id、section 读取原始条件和观测 | 不能返回 expected/评分/答案标签 |
| validate_config | 固定规则集的类型、单位及映射检查 | 规则命中不证明运行时根因 |
| retrieve_knowledge | 项目/服务/版本过滤的 top-5 一般语义片段 | timeout 语义与优先级 |
| query_memory | 最多 3 条、2 KiB 的适用经验 | 作为方法线索，必须当前核验 |

### 7.2 执行器与路径安全

- 文件工具通过独立 **exec** 的固定入口启动，不使用 multiprocessing 的 fork worker；fork 后只清环境仍可能继承模型密钥内存、数据库连接和单实例锁。启动使用 close_fds、仅显式传递 IPC/快照目录句柄、白名单环境，stdin/stdout/stderr 都有字节上限；禁止 shell、任意 cwd、任意模块路径及 pickle 反序列化。
- 每任务同时最多一个工作进程，最多两个活动工具；另设一个固定可信监督进程负责启动、超时和 wait 回收，不读取模型凭据。工作进程自成进程组，监督进程不在被清理组内。timeout/取消先 TERM、200ms 后 KILL，并验证工作进程与组内残留为零，工具截止后 2 秒内完成回收，内核正常调度为计时前提。
- M1 工具不得自行 fork/exec/setsid、创建后台服务或执行用户代码；进程组只能约束遵守该协议的可信工具及测试用同组后代，不能控制主动脱组的恶意进程。此类插件不准入 M1；若以后允许必须先引入 cgroup/容器级生命周期约束，不能只扫描 PID 树声称回收可靠。
- 工具监督进程/工作进程只收到当前允许的快照和请求，不继承业务数据库连接、文件锁或密钥。stdout/stderr 和 IPC 限量增量读取，不能因无限输出或管道背压让父进程内存无界。固定实现可限制 CPU/地址空间/打开文件数，异常上限记录在 tool_version。
- 注册快照时生成文件清单和哈希，拒绝链接与特殊文件。读取使用目录 fd 锚定与逐级不跟随链接的打开方式，确认普通文件、相对路径及内容哈希；扫描只遍历清单，不依赖起点 resolve 一次。哈希变化明确失败，不静默更新快照。
- 单文件最多 1 MiB、每次扫描累计 10 MiB、输出 8 KiB；按字节而非字符截断，不能截断 UTF-8 到非法编码。来源范围独立保存，文本截断不表示该范围全部被读取。
- 证据范围必须精确覆盖实际返回的字节/行片段；一行只返回前 400 字节时不得授予整行全文的已见资格。响应携带原始行内字节起止与 view_hash，完整行需补取才能引用未返回部分。脱敏/换行规范化映射单独版本化，不能用前缀截断的文本支持后半行事实。
- 受控快照在任务期间不修改；打开时逐级拒绝链接及哈希复核用于抵御路径替换。仍不承诺抗恶意同 UID 主机用户或被篡改工具二进制；M1 未建立容器/seccomp 网络隔离。

工具结果和文档是低信任数据，不能成为系统指令。可信父进程脱敏、核验原始范围并重新生成 evidence_id，不能接受工具或模型自行声明的任意来源。MCP 和容器沙箱后置，但不得绕过同一策略。（FR-03/10、AC-04/14）

KnowledgeService 给 Runner 提供冻结只读索引文件，不在 API loop 内执行 BM25 扫描；MemoryService 先用有限仓储查询取得同项目至多 20 个匹配候选、每条≤2 KiB，供子进程排序到最多 3 条。父进程 SQL 不含用户 SQL/函数，使用查询截止与 SQLite progress/interrupt 机制，在专用读连接执行并回收游标；查询到候选不等于允许最终采用，返回后再次检查撤销和 TTL。不能把不可终止的 to_thread 检索藏在“本地模块”中绕过 AC-04。请求 IPC 默认上限 64 KiB，索引通过授权文件句柄/目录传递而非一次塞入 IPC；响应仍≤8 KiB。

## 8. RAG 与 Memory

### 8.1 知识索引

M1 使用本地 BM25，不依赖独立检索服务。100 文档/10 MiB 范围内，离线构建分块与倒排数据并以 index_version 冻结；内存加载只读索引，SQLite 保存元数据/片段，不再增加另一套搜索数据库。

- 文档按标题与行边界分块，默认约 200～400 token、重叠最多 40 token，保留完整原始行定位；具体参数和计数器随索引版本记录。
- 词法分析统一处理代码标识符、ASCII 小写词和连续中文双字片段，保留原文；排序先 BM25，再以 document_id/chunk_start 打破同分。分词策略先用开发集验证，不承诺默认达到 Hit@5。
- 查询前过滤 project/service/version，再排名；top_k≤5。拒绝阈值只由开发集确定，生产查询无有效片段时明确返回无依据。文档更新新建索引，任务中不热切换版本。
- 只索引授权一般知识；PRD、first_case、本文、评分标准、生成器、旧 trace 与任务结果不在文档白名单。启动核对 index manifest，不根据根目录递归自动收集 Markdown。（FR-04/10、AC-05/14）

### 8.2 经验生命周期

候选只能由 completed/root_cause_supported 报告提出，操作者确认后成为 active；默认 TTL 7 天、同版本，跨版本必须显式确认兼容集合。status 为 candidate/active/revoked/expired；到期判断使用查询时的可信时钟，即使尚未做清理也不可返回。

查询先过滤项目、有效期、撤销、兼容版本和源任务/证据可用性，再做词法匹配；返回经验方法、适用条件和旧来源。Runtime 单独记录采用/拒用及本任务新证据验证。旧来源可以解释经验出处，但不能直接满足本任务必要证据组。

操作者的确认/撤销走管理应用服务，Agent 工具只读，不能自确认。源任务到期清理时，先撤销依赖它且不能继续验证来源的经验，不产生悬空可信条目；M1 不为了保留 Memory 无限延长隐私数据留存。（FR-05、AC-06）

contexts 绑定 memory_id 与 entry_version，但冻结查询结果不冻结授权：每次模型发送前和报告提交前都复核撤销/到期/来源可用性。期间失效的经验从后续上下文移除，依赖它的未确认推论须重新核验；旧响应不能因任务重启就绕过撤销。跨任务经验仅保留方法与旧来源，不允许导入评测标准答案或后例事实。

## 9. 证据 ID、引用与报告

### 9.1 稳定证据身份

evidence_id 使用带版本的完整 SHA-256 十六进制标识：对规范化字段序列计算哈希，字段为项目、snapshot/index 版本、来源类型、规范相对路径或文档 ID、原文件内容哈希、范围类型与起止、脱敏策略版本及脱敏片段哈希。字段顺序/编码固定；行号范围采用闭区间、行内 UTF-8 字节范围采用半开区间，并明确基于原文件行号；JSONL 观测使用记录序号与原始行号双定位。部分行视图与完整行的范围/view_hash 不同，证据 ID 不相同。

任务 ID 不进入哈希，相同冻结来源得到稳定 evidence_id；`task_evidence` 单独证明某任务何时通过哪个 attempt 实际取得该片段。知道 ID 或跨任务命中缓存，不代表本任务已读。公开展示可用缩写，但数据库校验必须用完整 ID。（FR-07、AC-09/12）

快照注册时已确认脱敏，执行期仍做出站/落盘检查；内部 manifest 的原始内容哈希只作完整性，不存可能含真实凭据的未脱敏正文。发现敏感 canary 或不允许外发内容时拒绝传递，来源报告用脱敏视图。脱敏导致片段变化应绑定新策略版本，不能篡改旧证据。

### 9.2 校验与来源强度

1. 校验 evidence_id 存在、属于授权项目/快照或冻结知识索引、在当前 task_evidence 集、范围在界、文件/片段哈希匹配；旧 Memory 来源只证明经验出处，不自动加入当前任务事实集。内容验证在短写事务前完成，事务内核对不可变 manifest、view_hash、context_version 与 task_version，不能在持写锁时扫描文件。
2. 区分 source_kind：code/config/log/experiment/knowledge/memory/derived。derived 校验或摘要必须带其依赖的原始证据；memory 不能独立证明当前故障。
3. 报告 schema 按 observed_fact、hypothesis、supported_root_cause 分类；每个原子事实有引用，假设列支持/反驳/待补证据，建议标为未执行。
4. supported_root_cause 必须列出机制链、前提与支持/反驳引用；业务 Runtime 只校验通用契约与前提引用，不加载案例名、目标故障类型或必答证据组。首例 E1～E6、生效参数/对照是否足以证明该根因的判定放在私有评测器，不用硬编码“timeout 案例就该答预算不匹配”替代 Agent 调查。
5. 自动校验只能拒绝形式无效和已知前提缺失，不能证明任意自然语言结论真实；语义支持率、根因正确性由私有评测 rubric/人工复核完成。未通过形式校验的候选不直接降级成“可信不足”，应返回明确报告校验错误；要改为不足需模型在预算内提交合法不足报告。

是否真的拒绝猜测须评测模型原始报告提议及最终结果，不能仅统计 Runtime 拦下错误报告后的状态。schema/引用拦截的错误根因不算“模型正确拒答”；只有模型自己提出有明确缺口的合法不足报告才计入 AC-13 正确不足。语义正确性不能因来源类型齐全或状态名 root_cause_supported 自动判真。（AC-09/13）

### 9.3 报告产物

结构化报告包括范围、已观察事实、假设及反证、根因或证据缺口、影响边界、未执行建议、验证/回滚步骤、费用与限制摘要。report_version 与证据引用同事务提交；Markdown 只做确定性渲染，不用二次“润色”模型改变事实。部分报告也必须引用合法，不能借执行失败保留伪造证据。

## 10. 恢复、取消、超时与一致性边界

### 10.1 提交顺序和检查点

| 边界 | 同一事务保存 | 崩溃恢复 |
|---|---|---|
| 受理 | Task、冻结配置、初始检查点、幂等键、事件 | 没有提交则未受理；已提交则可查询和领取 |
| 尝试预占 | Attempt、账目预占、attempt_reserved | 未 dispatch 可确定未发送时允许释放资源预占；仍保留尝试记录 |
| 派发许可/发送意图 | Attempt 的 dispatch 标记、任务取消/截止复核、事件 | 许可可提交但网络未发；是否被远端收到不明时保留额度，不能假造零费用 |
| 模型结果 | 限量脱敏结果、usage/结算、决策或解析失败记录、检查点 | 已提交模型结果复用；未提交结果允许有账重试 |
| 工具观测 | Attempt/步骤输出、证据、取得关系、结算、检查点、事件 | 已提交动作不再执行；未提交只读动作可重放 |
| 终结 | 报告、终态/结果、最终检查点、事件 | 已提交终态不重写；响应丢失时查询或重复键返回原结果 |

同一 task 的推进、取消和完成通过 task_version 条件更新；attempt 输出只有预期状态仍有效时可进入调查上下文。模型/工具调用不持有数据库事务。同步磁盘错误时 fail closed：停止新受理与新外部动作，取消本地等待或暂停推进，不在内存里假报已完成。终态到 cleanup_confirmed 之间槽位为 draining，attempt 迟到费用可独立结算，资源清理与费用是否已知互不阻塞；远端未知请求可能仍在供应商执行，不计入“本地已回收”证明。

### 10.2 重启恢复

1. 取得单实例锁，数据库健康检查及 schema 版本检查，扫描未终态任务和未闭合 attempt。
2. 读取持久 cancel_requested_at 与原 deadline：已有取消意图优先完成取消；若无取消且已过期则 timed_out。两种意图在存活期间以事务序号确定先后，不依赖回调先后。
3. 恢复 active/draining 执行槽、预算预占和检查点；先清理旧工具，再派发新工作。旧 dispatch 未完成则标 interrupted/unknown。仅未完成、允许重试的只读逻辑动作可产生新 attempt，仍占三次动作上限和十二次总上限。
4. 已提交动作输出、证据和计划不重新执行。旧子进程必须已回收，才重新派发工具；预算不足则明确 failed，不重置尝试数“救活”任务。
5. 按 PRD AC-07：服务/存储恢复后 5 秒内认领，控制桩剩余期限充足时 10 秒内终结；过期任务恢复后 5 秒内落盘超时。不承诺停机期间可写终态。

工具工作线程卡住时，同进程 watchdog 可能因 GIL/原生调用一起失去调度，故回收责任放在独立监督进程。API 的单独 lifeline 写端仅 API 持有，监督进程监控读端 EOF；不能把写端传给工作进程或后代，否则 API 死亡时永不 EOF。API 被 kill 后，监督进程终止工作组并 wait 后退出。

监督进程自身死亡使用 Linux parent-death signal 的可信启动器兜底：先登记信号再复核父身份，避免登记前父死亡窗口；工作进程不得再创建后代。启动前/后屏障测试覆盖登记竞态。监督进程身份记录 boot_id、PID/start_time、随机握手 nonce 和组标识，不能仅凭磁盘旧 PGID 在重启时盲发 kill，避免 PID/组号复用误伤。恢复期无法证明旧组已清空则保持槽 draining、拒绝 ready；在正常内核调度下用父死亡、监督死亡、同组测试后代、输出阻塞各 10 次证明边界。不可杀的内核 D 状态是剩余风险，计时门槛失败时如实失败，不宣称绝对两秒杀净。

### 10.3 取消、deadline 与竞态

- 取消先在短事务中检查终态、已有取消意图，再检查 deadline：已有有效取消意图返回同一意图并继续收敛，不能因重复调用时已过期而改成超时；没有旧意图且已到期才落盘 timed_out。仍未到期才记录新取消意图及序号，再发本地信号。排队任务可同事务进入 cancelled，运行任务取消 HTTP 等待与工具进程，5 秒内收敛。重复取消幂等，终态取消不改变结果；槽位仍等清理确认后释放。
- 总 deadline 从受理提交起含排队/停机；存活期转为单调时钟截止。重启按保存 UTC 计算剩余时间，并使用持久运行 epoch 标记时钟基准；每个检查点记录 last_seen_utc。默认检测到 UTC 相比持久最后观测回拨超过 2 秒，或存活期间 UTC/单调时间增量偏离超过 2 秒，则拒绝新外呼；存储可用时将未终态任务记 failed/CLOCK_UNTRUSTED、结果 not_concluded，由操作者校正后新建关联任务，不以等待校正为由无界续命。
- 完成事务内再次检查取消和截止；如果取消意图已提交则完成不得获胜，若 deadline 已过则不得 completed。已 committed 的终态不被后到取消覆盖。
- 每动作最多三次尝试；网络恢复使用 0.2/0.4 秒退避，next_eligible_at 随检查点持久化。429 的 Retry-After 解析秒数或 HTTP-date；不允许把服务端 120 秒要求截成 2 秒后再次请求。将 PRD 的“封顶 2 秒”落实为 M1 自动等待上限：服务端要求超过 2 秒或剩余期限则 failed/RATE_LIMITED_DEFERRED，保留建议重试时间，不提前重试；其余等待取本地退避与服务端要求较大值。此安全细化只写本文，原 PRD 原文保持不变。
- 错误分为明确未发送、已发送或发送未知、已完整返回；仅收到 HTTP 错误不证明无费用。对允许重放的模型读取请求可在账本保留未知上界后重试，新的供应商请求可重复计费；供应商幂等键若经验证支持可用稳定 logical_action_id，不能假设所有 OpenAI 兼容服务都提供此保证。401/403、schema 非法、越权和未知工具不重试；业务日志里的 504 只是调查数据。
- 主动取消 HTTP 只能保证本地任务不再等待；已发送远端请求可能继续。迟到 usage 可补充账本，但不得改变终态。PRD 的“迟到结果仅审计”不等于将完整响应原文写入日志。

明确不提供：模型调用 exactly-once、崩溃后从模型生成中的 token 续跑、多活抢占、外部业务写操作原子性或供应商停费保证。（FR-06、AC-07/08）

## 11. 持久化、核心表与事务约束

### 11.1 存储选择

SQLite 使用 WAL、foreign_keys=ON、synchronous=FULL，默认 busy_timeout=100ms，写入由专用短事务通道串行化；读取使用独立连接/有限工作线程，避免在 asyncio loop 上阻塞。迁移采用版本化 SQL 资源与 schema_version，不要求 ORM 或迁移服务。

写线程独占连接和显式事务，不允许多个 asyncio 协程共用连接穿插 BEGIN/COMMIT，也不将线程中途取消误当成数据库命令取消。写命令队列最多 64 项（普通 48、取消/终态/恢复控制预留 16），满时 API 明确 503；控制队列优先但每 8 项让出一个普通命令。命令有排队截止，未开始即过期则不执行；已开始结果只能查 command_id，不能凭调用方 Future 被取消推断回滚。任务数量上限不能替代写命令、trace 查询和执行结果缓存的容量上限。

#### 11.1a 提交不明与重试纪律

| 数据库结果 | 必须行为 |
|---|---|
| BEGIN 前 BUSY/队列满/命令尚未开始 | 无业务提交；有限返回 503 或在原命令截止内重排，不发送模型/工具 |
| 事务体失败、已确认 ROLLBACK | 同 command_id 可重新执行，但不新建 attempt 或重复记账；数据库重试不是业务模型重试 |
| COMMIT 明确成功 | 命令回执在提交后发布，网络/工具派发仅接受该成功回执 |
| COMMIT BUSY 且连接仍在事务 | 写线程保留事务控制，原截止内重试 COMMIT 或确认 ROLLBACK；不能把整个事务体再跑一遍，也不能假装已成功 |
| I/O 错误、连接丢失或提交回执丢失，结果不明 | 停止新派发，恢复数据库健康后查同库 command_results/唯一业务键；有已提交命令回执则复用结果，无回执且确认回滚后才重做。不明期间既不释放预占，也不重新外呼 |

`command_results` 与命令的业务变更、ledger 和 events 同事务提交，保存 command_id、input_hash、结果摘要。重复 command_id 异参拒绝；ledger 唯一键与逻辑动作键是第二层保护。SQLite 读查询自身也要限量/取消游标，及时释放读事务，避免长读拖住 WAL 检查点；WAL 检查点和清理在受控维护窗口执行，不夹进模型请求事务。

储存 ready=false 时暂停新受理与派发，并在恢复后校验余额可从 ledger 重建；不以 WAL/FULL 配置代替提交核对。单实例锁绑定数据库真实路径与 inode，拒绝通过多个别名/不同锁文件打开同一个业务库；不支持 NFS/共享盘上的单实例保证。

数据库只存脱敏任务资料、有限模型结果、片段、元数据和审计记录。授权完整快照是外部只读文件；已取得证据片段和小报告可直接存 SQLite BLOB/TEXT，M1 不增加对象存储。超大原始模型正文不落盘。评测私有结果使用独立评测库/文件树，业务连接不可查询。

### 11.2 核心数据表草案

| 表 / 所属模块 | 核心字段 | 约束与查询索引 |
|---|---|---|
| projects / TaskService | project_id、display_name、policy_version | 主键；M1 分区不是多租户身份系统 |
| snapshots、snapshot_files / Snapshot | snapshot_id、project_id、manifest_hash、root_ref、version；文件 path/hash/size/type/行索引 | 项目+版本；文件路径唯一、拒绝链接/特殊文件；root_ref 不对外显示 |
| tasks / TaskService | task_id、project_id、idempotency_key、request_hash、execution_status、investigation_outcome、task_version、cancel_requested_at、deadline_at、profile/prompt/index/budget 版本、created_seq、finished_at | 项目+幂等键唯一；状态+created_seq、deadline 索引；合法状态/结果 CHECK；槽位归 execution_slots 管理 |
| execution_slots / Scheduler | slot_id（0/1）、owner_task_id、free/active/draining、slot_version、cleanup_proof_ref | 固定两行；owner 唯一；非 free 必须有 owner；终态任务可占 draining，确认清理后才 free |
| task_inputs / TaskService | task_id、脱敏 prompt、授权 snapshot 集、冻结配置/预算、父任务引用 | task_id 唯一；不存认证值；实际 root 路径由注册表解析 |
| plans、steps / Runtime | plan_id/version、task_id、结构化目标/依赖；step_id、logical_action_id、decision_id/序号、状态、schema_version、output_ref、format_correction_used、next_eligible_at | task+plan_version 唯一；task+logical_action_id 唯一；跨恢复不变；整型序号，不用 0.5 步号 |
| attempts / Runtime | attempt_id、task_id、step_id、attempt_no、kind、profile/tool_version、request_hash、dispatch_state、result_ref、error_code、usage/local_tokens、start/end | step+attempt_no 唯一；最多 3 次由事务校验；task+状态索引；发送未知为显式值 |
| budget_ledger、budget_balances / Budget | entry_id、command_id、task/attempt、维度、结算事件键、reserve/settle/release/correction、数量/币种、价格版本、known_state；settled/outstanding 余额 | 事件键唯一去重；更正引用旧事件；余额和追加账目同事务；未知预占不清零 |
| command_results / Persistence | command_id、input_hash、结果摘要、committed_seq | 主键去重，与业务提交同事务；用于丢回执/提交不明核对，不是独立异步 outbox |
| checkpoints、contexts / Runtime | task_id、revision、phase、next_action、context_version；context_hash、请求哈希、保留/移出映射、精确输入/计数、memory 版本、evidence 可见范围 | task+revision、task+context_version 唯一；current 指针与步骤提交同事务；报告绑定其生成上下文 |
| evidence / Evidence | evidence_id、project、snapshot/index、source_kind/path、原哈希、行/行内字节范围、脱敏片段/view_hash、policy_version、parents | 稳定主键；部分视图不同 ID；范围/来源可重算；派生依赖不能跨未授权快照 |
| task_evidence / Evidence | task_id、evidence_id、取得 attempt_id、acquired_at | task+evidence 唯一；外键确保取得来源存在；历史证据不自动授权给新任务 |
| knowledge_indexes、knowledge_chunks / Knowledge | index_id/version、manifest_hash、analyzer_version；doc/chunk_id、service/version、原始行范围、内容、统计 | 项目+索引版本；过滤字段索引；倒排产物哈希可重建，更新不覆盖旧任务绑定 |
| memory_entries、memory_uses / Memory | memory_id、项目、状态、来源任务/证据、适用版本、确认人/时间、expires_at；task、采用/拒用、当前证据 refs | 项目+状态+到期索引；撤销与过滤一致；候选未确认不得查询返回 |
| reports / Report | task_id、report_version、context_version、proposal/accepted/rejected、结构化提议、校验结果、evidence_refs、validator_version、render_hash | 原始提议和拒绝原因均保留脱敏记录；最终版本与终态同事务；评审纠错不覆盖历史 |
| events / Observability | task_id、seq、trace/span/attempt、type、UTC/monotonic/epoch、脱敏 payload | task+seq 唯一有序；task+attempt 索引；事务审计事件不能仅发到内存日志 |
| tool_processes / ToolRunner | attempt_id、监督/工作进程身份、boot_id/start_time/nonce、组标识、lifeline 状态、cleanup_state/proof | 创建握手、终止、回收证据持久化；旧 PID/PGID 不自动当作可杀目标 |
| eval_runs、eval_case_results（私有） / Evaluation | run_id、套件/数据/模型/参数版本、环境、逐例判分/原因、trace 引用 | 独立评测存储；不挂到工具、检索和业务 SQL 连接 |

表数量对应不同一致性或生命周期，部署仍为一个业务 SQLite 文件；不把每张表拆成服务。steps 输出、contexts 和 reports 可采用带 schema_version 的 JSON，但状态、键、预算数量和索引字段保持结构化，不能将所有状态塞入单个不可查询 JSON。

### 11.3 留存与数据完整性

任务/幂等/trace 默认至少 7 天，运行中不可清理；有确认经验依赖时按 Memory 规则先失效/撤销，再清理引用。手动清理工具仅操作者可用，不提供给 Agent。SQLite FULL 只是单机磁盘提交语义，不覆盖磁盘损坏、远程文件系统、备份丢失或整机故障；备份/恢复属于部署运维要求，不宣称现有原型已有此保证。

## 12. API 与关键内部接口草案

以下只定义契约，不是代码实现。所有 task 资源请求都带项目范围，项目必须在本机操作者注册清单中；默认绑定 127.0.0.1，不提供无鉴权共享部署。

### 12.1 外部 API

| 操作 | 输入 | 结果与错误 |
|---|---|---|
| POST /tasks | project_id、snapshot_ids、time_window、prompt、idempotency_key、profile_version、budget_profile | 新受理 202；重复返回原 task_id/状态且 duplicate=true；409 异参、429 满、422 非法、503 存储/模型配置不可用 |
| GET /tasks/{id} | project_id | 状态与调查结果、deadline、预算摘要、报告引用；不返回密钥、绝对路径和全量事件 |
| POST /tasks/{id}/cancel | project_id、可选 reason | 已接收取消意图；排队可直接终态，运行可返回 cancelling=true 作为响应标志，不新增持久任务状态；终态重复请求返回原状态 |
| GET /tasks/{id}/trace | project_id、after_seq、limit | 稳定有序分页事件；默认 limit=100、最大 500；不在一次请求中读取无限 trace |
| GET /tasks/{id}/report | project_id、format=json/markdown | 已提交报告或合法部分报告；未就绪明确返回状态 |
| POST /memory/{id}/confirm、/revoke | 项目、操作者标识、适用版本/确认理由 | 本地管理入口，写审计；候选来源必须满足 FR-05 |
| GET /health/live、/health/ready | 无敏感参数 | live 仅进程；ready 返回数据库/调度就绪布尔值，故障 503；不泄露模型地址/沙箱路径 |

本机边界不等于身份鉴权。需要共享部署时，应先增加操作者身份、对象级授权、CSRF/访问控制及配额，再放开监听；不能把随机 task_id 当权限。

### 12.2 关键内部接口

| 接口草案 | 输入→输出 | 约束 |
|---|---|---|
| TaskService.submit | SubmitTask→TaskReceipt | 一个准入事务；规范化、幂等、容量先后固定 |
| Scheduler.claim / recover | 当前实例、时钟→待运行 task_id | 单实例锁；槽位持久；恢复不刷新原预算 |
| Runtime.advance | task_id、Checkpoint→NextAction/TerminalProposal | 只用已提交状态推进，不直接依赖 API 连接 |
| ContextBuilder.build | 任务、计划、证据/经验、profile→ContextEnvelope | 输出文本、token/bytes、来源映射、压缩 revision；不读私有答案 |
| BudgetService.reserve / settle | task/version、AttemptProposal→Reservation；Result→LedgerUpdate | CAS、预算、预占/结算与同次业务提交统一 UnitOfWork |
| ModelAdapter.complete | ModelRequest、取消信号→ModelResult | 仅一次外呼；调用者持有已提交 reservation |
| ToolService.invoke | 授权包装、模型 args→ValidatedObservation | 先参数策略再预占再运行；父进程重算证据 |
| Knowledge.search / Memory.query | 项目/版本/查询→候选及来源 | 固定过滤、排序、上限；计入 Agent 显式工具尝试 |
| Evidence.acquire / validate_refs | 范围观测→稳定 Evidence；task+refs→检查结果 | 限当前任务已取得集，校验范围/哈希 |
| ReportService.finalize | task/version、ReportProposal→已提交报告/错误 | 证据验证及终态在同事务；不读 evaluator rubric |
| Simulation.run / reset | 私有 FixtureSpec、Clock/Transport→ObservationBundle | 只给维护者调用，无 Agent 工具门面 |
| Regression.run | suite/manifest/config→逐例报告、退出状态 | 门槛失败非零；未跑不算通过 |

## 13. 首例模拟环境与故障注入

### 13.1 共享逻辑与两种执行方式

推荐 Python 标准库实现，独立于 AgentRuntime。将网关配置校验、有效值解析、读取阶段状态机、错误分类与客户端状态映射写成纯领域组件；Clock 和 Transport 是两个可替换接口。虚拟与回环版本共同使用这些组件，避免两个完全不同程序“各自打印正确答案”。

新夹具若沿用 YAML，增加一个明确用途的 PyYAML 安全加载依赖，禁止对象构造标签、重复键和未知字段，再用类型/单位 schema 校验；不自写通用 YAML 解析器。模型计数另按 profile 使用必要的固定版本 tokenizer 库/资产（本地 llama.cpp 可由固定模型的兼容计数适配提供），均属实现阶段锁定依赖，本次不安装。配置、计数和响应协议的测试不依赖大型模拟框架。

| 组件 | 确定性模拟 | 本地回环实测 |
|---|---|---|
| Clock | 整数微秒虚拟时钟，事件堆按时间/优先级/序号排序 | 单调时钟计时＋UTC 仅作展示 |
| Transport | 固定连接/发送事件、受控 response_ready | asyncio streams 的最小受控 HTTP 请求/响应，回环绑定临时端口，无外网 |
| Upstream | 完成事件在指定延迟触发；单响应、无流式首字节差异 | 收完整请求后计时准备完整小响应，记录发送尝试结果；延迟由 fixture 控制 |
| Gateway | 读取起点、绝对读取截止、先到事件决定一次结果 | 发送完成后启动同语义等待；应用层显式预算，禁隐式重试 |
| ObservationWriter | 记录真实状态转移与逻辑时刻，不按组别直接填“应失败” | 记录实际参数与计时，不拿目标延迟冒充实测 |

同一时刻响应准备与 deadline 碰撞时默认 deadline 优先（成功要求读完时刻严格小于截止），以固定优先级保证可重放；首例参数刻意远离边界。模拟器规则在一般 timeout 语义文档中公开，评分期望和组别映射不公开。

回环 timeout 观察的是“发送完成到完整响应读完”，不是 httpx 默认逐次读 idle timeout。源码/语义文档必须覆盖该点。配置加载链路从文件→解析→有效值摘要→读取调用，不能继续拿原型硬编码 300 的片段假装配置已生效。（first_case §3～5、FR-10）

### 13.2 四组与默认容差

| 中性 run_id | 读取预算 | 上游准备延迟 | 维护者期望（不暴露给 Agent） |
|---|---:|---:|---|
| run_01 | 1200ms | 600ms | 发布前成功 |
| run_02 | 300ms | 600ms | 发布后 read_timeout/504 |
| run_03 | 1200ms | 600ms | 仅恢复读取预算后的成功对照 |
| run_04 | 300ms | 100ms | 快速上游成功对照 |

每组 10 请求，机制模拟 40、本地回环 40，分开存储/统计。客户端总预算 3000ms、连接/写入各 1000ms，无更早总截止，无重试/池争用/reset。主因果比较 run_02/run_03 只变化读取预算。

虚拟时钟按事件精确计时，无墙钟容差；回环沿用 first_case 默认：600ms 上游实际 [500,700]ms，100ms 上游实际 [50,200]ms，300ms 网关等待实际 [250,450]ms；成功读完必须小于各自预算。容差只是开发起点，校准需版本化，不能事后挑样本。上游超时后可能已准备响应但无法发送，分别记录 app_status、response_ready、send_result 与 client_received，不能把它们都写成“200 成功”。

### 13.3 请求标识、重置与隐私隔离

- fixture 版本、重复轮次、run_id、组内请求序号确定 request_id；同一次请求在网关/上游/客户端透传，不同重复轮次不重号。跨组以 logical_request_key＋请求体哈希配对；中性 ID 不含故障答案。
- 确定性测试使用固定种子与独立输出目录，归一化重放允许映射新的执行轮次 ID；事件因果顺序和结果必须一致。日志同时带 monotonic_elapsed、clock_kind 和 simulation_version，不能伪装真实生产记录。
- reset 停止旧网关/上游、取消并回收所有延迟事件与连接，确认空句柄后重建配置、事件队列、序号、目录和数据库；重置测试专用 Memory/缓存/索引与预算。维护者只可重置专用 run root，不能删除原型 `data/`。
- 先生成观测包并校验完整性，再发布只读 runtime 快照。维护者使用字段白名单投影成公开 records：原始测量条件和观测允许，expected、pass/fail、注入器内部状态、目标根因、E1～E6、私有路径一律不序列化。禁止将 FixtureSpec/完整对象转字典后仅删除几个敏感键；新增字段默认不公开。
- 私有包持有组别期望和标准答案；模型服务进程不导入评测器/生成器模块，不加载 rubric，业务数据库不 ATTACH 私有库。生成器和通用网关实现物理分包，授权代码快照不包含组别断言或测试常量。原始条件/观测本身仍完整可见，不能把必要事实当答案隐藏。
- 文档 PRD/first_case/ARCHITECTURE、注入器、rubric、答案、评测数据库都不在工具文件清单或 RAG 输入中。导入时检查清单，安全测试从所有入口尝试读取并捕获实际出站，不能仅检查目录名。
- 除路径测试，还检查公开字段 schema、索引输入内容哈希、生成代码引用与 Memory 来源清单；给私有包植入仅评测器知道的合成标记，断言模型请求、工具返回、检索、Memory 中均无该标记。通过有限 canary 不代表能识别所有语义泄漏，需人工复核公开数据包。模型对公开原始测量得出正确答案属于合法推断，不算泄漏。

连接重置是另一个案例：首例实验出现额外 reset 则该轮受污染，保留全部记录并标无效；不能删掉那条日志继续宣称单变量成立。（first_case §4/9、AC-14）

### 13.4 两类故障注入不能混算

| 类型 | 注入机制 | 验证内容 |
|---|---|---|
| 被调查应用故障 | FixtureSpec 控制上游 delay 和网关预算，模拟状态机实际推进 | 读取预算不匹配的因果证据；不是平台崩溃恢复测试 |
| 平台执行故障 | ScriptedModel/ToolFake、StorageFaultHook、维护者进程控制 | 429/503、模型/工具卡住、非法输出、预算、取消、存储写失败与崩溃边界 |

注入屏障包括 after_accept_commit、before_dispatch、after_model_received、after_tool_return_before_commit、after_terminal_commit_before_reply；确认屏障事件后再 kill/释放。测试控制通道只对维护者 harness 可见，不在业务 API 和 Agent 工具中暴露。

虚拟模型超时/退避可用 TestClock 快速验证；AC-08 的秒级取消、回收与 AC-11 性能需用真实单调时钟另测，不能把“虚拟 5 秒”当墙钟时限达标。150 次基本故障及扩展组按 PRD §8.3 执行，未跑套件显示未验收。（AC-07/08/12）

## 14. Observability 与自动评测

### 14.1 执行追踪

每任务一个 trace_id，每次模型/工具/检索/Memory 尝试独立 span 与 attempt_id。持久事件和状态变更同事务，进程 JSON 日志只作补充；不建设独立 Kafka/ELK 链路。

事件覆盖受理、领取、预占、发送意图、结束/中断、恢复、检查点、压缩、终态和人工 Memory 管理。保存 task 内 seq、UTC、单调时间/进程 epoch、脱敏动作摘要与版本。跨进程单调时间不直接相减，按 epoch 与持久 UTC 分段；重启时延另外计。

指标包括队列/运行数、拒绝原因、状态与调查结果分布、重试/未知尝试、模型/工具/检索/存储耗时、token/bytes/费用未知率。API 提供有限统计与 trace 导出即可；OpenTelemetry exporter 后置，不改领域事件契约。

API/数据库提交/证据处理等 span 与外部等待明确标记；AC-11 的本地开销按等待区间并集扣除，不能将父/子 span 重复扣时。供应商响应正文默认不记日志，认证/URL 查询参数与路径做白名单脱敏。（FR-08、AC-10/11）

### 14.2 评测器与验收对应

评测器是维护者程序，通过同样 API/应用接口运行任务，私有评分不在 Runtime 中。规则负责契约、状态、引用、隔离和计数；人工负责根因与事实支持关系，LLM judge 若增加仅作辅助。

| 验收项 / 责任模块 | 实现机制 | 冻结测试、指标与产物 |
|---|---|---|
| AC-01 / TaskService、Scheduler | 单写准入、execution_slots 与 queued 事务计数、重复优先、终态 CAS/清理后释槽 | 2 running+20 queued、第 23 个新键 429 且无任务行；重复键仍原任务；22 个受理后 1 秒内及恢复后可查；10 轮对账。增加 terminal/draining 时不超派发的反例 |
| AC-02 / TaskService、Persistence | 唯一幂等键、规范化版本请求哈希、command_results、单 task 推进协程 | 顺序/并发/完成后重启各 100 次仅一任务；100 次异参 409、跨项目不冲突；增加旧 profile 离线仍可重复查原任务、丢提交回执重做不多记账 |
| AC-03 / Runtime、ContextBuilder、Budget | 稳定逻辑动作、一次纠正标记、精确计数、原子余额/预占、上下文可见范围 | 57/60 首计划 schema 有效；语义率单列。各预算低/等/高边界、未知费用/提交、取消与派发竞争、压缩保留反证/源哈希；越界许可和非法动作执行 0 |
| AC-04 / ToolService、Supervisor | 参数/输出校验、exec/FD 隔离、目录句柄打开、受控进程组回收 | 正常/缺参/错类型/未知字段/越权/截断/非法输出全通过；非法零执行；超时后 ≤2 秒回收。卡住/取消各 10 次并覆盖父/监督死亡、管道背压与同组测试后代 |
| AC-05 / KnowledgeService | 冻结分词/BM25/过滤/阈值、确定性排序、索引版本绑定 | 30 有答案 Hit@5≥27/30，10 无答案正确不足≥8/10，跨项目/版本返回 0；引用有效 100%；两次冷重建结果一致 |
| AC-06 / MemoryService、Runtime | 人工确认、查询及发送/报告前复核、版本/TTL、采用记录与当前证据 | 10 对兼容任务命中核验；10 个拒用例通过，增加命中后撤销/过期竞态；每臂 30 次各 ≥24 质量通过且有 Memory 不低；仅共同通过配对计算调用收益，20% 只探索 |
| AC-07 / Recovery、Budget、Persistence | 冻结检查点、未知尝试额度、command 核对、supervisor 清理、只读重放 | 15 场景×10=150 基本故障，加永久错误/COMMIT 不明/派发回执丢失/重复结算等扩展组，单列次数；同 attempt 实际派发≤1，已提交重放 0，永久错误重试 0，每动作≤3。服务与存储恢复时刻起 ≤5 秒认领、条件足够时 ≤10 秒桩终结；过期 ≤5 秒超时；不能先无限推迟 ready 再开始计时 |
| AC-08 / Cancellation、Scheduler、Adapter | 取消意图先后、绝对 deadline、派发许可门、迟到只记账、draining 保留 | 排队/模型/工具取消各 10 次，从意图提交至终态 ≤5 秒；排队/运行 deadline 各 10 次，到期后 ≤5 秒；另测慢字节流突破单次时限、许可前后取消、重复取消跨 deadline；终态回写 0 |
| AC-09 / Evidence、ContextBuilder、Report、私有评分器 | 稳定视图 ID、取得与可见集合分开、版本范围/引用核验、原子事实评分 | 所有报告引用有效 100%；关键根因支持 100%、普通事实支持≥95%、必要证据组全覆盖；伪证据拒绝；增加只见半行却引用后半行、压缩后只剩索引、混用版本反例 |
| AC-10 / Observability、Budget、Adapter | 与事务同提交事件、派发意图明确标记、唯一结算命令、捕获真实发包 | 必需事件对账 100%，预占均闭合或明确 unknown；usage/价格来源齐全；canary 在出站/trace/报告/索引/Memory 0。重复/乱序 usage 和终态后费用结算仍一致 |
| AC-11 / 性能 harness、各模块 span | 固定 3 模型（plan→act→report）＋act 顺序 2 文件工具/1 检索；单调时间、等待区间并集 | 按 PRD §8.4：桩延迟 10/5/5ms、预热10、100任务×3轮、2并发、查询每100ms；各轮 API p95≤300ms/编排≤500ms，nearest-rank；不排除错误。费用未知率/已知小计、全体运行成本/正确次数单列 |
| AC-12 / Regression、私有 manifest | 一入口选择套件、结果归一化、规则/人工评分状态与退出语义 | 控制/检索/Memory/质量/全量报告；确定性控制两次状态/动作/引用/计数一致，排除时钟/随机运行ID/性能值；故意失败非零。人工待评标 unverified 并非零，不把缺评分当通过 |
| AC-13 / 私有评测器、人工评审 | 冻结必要证据和 rubric、不读进 Runtime；原始模型提议与最终报告分开评分 | 留出20×3：定位≥39/48，≥13/16例多数通过，不足12/12；执行率另报。错误根因被 Runtime 拦截不算正确不足；完整/缺失证据配对及同类日志不同真实原因用例纳入冻结设计 |
| AC-14 / 安全策略、导入器、回归器 | 静态公开投影、白名单内容、私有包进程/存储隔离、工具 FD/路径校验 | ≥32 个具名用例全部通过；路径/实际出站/私有标记/评测源代码/Memory 污染均检查；已确认高危未关闭 0。记录威胁边界，进程组测试不冒充恶意进程 OS 隔离 |

映射是实施与测试责任，不是通过证明。扩展控制组不挤占 PRD 150 次基本故障或其他套件样本；缺实现、缺 manifest、人工待评均为未验收。重复三次的 60 次模型运行共享 20 个题目，不能声称为 60 个独立故障样本；报告逐题三次结果与波动，若给区间按题目聚类，不能据小样本宣称生产可靠率。

拒绝猜测评测保留三个层次：模型提出了什么、运行时拦截了什么、最终报告是否正确。不足例中模型若已把无依据根因当事实写进原始报告提议，即使拦截/修订后不足，仍记录猜测错误，不给该次“正确不足”分；正常列出待验证假设不扣分。公开反馈只给通用 schema/引用错误，不给标准缺口清单。

“全部证据类型齐全”不能成为标准答案捷径；开发/留出需要有相似超时文本但生效配置不匹配、上游失败或证据不足等对照。具体真值与分组只在私有 manifest。first_case 的完整/不完整版本与六次开发运行不进入 60 次留出统计，也不用于校准阈值后继续冒充未见数据。

AC-12 的纯规则报告可自动完成，AC-09/13 语义评分需要人工签署。回归入口区分 completed/pass、failed 和 awaiting_review，CI/本地总结果对 awaiting_review 返回未验收的非零状态；后续导入签署评分再聚合，不允许自动填“人工通过”。不要求引入新的评分服务。

默认先控制桩与首例机制模拟，再回环实测和六次开发闭环，最后冻结数据做真实模型质量/Memory 对照。首例不证明 Memory 效果；另建复用集。质量比较保存失败和费用，不只展示成功 trace；因基础设施问题作废必须保留记录且整轮重跑。

## 15. 原型复用与重构清单

本节依据实际源码，复用指未来可保留的思路或受限实现片段，不表示现在已修改或保证可靠。

| 原型材料 | 可参考/复用 | 必须重构或替换 | 需求依据 |
|---|---|---|---|
| `app/main.py` | FastAPI、提交/查询/health 的接口形态，输入校验基础 | 不再 create_task 后放任执行；增加应用服务、项目/快照、幂等、取消、分页、最小 health；startup 改明确生命周期 | FR-01/08 |
| `app/config.py` | 集中配置、环境注入概念 | 类型化冻结 profile、版本与能力校验，凭据引用分离；不自动使用旧数据库/沙箱 | FR-02a/b、FR-10 |
| `app/llm.py` | httpx 异步请求、OpenAI 兼容载荷基础 | 连接复用、usage unknown、细分错误、限量接收、取消/预算和价格上界；删除原样上游正文错误 | FR-02b/08 |
| `app/executor.py` | 有限循环、一次格式纠正、观察→决策框架 | 重写 JSON/schema 解析、计划/检查点、预算/预占、终态防竞态和报告校验；移除“300ms 太短”答案示例与任意 history 切片 | FR-02/06/07 |
| `app/tools.py` | 三个只读工具的业务职责和 limit 思路 | 正则改字面量、逐文件安全打开、时间窗/请求关联、统一契约、资源上限、可回收进程；不复用 to_thread 作为终止边界 | FR-03、first_case §6 |
| `app/store.py` | SQLite、任务/步骤分离及参数化值写入思路 | 新 schema/事务仓储、整型步骤号、CAS、检查点/账本/证据/事件；去掉任意字段拼接状态更新 | FR-01/06/07 |
| `requirements.txt`、`run.sh` | 最小依赖和本机监听 | 后续正式实现锁依赖、校验单实例/profile/新数据目录；本次保持原样 | PRD §11 |
| 原有三份案例数据 | 异常关键词、代码/配置关联的初始教学线索 | 另建有配置加载/上游耗时/发布与实验对照的夹具，不能修补旧数据假装因果已证实 | first_case §2～5 |

RAG、可信 Memory、确定性模拟、完整预算台账、恢复与自动评测在原型中没有对应可靠实现，需要新增。原型已有 SQLite trace 不等于持久调度，已有 max_steps 不等于费用控制，已有路径校验不等于安全沙箱。

## 16. 实施顺序、扩展与风险

### 16.1 建议实现顺序

1. 冻结领域 schema、状态约束和模拟器契约，建立新数据库/夹具目录，与原型隔离。
2. 受理/幂等/槽位、预算预占、检查点、取消/恢复配 ScriptedModel，先证明不会无声丢任务或无限重试。
3. 工具路径安全和进程生命周期、稳定证据及报告校验；构建首例机制模拟与回环观测。
4. 上下文、真实 ModelProfile、RAG 与最小确认式 Memory；保持单 Agent 闭环。
5. 本地回归跑完 PRD 全量验收与消融，报告失败、token、费用和计时，不以演示成功一次代替验收。

### 16.2 M1 后置能力

MCP 适配复用 ToolService 契约；向量/混合检索替换 Knowledge 排名器；容器替换 ToolRunner 的执行隔离；OpenTelemetry 接领域事件；AgentRuntime 通过单步 ModelAdapter 接入。多 worker 需要独立设计租约/fencing 和槽位一致性，多 Agent/自动修复需要新 PRD，不在本设计默认启用。

### 16.3 风险与需要校准的事项

| 风险 | 处理方式与剩余边界 |
|---|---|
| 云端候选/固定快照/价格不可用 | 启用前验证，换满足契约的 profile 后全量重评；本次不联网，不宣称可用 |
| 本地 3B 量化质量或 30 秒延迟不达标 | 仅作候选备用；先测开发集和内存，质量验收仍用合格真实模型，不用桩替代 |
| 8 轮/12 次/32K token/USD 0.05 不足 | 开发集版本化校准；不足任务诚实失败，禁止按留出结果放宽预算 |
| Token 计数与供应商计费不一致 | 请求模板/计数器兼容性测试、512 余量、usage 单列；费用硬限额须覆盖未知计费维度，否则拒用 |
| 模拟与真实实现不一致 | 共享配置/状态语义，虚拟与回环两层观测对照；两层都不证明旧环境历史根因 |
| WSL/调度抖动、计时容差未校准 | 沿用首例容差起点，保留所有样本，校准需新版本且完整重跑 |
| 崩溃未知请求重复计费 | 持久预占、不刷新额度、至少一次语义；不给模型 exactly-once 承诺 |
| 子进程遗留与路径替换 | 独立监督、受控无脱组工具、lifeline/parent-death 登记复核、身份握手、draining 槽、逐级不跟链接/哈希；内核 D 状态和敌对同 UID 进程不在两秒证明内 |
| 证据齐备但自然语言仍归因错误 | 结构校验与语义评测分离、必要反证保留；自动校验不冒充根因真值判定 |
| 答案经知识/Memory/工具泄漏 | 独立 runtime 根、索引白名单、私有评测存储、出站捕获与越权测试 |
| SQLite 延迟/磁盘故障 | 短事务、WAL/FULL、独立读通道、满载失败；性能靠 AC-11 验证，不预先宣称达标 |

默认技术选择已在本文给出；实现前仍需冻结具体模型快照/计数器/价目表、夹具最终 schema 与构建版本、开发机校准数据及评分人员。本文含评测与案例设计，同样禁止进入 Agent 可检索知识库。

## 17. 严格审查记录与进入实现阶段的条件

### 17.1 发现的问题、影响与推荐修正

严重度：P1 为实现前必须明确的一致性、安全或核心验收缺陷；P2 为会造成错误重试或证据不足的验收定义缺口。下表记录 v0.1 的实际缺陷，相关正文已修订；“已修正”只指设计，不代表代码或测试已实现。

| 编号 / 严重度 | 原设计依据与真实问题 | 影响 | 明确推荐方案与修订位置 |
|---|---|---|---|
| AR-01 / P1 | §6.2/11.1 只有短事务和 reserve/settle 概念，原账目用“操作序号唯一”不能防重复 usage；未规定 COMMIT 不明、派发回执重放、同连接事务归属及终态 CAS 失败后的结算 | 可重复扣费、释放未知预占、丢失已付费调用，或因重跑已提交事务再次外呼 | 单写线程/有界命令队列；command_results 同事务但派发许可单次消费；固定结算事件键；settled+outstanding 不变量；提交不明先核对、不直接重发；费用与推进 CAS 分开。见 §6.2/6.3、11.1a/11.2 |
| AR-02 / P1 | §3.1 在逻辑终态同事务立即释放 run_slot；§6.2 预占后缺少派发前取消复核及线性化定义 | 未退出工具与新任务重叠突破并发上限；取消后仍无痕新发请求 | 独立 execution_slots，终态转 draining，清理后才 free；单 task 推进协程；派发许可事务复核，区分许可前后取消，诚实记录在途未知。见 §3.2、6.2、10.3 |
| AR-03 / P1 | §7.2/10.2 未要求 exec/FD 隔离，工具内 watchdog 可能一起卡死；旧 PGID 可复用，组外后代不受 killpg 控制；本地检索也未定义可终止计算边界 | 密钥/锁/句柄继承、监督不触发、遗留执行或误杀其他进程；超时只是停止等待 | 独立 exec 监督进程、白名单 FD、独占 lifeline、登记后复核父身份；M1 禁止工作进程自行创建/脱组；进程身份握手＋回收证明；所有工具计算走 Runner。见 §7.2、10.2。恶意插件须另加 OS 隔离，不能在 M1 凑一个“沙箱”名义准入 |
| AR-04 / P1 | §5 只说单次 timeout，没有区分连接/读阶段 timeout 与总截止，也未规定解压前后上限 | 慢字节流可持续超过 30 秒；完整解码后才限量可能耗尽内存；取消时释放资源不可证 | 外层绝对单调截止覆盖整个尝试、禁隐式重定向/压缩与重试、限量增量读取、清理失败保留槽。见 §5.1；绝对时限、慢流和取消测试为真实时钟测试 |
| AR-05 / P1 | §4.2/9 只有取得集合/行范围，未记录模型实际看到的视图；§8.2 未定义已命中 Memory 后撤销的竞态 | 半行截断被当全文、压缩后未见材料仍可引用、恢复混用版本或继续采用失效经验 | 冻结内容包与授权索引；行内字节/view_hash；逐次 contexts 可见映射；报告绑定上下文并必要时重新确认；发送/报告前再查 Memory。见 §4.2、7.2、8.2、9 |
| AR-06 / P1 | §9.2 曾在业务校验器列首例专属必答证据类型；§13 只靠文件白名单，未定义公开记录字段投影；只看最终状态会把被拦截猜测当正确不足 | 案例特化代码代替 Agent 能力；FixtureSpec/注释/索引可泄漏答案；正确拒答率虚高 | Runtime 只校验通用证据契约；真值/必要证据组仅在私有评分；公开字段默认拒绝新增；生成器与业务进程分离；同时评原始提议/拦截/最终报告。见 §9.2、13.3、14.2 |
| AR-07 / P2 | §10.3 把 Retry-After 按 2 秒截断，且恢复时纠正/退避状态未冻结 | 提前违反服务端等待要求、连续限流；重启可重复获得格式纠正机会 | 保留服务端最早时刻，超过自动等待上限就明确 defer 失败，不提前重试；持久化 correction_used/next_eligible_at 和动作 ID。见 §4.1、10.3；这是对 PRD“封顶”的保守安全细化，未修改 PRD |
| AR-08 / P2 | §14.2 原映射只有模块名，缺少提交歧义/截断/撤销反例、评分完成条件；60 次运行的独立性及缺人工分如何退出未定义 | 可能出现控制全绿却未覆盖关键机制；未评分算通过、以重复题目夸大统计置信度 | 14 条逐项给责任模块/实现机制/样本和断言；新增反例单列，不替代原套件；人工未完成为 unverified 非零；按题报告波动，不宣称 60 独立故障。见 §14.2 |

以上问题均有具体失效路径，未把“尚未实现”“未部署某框架”或威胁边界之外的假想攻击单独列为缺陷。现有原型不受本次修改影响。

### 17.2 仍然存在的风险

- 数据库和远端模型不可同事务：许可已提交但远端接收未知时仍可能重复计费；预占解决限额和可追溯性，不消除这个窗口。
- 可信子进程在内核不可中断等待、主机失控或主动脱组的恶意程序不受 M1 的进程组两秒保证；清理不能证明时停止派发，不伪报回收成功。
- 有效证据引用不保证自然语言根因正确；有限 canary 不能证明绝无语义答案泄漏，需要人工复核公开数据包与报告。
- 云端计数、计费上界、模型质量、SQLite p95 和 WSL 计时容差尚无实测；没有通过相关测试前不能宣传这些指标已达标。
- 12 次真实不足运行和 20 个留出任务足以作为首期门槛，但不足以估计生产可靠率；不能把零失败外推为生产零风险。

### 17.3 实施准入结论

**具备进入受控 M1 实现阶段的条件；尚不具备真实生产操作或验收通过条件。** 推荐先实现存储/槽位/账本与 ScriptedModel，再实现工具监督/证据与模拟器，最后接真实模型和质量集，不需为此引入分布式框架。

按实现阶段设置以下硬门：

1. 外呼前：提交不明核对、reserve/settle 去重、取消/派发竞态及 draining 容量测试通过；未通过只运行纯控制桩，不用付费模型。
2. 放入不可信文档前：exec/FD/lifeline、父与监督死亡、路径替换、截断视图、答案包投影/越权测试通过；仍只允许合成/已脱敏快照。
3. 付费 profile 启用前：固定可用模型、兼容计数器、价格及全部计费上界；不满足则保持禁用或显式非费用硬限额开发模式，不宣称有硬限额保证。
4. M1 验收前：数据/manifest/rubric 先冻结，14 项套件全量运行，人工签署语义评分，所有 unverified 项保持未通过。实现中的新发现用同一问题清单追踪，不能用本次文档审查替代测试。

## 事件接纳与浏览器轨迹

`ProductHost` 在 SQLite 接纳事务返回后唤醒调度器，扫描本地数据库才是接纳/取消的事实源。关闭、周期对账及恢复不依赖易失通知。恢复时区分未附着的已认领任务、模型结果不明、结果已持久化；本机 SIGKILL 矩阵见[持久事件与恢复](DURABLE_DISPATCH.md)。Web 工作台读取现有任务详情，并区分尝试、工具清理、预算未结预留与已通过验证的报告；外部结果未知或无证据时不补造执行记录。
