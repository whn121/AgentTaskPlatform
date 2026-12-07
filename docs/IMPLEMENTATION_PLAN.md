# 受控 M1 第一阶段实施计划

版本：v0.1（实施规划，尚未编写实现代码）  
日期：2026-12-04  
依据：[PRD v0.2](PRD.md)、[首例 v0.1](first_case.md)、[架构 v0.2](ARCHITECTURE.md)，以及已完整阅读的 `app/` 七个 Python 文件。

本轮只新增本文；没有创建以下代码、迁移或测试文件，没有安装依赖、联网或运行应用。文中的文件名、命令、表规格及验证结果要求都是后续实现计划，不是已完成能力。

## 1. 阶段目标、范围与验收声明

第一阶段交付**可恢复的任务控制底座**：本地 API 受理任务，持久幂等与有限准入，单任务顺序状态循环，经预算预占调用确定性模型桩，记录结果、重试、取消、超时、恢复、未知费用和 trace，再通过自动控制测试证明一致性。

“第一阶段”是正式 M1 内的一个实现切片，不等于 PRD §11 的整个 P1，也不是正式 M1 验收通过。PRD P1 包含受限工具，受本轮约束，该部分保留待实现。所有 PRD 门槛不变，不以缩小测试场景声称完整通过。

| 本阶段必须实现 | 明确后续实现，不在本阶段冒充具备 |
|---|---|
| 一个 FastAPI 进程、一个调度实例、2 个执行槽和20个等待位置 | 真实模型 HTTP、本地推理服务、供应商计数器/价格接入 |
| SQLite 独占写线程、命令去重、事务回执、状态与槽位约束 | 工具执行、工具子进程监督、文件扫描、RAG、Memory |
| 任务/逻辑动作/尝试/预算账本/检查点/有界事件查询 | 正式证据采集、稳定证据库、压缩后的证据引用验证 |
| 模型桩、桩专属计数、合成计价、失败/取消/重试策略 | 首例网关/上游模拟器、回环实验及业务根因调查 |
| 提交不明核对、派发许可单次消费、预算保留与结算 | 真实模型质量、检索效果、经验收益、完整安全沙箱 |
| 可冻结/重置的控制夹具、进程崩溃测试、本地回归报告 | 云端自动 fallback、多 Agent、分布式队列/服务、自动修复 |

默认只接受 `adapter_kind=scripted` 的冻结 profile，不加载 API 密钥、不导入 `app.llm`，不构建真实模型适配器，不连接本机已有推理服务。桩不是业务工具，也不通过网络服务伪装模型。

正常演示路径为 plan→report，两次桩调用后提交 **completed/insufficient_evidence**，理由是没有执行取证、缺少授权观测；不得虚构根因或将“桩会拒答”当模型拒绝猜测能力。领域类型保留 root_cause_supported，但本阶段正常入口拒绝该结果，返回 EVIDENCE_CAPABILITY_UNAVAILABLE；类型/状态约束测试不代表该能力已交付。

## 2. 模块与文件划分

推荐后续在项目根新增独立包 `agent_task_platform/`，不覆盖、导入或启动旧 `app/`。包名与目录为规划，本文不创建代码。使用根目录 `python3 -m ...` 形式即可，不为运行本阶段强制安装包或增加打包服务。

| 模块 | 拟新增文件 | 职责与依赖 | 需求对应 |
|---|---|---|---|
| 领域契约 | `domain/types.py`、`domain/state.py`、`domain/errors.py` | ID/枚举/预算值对象、合法迁移、错误分类；无 I/O | FR-01/02/06 |
| 时间与配置 | `clock.py`、`config.py` | UTC/单调 Clock 接口与真实实现、冻结 profile、阶段能力开关；不读取凭据 | FR-02、架构 §5/10 |
| 持久化 | `persistence/database.py`、`writer.py`、`commands.py`、`repositories.py`、`migrations/001_control.sql` | 连接、独占写线程、有界队列、短事务命令、回执核对、读查询与 schema | FR-01/06，AR-01 |
| 任务管理 | `tasks/service.py`、`scheduler.py`、`recovery.py` | 查重准入、FIFO、任务协程注册、槽位、取消/截止监督、重启恢复 | AC-01/02/07/08 |
| 预算 | `budget/service.py`、`pricing.py` | 预占、结算、更正、余额重建、未知用量/费用；合成价格与计费分类 | FR-02b，AR-01/02 |
| 模型端口与桩 | `models/contracts.py`、`scripted.py`、`gateway.py` | 单次调用契约、桩事件、限时限量、派发许可；不含 HTTP 适配器 | FR-02/06/10 |
| 最小 Runtime | `runtime/engine.py`、`decisions.py`、`context.py` | plan/report schema、一次格式纠正、有限循环、稳定动作 ID、基础上下文计数 | FR-02，AR-07 |
| 报告与审计 | `observability/events.py`、`redaction.py`、`reports.py` | 事务事件、白名单脱敏、阶段不足报告与确定性 Markdown | FR-07/08 的底座切片 |
| API 与装配 | `api/schemas.py`、`routes.py`、`main.py` | 薄路由、错误映射、lifespan、服务装配与能力声明 | PRD §5，架构 §12 |
| 控制回归器 | `verification/run.py`、`manifest.py`、`report.py` | 单一本地入口、场景与版本清单、退出码、阶段/正式验收分开 | FR-09/10、AC-12 |
| 测试辅助 | `tests/control/support/clock.py`、`barriers.py`、`faults.py`、`capture.py`、`child_service.py` | 虚拟时钟、屏障、存储故障、桩接收日志、崩溃子进程；只由测试装配 | 架构 §13/17 |
| 测试与夹具 | `tests/control/test_*.py`、`fixtures/control/*.json` | unittest 测试、冻结合成脚本、预期断言；不含首例答案 | AC 底座验证 |

空的 Python 包标记可随实现添加，但不预建 tools/rag/memory 等空实现。模块通过契约调用，不为每层建接口服务器。Gateway 不拥有事务连接，Budget/Task/Runtime 的一次业务提交由同一个 UnitOfWork 命令完成，禁止嵌套各自提交。

阶段数据默认放在新建专用 `var/controlled_m1/`，显式拒绝使用原型 `data/platform.db` 及其硬链接/解析后同一文件。测试使用临时 run root、独立数据库，结束是否保留由测试 harness 决定；不清理原型数据。源码、私有夹具与运行输出物理分开，不让 API 接收任意脚本文件路径。

### 2.1 最小依赖与入口

- 运行：Python 3.12 标准库，以及已有技术选择 FastAPI/Pydantic/Uvicorn；先在后续实现时确认本地环境可导入，缺依赖明确报告，不在本轮安装。不引入 ORM、迁移框架、队列服务、Agent 框架或新测试服务。
- 测试：优先标准库 unittest、IsolatedAsyncioTestCase、subprocess、tempfile。API 契约可用现有 httpx 的 ASGITransport 做进程内调用，无需启动监听端口；lifespan 由测试显式管理，不假设 ASGITransport 自动启动服务。
- 后续阶段入口草案：`python3 -m agent_task_platform.verification.run --suite stage1`。这是待实现接口，本轮不执行；控制脚本只能通过受信 manifest ID 选择，不能从 prompt 注入。
- 完整 M1 测试入口保留 `--suite full-m1`，本阶段执行它必须产生未验收清单并返回非零，不能把未实现套件自动跳过后返回成功。

## 3. SQLite 表结构计划

字段类型统一：ID/hash/枚举为 TEXT，序号/UTC 微秒/字节/token/定点金额为 INTEGER；单调时间只与同进程 epoch 比较。可空计量为 NULL 并有 known_state，零是已知零。金额默认使用 USD 的整数纳美元，合成价格表按该单位表达，乘除按向上取整计算预占，不用 float。

这是逻辑表规格，后续迁移文件才写 DDL。结构化约束列不能只存在 JSON。JSON 仅装有限计划、冻结配置、脱敏响应和报告，均有 schema_version 与大小限制。

| 表 | 核心字段 | 主键、外键、约束与索引 |
|---|---|---|
| `schema_version` | version、migration_hash、applied_at | version PK；未知/更高版本启动拒绝，迁移先取得单实例锁 |
| `projects` | project_id、policy_version、enabled | project_id PK；本地受信清单，不是多租户鉴权 |
| `tasks` | task_id、project_id、idempotency_key、request_hash、execution_status、investigation_outcome、task_version、created_seq、accepted_at、deadline_at、cancel_requested_at/seq、finished_at、error/outcome_reason、parent_task_id、last_seen_utc | PK task_id；UNIQUE(project_id,idempotency_key)，两字段 NOT NULL；created_seq 唯一；项目/父任务 FK；状态与结果合法组合 CHECK；索引(status,created_seq)、deadline、project |
| `task_inputs` | task_id、脱敏 prompt、time_window、授权 snapshot/index/Memory 引用、profile_version、budget_json、input_hash、schema_version | task_id PK/FK；冻结版本与输入不可原地变更；阶段 snapshot_refs=[]、knowledge/memory 明确 disabled，不能假装验证过旧文件 |
| `execution_slots` | slot_id、owner_task_id、state、slot_version、cleanup_proof_json | slot_id PK CHECK IN(0,1)，迁移插入固定两行；owner 唯一/FK；free⇔owner为空，active/draining⇔owner非空 |
| `plans` | task_id、plan_version、decision_id、body_json、schema_version | PK(task_id,plan_version)，task FK；计划目标/依赖通过 schema 与有限无环检查 |
| `steps` | step_id、task_id、logical_action_id、phase、decision_seq、status、format_correction_used、next_eligible_at、output_ref | step_id PK；UNIQUE(task_id,logical_action_id)，task FK；不可靠新 step 刷新重试上限 |
| `attempts` | attempt_id、task_id、step_id、attempt_no、kind、profile_version、request_hash、context_version、dispatch_state、dispatch_epoch/nonce、completion_state、error_code、local/provider_usage_json、result_json、start/end | attempt_id PK；UNIQUE(step_id,attempt_no)，attempt_no∈1..3；task/step/上下文 FK；任务+状态索引；本阶段 kind=model |
| `budget_balances` | task_id、resource、currency、limit_amount、settled_amount、outstanding_reserved、breached、balance_version | PK(task_id,resource,currency)，task FK；各数量非负；currency 无金额维度用固定 N/A；不建 amount≤limit 的 CHECK 阻止保存真实超额 |
| `budget_ledger` | entry_id、command_id、task_id、attempt_id、resource、settlement_key、op、reserve_delta、settled_delta、known_state、price_version、correction_of、timestamp | PK entry_id；UNIQUE(attempt_id,resource,settlement_key)；关联 task/attempt/command；允许有依据的负向差额，汇总后余额不得负；账目不可覆盖 |
| `command_results` | command_id、input_hash、command_type、result_json、committed_seq、committed_at | command_id PK；同 ID 异参拒绝；结果与业务变更同事务；input_hash 不含 nonce 等每次重生成参数 |
| `contexts` | task_id、context_version、request_hash、context_hash、计数器/模板版本、输入内容或可重建引用、token/bytes、compaction_json、evidence_visibility_json | PK(task_id,context_version)，task FK；本阶段无真实 evidence，visibility=[]；不能把桩摘要测成证据压缩已通过 |
| `checkpoints` | task_id、revision、phase、plan_version、next_logical_action、rounds_used、active_attempt_id、context_version、payload_json | PK(task_id,revision)，task FK；当前 revision 存 tasks；涉及输出与当前指针同事务提交 |
| `reports` | task_id、report_version、context_version、proposal/accepted/rejected、outcome、body_json、validation_json、render_hash | PK(task_id,report_version)，task/context FK；阶段仅接受无事实性根因、明确能力缺口的不足报告；旧提议不覆盖 |
| `events` | task_id、seq、trace/span/attempt_id、event_type、UTC/monotonic/epoch、脱敏 payload | PK(task_id,seq)，task FK；attempt 可空；与事实变更同事务分配 seq，禁止 MAX(seq)+1 在事务外计算 |

`task_version`、当前 checkpoint_revision、event_seq 在同一个任务更新命令中递增，零行 CAS 是竞争/过期，不是成功。steps/attempts 持久状态与逻辑终态分开；已终态 task 的 attempt 仍可费用结算。跨表 running/槽位等条件由唯一写命令维护，并提供全库不变量扫描验证，不依赖 SQLite 不支持的跨表 CHECK。

插入同事务内有相互外键的command/attempt/context时，先创建其父记录再写子记录，必要循环引用用DEFERRABLE外键在COMMIT检查，不能关闭foreign_keys。created_seq在唯一写事务内分配并持久化；同事务回滚不对外产生顺序保证，不使用跨线程wall-clock排序。task事件seq由任务计数器原子递增，避免查询MAX后在另一事务插入。

本阶段不创建 snapshots/files、evidence/task_evidence、knowledge、Memory、tool_processes 等业务表，也不读取旧数据库补数据。授权快照引用只能为空的受控 profile；后续扩展需新迁移与真实授权验证。回归结果保存在测试私有 run root 的 JSON/Markdown，不为它再建服务或让业务库 ATTACH 评测私有库。

### 3.1 存储并发配置

- sqlite3，WAL、synchronous=FULL、foreign_keys=ON（每连接开启），busy_timeout=100ms，单个专用写线程独占连接；读连接在有限线程内使用并设置查询截止、有限分页/游标回收。
- 写命令队列普通最多48、控制预留16；取消/终态/恢复优先，每处理8项控制命令让出1项普通命令。有界命令响应和请求体（建议上限64 KiB），没有用任务上限替代命令背压。
- 写线程同步执行显式 BEGIN IMMEDIATE/COMMIT/ROLLBACK；事务体不 await、不访问模型、不等待屏障、不扫描外部文件。测试屏障放在提交前后，不持写锁等待 harness。
- 命令队列满返回503；任务容量满返回429，两者不混淆。命令尚未执行且过截止可拒绝；已执行线程不随调用方 Future 取消而假装回滚。
- 单实例 OS 锁绑定规范数据库身份；单 Uvicorn worker，拒绝旧数据库与共享/NFS模式。启动取得锁后迁移，防并发进程各自初始化槽位。

## 4. 事务边界与关键不变量

### 4.1 写命令事务清单

| 命令 | 同事务检查与提交 | 不可发生的行为 |
|---|---|---|
| SubmitTask | 项目范围→重复键及hash→新请求profile/能力校验→槽位/排队容量→task/input/初始checkpoint/余额/事件/回执；有空槽可原子提升最早 queued | 重复键因满载或旧profile离线而失败；成功回执先于提交 |
| ClaimTask | free槽、最早queued、未取消/到期→running＋slot active＋started事件＋回执 | 两个Runtime领取同任务/槽；把draining当free |
| PrepareModelAttempt | task版本、稳定step、轮次、窗口/字节、剩余额度→context＋attempt＋各维预占＋事件/回执 | 先在内存扣钱再分批写；超预算仍调用桩 |
| GrantDispatch | task/attempt版本、取消/截止/存储健康→派发意图、epoch/nonce、回执 | 把查回执当作新派发；没有成功回执先调用桩 |
| CommitAttemptResult | 唯一结果事件→usage/结算；task仍可推进时另含模型结果、计划/决策、检查点与事件 | 回应重复结算；终态后推进计划；持写锁解析无限正文 |
| RequestCancel / EnforceDeadline | 已终态→已有取消→deadline→新意图，严格先后；排队可终结，运行发取消意图；事件/回执 | 重复取消跨deadline改写已接受取消；存储失败假报受理 |
| FinalizeTask | CAS、取消/截止检查、合法报告/失败原因→终态/报告/checkpoint/事件；有owner槽转draining | 单独写完报告后状态丢失；完成覆盖先提交取消 |
| ConfirmCleanup | 当前slot版本、owner、进程epoch/桩操作句柄已清理证明→槽free＋事件/回执 | 终态一写就复用仍有本地执行的槽；未知费用阻塞已确认本地回收 |
| ReconcileAttemptUsage | 稳定usage/correction键→差额账目、余额、attempt审计及回执 | 终态CAS失败导致已付费调用漏记；迟到结果覆盖报告 |
| RecoverTask | 检查点/预算核对、旧attempt分类、必要恢复标记、下一动作与认领 | 自动重置deadline/尝试/额度；重放已提交步骤 |

响应解析/结构校验在事务外完成，但必须限量且绑定 request_hash/context_version；事务内再次检查 task_version。若取消与结果竞争，费用处理独立保留，调查推进CAS失败不吞账。

### 4.2 必须持续成立的不变量

1. 同项目同幂等键至多一个task；有202受理回执必有已提交task及初始检查点。
2. 固定两个槽，active+draining≤2、queued≤20；running必须占active槽；非free owner唯一；终态只可占draining，queued不占槽。
3. 一个task至多一个推进协程；模型attempt在当前进程只能获得一次可消费派发许可，同attempt接收计数≤1；数据库命令重放不重放外呼。
4. 每逻辑动作至多3次执行尝试，每任务模型尝试≤12、完整决策轮≤8；计数持久化，纠正/重启不刷新。
5. 各资源 settled/outstanding 均非负；新预占后总占用≤批准限额；真实结算超额可存并标breached，但之后无新许可。
6. 同一attempt同一资源的相同结算事件至多一次；账目重放结果等于余额；未知派发的费用和最坏输出预占不能因失败/终态释放。
7. 冻结输入/profile/budget/context不原地修改；已提交步骤不重放，终态及调查结果不回退。
8. 报告和completed同事务；本阶段不接受无取证的root_cause_supported，不足报告不混作执行异常。
9. 事实事件、回执与业务提交同事务；没有持久结果的内存日志不能证明任务完成；事件seq在task内唯一有序。
10. 故障/重启后deadline仍包含原受理起的停机时间；draining本地句柄清理与供应商费用是否已知互不替代。

### 4.3 COMMIT 不明和回执丢失

区分 BEGIN前未执行、已确认rollback、明确commit、事务仍打开的COMMIT BUSY、提交结果不明五种。明确rollback可用原command_id重做；BUSY由写线程重试COMMIT或确认rollback，不重跑事务体。I/O错误、进程死于COMMIT附近、回执丢失时暂停新派发，恢复健康连接后查command_results/唯一业务键，再决定复用或重做。

**派发是特例**：即便找到GrantDispatch已提交回执，也不得直接再次调用同attempt。只有当前epoch下尚未消费且只投递一次的许可可以派发；重启或许可消费不明时旧attempt标unknown，按策略另建attempt、另预占。数据库 exactly-once 命令效果不能被表述为模型 exactly-once。

测试既要覆盖“写前抛错”，也要覆盖“真实事务已提交但不交付回执”，通过独立桩接收清单比对。不能用一个总是抛出异常的内存mock证明磁盘提交一致性。

## 5. 状态机、取消、超时与恢复

```mermaid
stateDiagram-v2
    [*] --> queued: 受理提交
    queued --> running: 绑定空槽
    queued --> cancelled: 显式取消
    queued --> timed_out: 到期
    running --> completed: 合法不足报告
    running --> failed: 永久错误或预算用尽
    running --> cancelled: 有效取消意图
    running --> timed_out: 原始截止到期
    completed --> [*]
    failed --> [*]
    cancelled --> [*]
    timed_out --> [*]
```

调查结果沿用全部领域枚举：queued/running及异常终态为not_concluded，completed为合法调查结果。本阶段仅产生insufficient_evidence，不放开有证据根因接口。free→active→draining→free是**独立槽状态机**，不能和任务执行状态合并。

### 5.1 调度与生命周期

- FIFO按created_seq，兜底250ms扫描，通知只唤醒；每task推进协程注册防重，数据库CAS兜底。
- 独立监督循环处理所有queued/running的deadline及取消，不等待模型桩结束；总期限180秒，单次模型30秒且不超过剩余总期限；单次期限覆盖桩接收/等待/返回全过程。
- 取消先查终态、已有有效意图、再查deadline，意图先提交则在竞态中优先；客户端断开不取消任务。API意图受理后到cancelled≤5秒；到期后到timed_out≤5秒，存储可用为前提。
- 结束/取消/超时后先终态+槽draining，再停止/await本地桩操作及清理回调、确认无执行句柄，才free。测试可屏障延迟清理，必须证明有终态仍不超派发。
- graceful shutdown停止新受理，给予未终态工作有限退出窗口，关闭本地桩等待，将未知尝试保持预占并让下次恢复；不得把正常服务停止伪装用户取消。关闭必须等待数据库已开始命令结束/核对，不强制截断写线程。

### 5.2 启动恢复顺序

1. 取得单实例锁，打开新schema业务库、检查版本/迁移，建立新的process_epoch，ready保持false。
2. 重建账目余额与回执一致性；确认旧服务进程已退出。本阶段没有工具子进程，旧epoch的本地桩协程不会跨进程残留；测试接收清单只作为审计，不能据此自动假定未知费用已知。
3. 优先扫描已提交取消、到期任务与draining槽：取消先于到期的合法意图落cancelled，无意图且过期落timed_out；终态不改写，本地句柄确实不存在才确认清理。
4. 保留running的原active槽与queued原序；未dispatch的reserved尝试按持久阶段证明未进入派发门才允许继续，旧dispatch未结算尝试标interrupted/unknown并保留额度。
5. 从最新已提交checkpoint重建phase、计划、context、rounds、逻辑动作ID、format_correction_used、next_eligible_at。已提交模型响应直接复用；未提交只读模型请求按原动作至多3次重试，新attempt不刷新总预算。
6. 剩余额度或时限不足时明确failed/timed_out，不用恢复动作额外加时；服务与存储恢复起≤5秒认领，足够条件下桩流程≤10秒终结，过期≤5秒终结。计时起点由外部harness记录，不等ready后才开始计时。
7. 就绪后恢复接收；持续监督即使ready曾为false仍处理取消/截止。账目、槽位或epoch无法核对时拒绝新派发并保留诊断，不能清库“恢复”。

UTC用于持久绝对deadline，单调时钟用于同epoch间隔。保留last_seen_utc；依架构默认回拨/增量偏离超过2秒则CLOCK_UNTRUSTED、停止派发并在可写时failed，不能随重启重新给180秒。虚拟时钟只供受信测试注入，不作为API参数修改。

## 6. 幂等与预算实现细则

### 6.1 请求幂等

输入hash覆盖项目、脱敏规范化调查输入与时间窗、显式版本profile/budget、快照/知识/Memory选择及提示词版本；固定JSON顺序/UTF-8/整数单位，排除task/trace/提交时间。本阶段disabled字段显式规范为disabled/空集合，不能调用尚未实现模块解析别名。

先检查项目范围和语法，再查重复键；同hash返回原任务，异hash返回409；新任务才检查profile仍启用及容量。重复键即使当前profile不可用也能返回旧任务；同项目同键由UNIQUE和事务保证，不靠内存dict去重。

保留task/幂等记录至少7天；本阶段不做自动清理，测试用时钟验证保留边界，正式清理入口留到完整M1数据生命周期阶段。不得清理运行中、draining或仍需未知费用核对的数据。

### 6.2 预算与计数默认

| 维度 | 默认/阶段处理 |
|---|---|
| 决策/尝试 | 8轮；12个模型attempt；每逻辑动作最多3次，最多一次语法纠正；工具尝试上限契约保留12但执行能力关闭 |
| 时间 | 总180s、模型单次30s、监督250ms；真实时钟验秒级门槛，虚拟时钟验边界 |
| 单次窗口 | S=6144、O=1024、H=512；桩profile W=8192，I=min(S,W−O−H) |
| 累计token | 输入24576、输出8192，合计32768；只对桩明确定义的计数成立 |
| 字节 | 累计输入120KiB、累计输出24KiB、单次输出8KiB；输入按适配后的固定规范编码计算 |
| 费用 | 架构默认USD 0.05；本阶段用合成price_version验证预占，仅simulated金额，绝不显示为真实账单 |

每attempt先同时预占尝试数、输入量、允许的输出上界与合成费用上界，再允许调用桩。输出上限可取配置上限与剩余额度的较小值，若不足以形成最小合法输出就拒绝，不先发再说。

桩计数器建议采用**固定词表/固定模板的合成协议**：测试脚本声明已冻结请求哈希与精确token数量，未知请求不自动猜数，而返回STUB_INPUT_UNRECOGNIZED；字节仍对真实序列化内容计算。它是桩自身协议的精确计数，不是对真实模型用字符数估token，不具备真实tokenizer兼容性证明。窗口临界测试用生成的合成token序列，标记token_source=stub_counter。

上下文先保存固定规则、输入、计划与有界历史；有重复状态摘要时可做确定性去重并保存前后哈希。**真实证据压缩与引用保留本阶段不验收**；不能构造空evidence集合得到100%就宣称AC-03压缩保真通过。

### 6.3 费用结算与未知项

- 预占R、已知实际A：outstanding减R、settled加A，账目与余额同事务；unknown保留R。真实超额A>R保存实际并breached，禁止后续预占；不截小A保证账面“通过”。
- 相同结算键重复、乱序usage或重复回执都不重复记账；更正以correction_of+差额追加。同命令重试不能生成新结算键绕去重。
- 区分本地输出token、供应商usage、费用状态；桩可明确返回usage缺失、文本成功但费用未知、错误响应不说明计费等场景。缺价/无上界拒绝费用硬限额模式；开发非硬限额模式保留unknown和其他上限。
- cached输入是输入子集，合成定价用cached/uncached互斥量；不可见推理计费需独立可控上界。unit、currency、rounding、price_version随attempt冻结。
- 费用摘要包括known_subtotal、unknown_attempt_count、outstanding_upper_bound、total_cost_state=simulated_known/simulated_unknown；存在未知时总额NULL，不把已知小计或预占上界当总费用。
- 超时、取消、进程重启后未知attempt继续占最坏费用；新attempt另预占。迟到结算可更新费用摘要和审计版本，但不得改写历史最终报告文本、执行终态或调查结果。
- 付费请求和账单不存在于本阶段。桩验证的是控制算法，不能据合成价格说已实现某供应商硬费控。

## 7. 模型桩契约与故障注入

### 7.1 桩接口

| 对象/操作 | 约定 |
|---|---|
| ModelRequest | task/step/attempt ID、logical_action_id、冻结profile/脚本版本、context_version、规范请求/hash、输出token/字节上限、单调绝对deadline |
| CancelSignal | Runtime/监督器持有的事件，模型响应不能清除；可控clock用于等待，不允许无限阻塞事件循环 |
| ModelResult | bounded text、finish_reason、模拟provider_request_id、usage或unknown、计数来源、received_bytes、错误分类、received/dispatch事实 |
| ScriptedModel.complete | 一次受许可调用产生一次接收记录，按冻结脚本phase/attempt_no选择动作，无隐式重试、无socket、无读取业务data/文档 |
| ScriptedModel.cleanup | 终止本地等待/取消回调、返回cleanup proof；可由测试屏障延迟，证明draining不提前释放 |
| CaptureSink | 测试侧接收清单，含attempt/请求哈希/接收时间；只记录脱敏结构，不传回作为模型观察或标准答案 |

服务只装配ScriptedModel。测试harness私有提供ScenarioController和脚本；业务请求最多选已登记profile版本，不能传入错误码序列、预期结果、评测答案或任意文件名。桩内有预定回复是模型桩的定义，但这些脚本不能被包装成知识或用来通过真实质量验收。

### 7.2 必需桩场景

| 场景 | 注入与预期 |
|---|---|
| 正常 | 返回合法plan，再返回不足报告；两次attempt、一次completed、无工具调用 |
| 429/503 | 429两次后恢复、503一次后恢复；调用次数/退避符合策略。合成长Retry-After>2秒按架构记RATE_LIMITED_DEFERRED，不提前请求 |
| 永久错误 | 401/403、schema非法、未知工具、非法授权字段；无重试，无真实工具执行 |
| 格式错误 | 非JSON一次纠正有效；再次非法则失败；重启后纠正机会不可重置；网络重试与纠正共用3次上限 |
| 卡住/迟到 | 接收后等屏障，单次绝对时限终止；取消后模拟迟到usage/结果，仅结算不推进；滴流式合成响应不能刷新总截止 |
| 输出/窗口超限 | 边界下/等/上，超限正文不接受为决策；窗口/预占不足接收计数为0 |
| 未知计费 | 接收后无响应、usage缺失、错误响应、cached分类、价格缺失、超预占usage；余额/摘要按§6.3 |
| 派发竞态 | 取消在许可前/后、许可提交回执丢失、重复命令结果；同attempt接收≤1，未知时新attempt另占额度 |

调用工具的决策在本阶段不派发：未知名称→UNKNOWN_TOOL；契约保留的已知工具但本阶段禁用→CAPABILITY_NOT_ENABLED。两者都不调用原型tools、不临时伪造工具成功结果。工具边界之后的恢复可以在**测试专用harness**注入合成检查点作前向兼容探针，但不计为真实工具执行/回收或PRD该场景通过。

### 7.3 存储与进程故障

故障hooks仅在测试装配：before_begin、before_reserve_commit、after_commit_before_receipt、after_dispatch_commit_before_delivery、after_stub_received、after_result_before_commit、after_terminal_commit_before_reply。harness收到稳定屏障后才杀进程/释放，不靠sleep猜时序。

- 用临时真实SQLite验证约束、rollback、两连接BUSY及回执丢失；故障包装器用于可控I/O异常，不把注入异常等同于真实断电证明。
- 崩溃测试用独立服务子进程，父harness持有接收清单和屏障FD；仅测试harness可以拉起/kill固定测试服务，不是工具执行能力，不执行应用快照。
- 源服务确认退出后再恢复同一测试库，检查任务、命令、预占、attempt接收与事件；不给恢复阶段清空账本。
- 虚拟时钟跑大多数截止/退避逻辑；AC-08相关秒级样本用真实单调时钟。原180秒deadline样本需要真实等待时按原值验证，不能将180ms结果改标180s通过。

## 8. 实现顺序与依赖关系

```mermaid
flowchart LR
    A[契约 / Clock / 冻结配置] --> B[SQLite迁移 / 独占写命令]
    B --> C[任务幂等 / 槽位 / 有限准入]
    B --> D[预算账本 / 幂等结算]
    A --> E[模型桩 / 接收捕获]
    C --> F[最小Runtime / 派发门]
    D --> F
    E --> F
    F --> G[取消 / deadline / 恢复]
    G --> H[本地API / trace查询]
    H --> I[崩溃回归 / 阶段交付报告]
```

测试与实现同批进行；图表示代码依赖，不表示最后才写验证。事务事件与故障hooks从存储批次就加入，API只在底座稳定后装配。

| 批次 | 实现内容 | 前置依赖 | 本批退出证明 |
|---|---|---|---|
| S1 契约 | 状态/错误/ID、Clock、冻结profile/budget、最小模型/报告schema | 无 | 合法组合/非法迁移、哈希规范、时钟边界、真实profile禁用 |
| S2 持久化 | 新迁移、写线程/队列、commands/回执、读连接、事件 | S1 | FK/UNIQUE/CHECK、rollback/BUSY/丢回执、并发命令和有界背压全部通过 |
| S3 任务与槽位 | submit/claim、幂等、FIFO、单task协程注册、draining/free | S2 | AC-01/02规定数量与冲突测试；模拟清理未完成不超派发 |
| S4 账本 | 余额与ledger、预占、settle/release/correct、unknown与breached | S2/S1 | 双并发预占不超发；重复/乱序结算一致；提交不明暂停派发；余额重建相等 |
| S5 模型桩 | ScriptedModel、计数、合成价格、接收捕获、Clock/屏障 | S1，捕获格式对齐S2 | 无socket、请求/响应上限、脚本唯一版本、可取消与错误/unknown输出 |
| S6 Runtime | plan/report有限循环、持久逻辑动作、context、Gateway、单次派发 | S3/S4/S5 | 每attempt仅一次接收、3/12/8上限、格式纠正重启不刷新、无工具/真实模型路径 |
| S7 恢复与监督 | cancel/截止、持久退避、故障关闭、启动恢复、清理确认 | S6/S2 | 原deadline/预算不变；约定的原始及扩展崩溃边界；迟到只记账；墙钟取消/恢复门槛 |
| S8 API与交付回归 | 薄路由、lifespan、trace/报告分页、stage1/full-m1报告和退出码 | S7 | API错误/幂等/容量一致；重复归一化结果一致；缺套件/故意失败均非零 |

不新增真实模型adapter的空壳或临时“先可用”外呼捷径。真实模型和工具执行需后续独立实现任务并先通过架构§17的前置门。

## 9. 验证矩阵与 PRD 覆盖边界

所有命令和文件名为待实现的验证入口，本轮不执行。建议 `unittest discover -s tests/control` 运行底层测试，再用 `python3 -m agent_task_platform.verification.run --suite stage1` 汇总。每个测试有稳定ID、输入/脚本版本、预期状态、屏障、重复次数、样本/断言和manifest哈希；报告真实耗时、环境、数据路径的脱敏引用及失败原因。

### 9.1 第一阶段必须可执行的验证

| 测试组 / 拟测试文件 | 方法与硬断言 | 对应验收 |
|---|---|---|
| C01 `test_admission.py` | 屏障锁2运行+20排队，第23新键429且无task；重复仍返回原任务；22任务受理后1秒内及重启后可查；整组10轮，终态不回退；增加draining反例 | AC-01 |
| C02 `test_idempotency.py` | 顺序/并发/完成后重启各100次仅一个任务；100异参409；跨项目不冲突；profile后禁用仍返回重复结果 | AC-02 |
| C03 `test_transactions.py` | BEGIN失败、确认rollback、COMMIT BUSY、commit成功丢回执和进程崩溃；原command只一份业务效果；未确认不得派发 | AC-02/07、AR-01 |
| C04 `test_budget.py` | 每维低/等/高边界、并发预占、未知响应、迟到/重复/乱序usage、cached计价、费用缺价/无上界、A>R如实breached；重建账目=余额 | AC-03/10、AR-01 |
| C05 `test_dispatch.py` | 许可前/后取消、回执重放、接收后kill、多个唤醒；同attempt接收≤1；重试新attempt另占额度 | AC-07/08、AR-02 |
| C06 `test_runtime.py` | 合法plan/report；非法JSON一次纠正；schema错误不纠正执行；8轮/12attempt/每动作3次和窗口/字节边界；有效工具能力禁用、未知工具拒绝 | AC-03的控制部分 |
| C07 `test_recovery.py` | 接受后未启动、模型接收中、模型结果返回未提交、终态提交未回包四个模型控制边界各10次；已提交结果不重放；未知预占保留；原期限跨停机 | AC-07，第三个为额外模型探针，不替代PRD工具边界 |
| C08 `test_cancel_deadline.py` | 排队/桩等待取消各10次≤5秒；queued/running原deadline各10次到期后≤5秒；重复取消跨deadline、时钟异常、迟到结果0终态改写、draining延迟清理 | AC-08的非工具部分 |
| C09 `test_retry.py` | 429/503/超时/格式纠正、有上限退避、长Retry-After不提前重试、401/403等永久错误重试0；重启保留next_eligible_at | AC-07、AR-07 |
| C10 `test_events_reports.py` | 状态/账本/事件/回执对账；无悬空预占；unknown标记完整；不足报告/终态原子；模拟秘密标记不出现在导出/桩请求 | AC-10的当前路径，AC-09仅基础schema |
| C11 `test_api.py` | 202/409/429/422/503一致、跨项目拒绝、分页、live/ready不泄漏绝对路径/配置、shutdown不假取消；禁传endpoint/脚本路径 | AC-01/02/10/14切片 |
| C12 `test_regression.py` | 控制集两次归一化状态/动作/计数一致；植入断言失败非零；full-m1缺套件非零；阶段通过不覆盖正式未验收 | AC-12的底座部分 |

C07的“进程kill”和C03的注入异常分别报告；不能把每个提交异常重复十次当作覆盖所有四个真实崩溃点。接收清单在测试父进程持久保留，业务进程未得到的响应仍未知，不借测试全知视角结算费用。

### 9.2 PRD AC-01 至 AC-14 的阶段状态

| PRD项 | 第一阶段可交付/验证 | 保持未验收的原要求 |
|---|---|---|
| AC-01 | 全部受理/容量/查询/终态条款，按原10轮 | 完整平台后续再次回归，不降低容量和时限 |
| AC-02 | 全部重复/并发/异参/跨项目条款，按原次数 | 后续真实模型接入重跑；不承诺供应商exactly-once |
| AC-03 | 控制流、轮次/尝试/窗口/字节/合成费控边界 | 57/60真实计划率、真实计数兼容、证据/反例压缩保留与补取 |
| AC-04 | 只验证禁用/未知工具零执行，不能计工具验收 | 全部工具契约、路径安全、进程树2秒回收；本阶段不做 |
| AC-05 | 无RAG实现或效果测试 | 原30+10检索、Hit@5≥27/30、无依据≥8/10、隔离及引用100% |
| AC-06 | 无Memory实现或收益测试 | 原10对/10拒用、每臂30次≥24、不降质、撤销/失效核验 |
| AC-07 | 原15基本场景中13个可做，每个10次=130次；另扩展事务/费用控制组 | 工具超时、工具返回后未提交的崩溃场景各10次=20次仍欠缺；150次完整通过保持未验收 |
| AC-08 | 排队/模型桩取消、queued/running总deadline与恢复时限，按原次数/秒数 | 工具等待取消、真实HTTP慢流/连接清理及远端边界后续验证 |
| AC-09 | 不足报告schema、虚构根因拒绝和报告提交原子性 | 全部真实证据引用/上下文可见性/关键根因100%/普通事实≥95%/语义评审 |
| AC-10 | 当前任务、桩调用、账本及恢复事件100%对账，当前导出脱敏 | 工具/检索/Memory事件、所有出站/索引/Memory canary及真实usage适配 |
| AC-11 | 可报告阶段API/账本耗时作开发基线，不替代指定负载 | 原3模型+2工具+1检索、100任务×3轮、API p95≤300ms/编排≤500ms和真实成本报告 |
| AC-12 | stage1单入口、确定性回放、失败/未验收退出、版本报告 | 检索/Memory/质量/全量真实报告未实现，原全部套件仍需完成 |
| AC-13 | 模型桩可完成不足控制路径，不能算正确拒答质量 | 原留出20×3、定位39/48及13/16多数、不足12/12、人工评分全部保留 |
| AC-14 | 当前项目/API范围、无任意脚本/外呼、trace canary等具名控制测试 | 至少32个完整安全例、路径/进程/知识/Memory/答案隔离及完整高危清单关闭仍未验收 |

AC-07的130次包含：429、503、模型超时、非JSON、schema非法、未知工具、排队取消、运行取消、受理后未启动崩溃、模型请求中崩溃、终态提交未回包崩溃、数据库写失败、队列满。模型结果返回未提交是额外扩展，不能替代原工具结果边界。原永久错误401/403、越权、缺参各10次作为独立扩展组；工具领域的越权/缺参不执行，阶段以输入/模型决策拒绝路径记录覆盖范围。

### 9.3 回归结果与退出语义

- 记录每条正式AC的coverage=full/partial/not_implemented和test_status=pass/fail/unverified；只可对完整条款都已执行的AC报告full+pass。没有测试结果的规划一律unverified。
- `stage1`要求本计划C01～C12及130个基础场景和规定扩展组全部通过才退出0，报告醒目标注stage1_scope_only、full_m1_status=unverified。同一测试实现可以贡献多个相关断言，但只有完全相同的故障点、次数和期望才复用同一结果，不能把10次样本重复标成两个独立场景的20次。
- `full-m1`请求包含所有正式AC；本阶段缺工具/RAG/质量等，必须非零。阶段成功不把partial变成pass；不得用skip=success。
- 语义人工待评保持awaiting_review，未验收非零；不因桩固定返回了“正确不足”自动导入人工通过。
- 归一化仅排除时间戳、随机run/trace ID和性能观测；状态、逻辑动作顺序、事件类型、尝试数、余额/unknown均应一致。ID映射规则冻结，不删除失败记录获得一致。
- 实现阶段每次执行生成环境/版本/manifest、逐例结果、状态/费用/接收对账与失败摘要；异常样本保留。提交不明或故障屏障未触发属于测试基础设施失败，修复后整组重跑，不减少分母。

## 10. 原型复用与重构

| 现有文件 | 可参考 | 本阶段处理 |
|---|---|---|
| `app/main.py` | FastAPI提交/查询入口和Pydantic基本校验 | 新包薄路由+应用服务，替代无管理create_task；旧文件保留，不导入其startup写旧DB |
| `app/config.py` | 集中配置/环境注入思想 | 新冻结配置只启用scripted；不继承旧模型地址、密钥或默认sandbox/DB路径 |
| `app/store.py` | SQLite及参数化值写入思想 | 新迁移/仓储/命令/账本；不复用任意字段拼SQL更新、浮点步号或“只保存tasks/steps”的schema |
| `app/executor.py` | 有限循环、一次语法纠正概念 | 重构状态循环、稳定动作/attempt、预算/恢复；不复用大括号计数解析、答案示例、无检查的evidence字符串与任意切片 |
| `app/llm.py` | 未来兼容接口可参考载荷形态 | 本阶段完全不导入/调用；unknown不能再变0；真实适配后续实现 |
| `app/tools.py` | 后续工具职责参考 | 本阶段不执行、不复用to_thread作为终止边界；能力显式关闭 |
| `app/__init__.py` | 包结构参考 | 新包独立标记，不改变原包行为 |
| `data/`、requirements、run.sh | 原型演示参考 | 全部保持原样；新测试root不触及旧数据，旧启动脚本不作为阶段入口 |

可复用的是技术选择和接口经验，不是原型的可靠性声明。第一阶段不会因本地已有SQLite文件、模型配置或沙箱日志就迁移个人数据、验证根因或启用额外能力。

## 11. 第一阶段最小可交付范围与退出门

最小交付是一个**只使用模型桩、可查询且可恢复的本地任务服务**，具备：

1. 新独立包及新schema，原型代码/数据不动；本地submit/query/cancel/trace/report/health接口。
2. 2执行槽+20等待、重复键优先、单task协程、短事务命令/回执、终态CAS和清理后释槽。
3. plan→不足报告的桩闭环；8/12/3及时间/字节/桩token/合成费用预算，预占/结算/unknown/correction完整台账。
4. 排队/模型等待取消、原deadline、重启检查点、有限重试、派发回执不重发和迟到只记账。
5. 本地自动回归：130个适用基本故障、规定扩展一致性组及C01～C12报告；正式M1欠缺项明示，不用桩代替真实质量指标。

实现顺序为 **契约与Clock → SQLite命令/迁移 → 任务/槽位与账本 → 模型桩 → Runtime派发 → 取消/恢复 → API与全阶段回归**。S3/S4概念独立但共享事务约束，不能各自实现后再靠异步补偿拼一致性。

以下情况阻止阶段交付：任一unknown额度被释放、同attempt重复接收、commit未确认仍派发、终态回退、draining槽提前复用、缺失故障组被标通过、实际导入旧app/外呼/执行工具、回归未验收却返回完整M1通过。

阶段完成后才能计划工具监督与证据模块；首例的40次模拟+40次回环、RAG/Memory和真实模型质量仍需后续独立实现与原标准验收。本计划不授权自动进入这些后续范围，也不将第一阶段完成等同软件故障调查平台已经完成。
