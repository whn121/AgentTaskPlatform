# 可恢复单 Agent Runtime 设计

版本：v0.2（设计收口，待实现与验证）  
日期：2026-12-05  
依据：[PRD v0.2](PRD.md)、[架构 v0.2](ARCHITECTURE.md)、[第一阶段实施计划](IMPLEMENTATION_PLAN.md)、[首例设计](first_case.md)，以及当前 `agent_task_platform/` 全部源码（含迁移）和 `tests/` 两个测试文件。

本轮只修订本文，不实现 Runtime、迁移或测试，不运行现有测试，不宣称任何新增验证已通过。本文含控制测试设计，同样属于维护者域，禁止进入 Agent 输入、可读快照、RAG 或 Memory。v0.2只收口恢复策略、检查点、格式纠正、事务与验证映射，其他范围沿用v0.1。

## 1. 范围、现状与本轮策略

目标是有限状态、可恢复的单 Agent 循环。一个进程可承载两个独立任务，每个任务至多一个推进协程和一个本地在途模型等待，不做多 Agent、并行决策或多 worker；本地等待结束不意味着远端执行已结束。

下一实现切片仍只启用 FakeModel，正常闭环为 plan→report→completed/insufficient_evidence。没有取证能力，不接受根因报告，不执行工具、RAG、Memory 或修复，也不读取旧 `data/`。正式 M1 的 act/observe 和有证据报告作为后续接入点，不能用空证据集证明业务质量达标。（FR-01/02/07，实施计划 §1/7）

### 1.1 实际底座与接入缺口

| 当前文件 / 已有机制 | Runtime 可复用 | 尚不能据此认定具备的能力 |
|---|---|---|
| `persistence/database.py`、`writer.py` | 单实例 inode 锁、WAL/FULL、独占写线程、有界队列、命令回执与提交核对 | `Database.command()` 同步等待 Future；当前 Gateway 在事件循环中调用它，可能阻塞监督。迁移器只接受校验和匹配的 001，不会自动识别新增迁移 |
| `persistence/repositories.py` | 准入/FIFO、取消意图、失败终结、draining/清理证明、诊断扫描 | `finish()` 不支持 completed；没有恢复认领、协程注册、报告完成事务。通用 checkpoint helper 不保存完整 Runtime 游标 |
| `budget/service.py` | 原子预占、单次派发许可、结算、更正、未知预占保留；结果与账本原子提交 | 新逻辑动作预占即增加 `tasks.rounds_used`；模型成功会把 `steps.status` 标 committed，这只是传输步骤完成，不是决策已接受 |
| `models/gateway.py` | 每次 call 仅一次 attempt、幂等结果回放、截止/取消、显式重试门 | 不解析 JSON；同逻辑动作要求完整请求 identity 不变；不支持已 reserved 调用的恢复派发；`retryable` 不构成 Runtime 自动重试授权 |
| `models/contracts.py`、`scripted.py`、`clock.py` | 有界类型、nullable Usage、合成计价/计数、序列故障、可注入等待 | FakeModel 脚本索引/接收清单在内存；没有持久清理证明、跨进程捕获、动态上下文 tokenizer 或真实模型兼容性 |
| `persistence/migrations/001_control.sql` | 任务/尝试/预算/上下文/检查点/计划/报告/事件表及约束 | 没有 Runtime 决策唯一键、请求原文和逐轮业务状态；已有 plans/reports 表不代表已有读写协议 |

`tests/control/test_foundations.py` 与 `test_models.py` 定义了 84 个现有测试方法，覆盖底座和单次 Gateway；当前源码没有 Runtime 测试。上轮通过记录不替代未来集成回归，也不能把 Gateway 显式重试 unknown 的测试解释为 Runtime 应自动重试。

### 1.2 与既有设计的两处明确衔接

1. **未知调用不自动重试**是本轮用户约束，优先于 PRD FR-06/§8.3、架构 §10.2 和实施计划 §5.2 中允许未知只读模型请求有账重放的策略。Runtime 默认冻结 `unknown_result_policy=fail_closed`：无取消/总到期时记 failed/MODEL_RESULT_UNKNOWN，保留原始 cause；不等待人工续跑、不引入 paused 任务状态。操作者可显式新建关联任务，使用新幂等键并知晓原请求可能仍计费，Runtime 不自动创建该任务。
2. 架构 §10.1 将“模型结果、决策/解析失败、检查点”写在一个边界。为复用已有 `commit_model_result()`，推荐细化为 **T_result：模型结果＋账本＋结果可用检查点；T_decision：决策处置＋业务输出＋业务检查点**。中间状态可恢复且绝不触发动作。业务步骤完成仍遵守 FR-06：输出、完成状态、检查点同事务；最终报告与 completed 同事务。这里是明确的接口细化建议，不能宣称现有实现已实现架构中的一体提交。

**自动恢复持久状态，不等于自动重发未知外呼。** 本策略只有一个运行模式，不提供为了验收临时开启的unknown重试开关，也不以测试harness的全知接收清单消除业务未知。费用unknown与调用结果unknown分开：已完整返回的合法决策可以继续，费用未知的429/503可以按预算重试；只知道模型可能执行过却没有已存输出，不能继续假定成功。

| AC-07中的要求 / 场景 | 本Runtime行为 | 验收结论（实际运行后才可判分） |
|---|---|---|
| 已提交步骤重放0、原预算/deadline不刷新、未知额度保留 | 原样实现；已有结果仅本地校验、已有决策仅消费持久游标 | 可按原断言验，不因保守策略豁免 |
| 429/503、一次语法纠正、受理后未启动、终态回包丢失等安全恢复 | 自动执行有界本地恢复或新建确定性错误重试attempt | 保持原预期状态、次数和时限 |
| PRD §8.3第3项：模型首次超时、第二次有效，最终成功 | 首次超时即结果未知；无取消/总到期时failed/MODEL_RESULT_UNKNOWN，不发第二次 | 与原成功预期冲突；正式AC-07用例记fail（未执行时unverified），不能用RT-05安全测试的pass替代 |
| PRD §8.3第10项“模型请求中崩溃” | T2已提交且无T_result，自动完成unknown标记和失败收敛，不自动重发 | 可满足可查询/保账/收敛时限，不满足原有账重放成功恢复预期；同样不能计完整通过 |
| 工具超时、工具返回后未提交等场景 | 依后续工具实现和独立只读重放规则，不受模型禁重发规则替代 | 当前未实现，保持unverified，不能删掉对应20次 |

PRD的15场景×10=150次、永久错误扩展组、≤5秒认领/超时收敛及足够时间路径≤10秒终结门槛全部保留。正式报告分别列original_expected、actual、test_status、policy_difference；未跑为unverified，跑出不同终态就是fail，不能标skip/pass或缩小分母。Runtime控制切片可单独通过，**不等于实施计划全阶段退出或AC-07 full+pass**。仅靠当前两条策略不能同时实现“未知不重发”和“未知超时后第二次调用成功”；后续若要满足完整PRD，必须显式统一需求，或另行实现经验证的结果查询/未执行证明机制后重新设计与验收，本轮不假定存在这些能力。

## 2. 所有权、生命周期与有限循环

### 2.1 模块与职责

| 待实现模块 | 责任 | 不能拥有的权限 |
|---|---|---|
| RuntimeManager / TaskSupervisor | 服务生命周期、每 task 协程注册、250ms 监督、取消/到期、恢复认领、本地句柄清理 | 不解释模型内容，不以通知队列作为事实源 |
| RuntimeEngine | 从持久游标选择下一安全步骤，调用 Gateway，申请业务状态推进 | 不直接执行模型文本，不绕过写命令修改状态 |
| DecisionValidator | 有界 JSON/schema/阶段/能力校验，返回明确处置及错误 | 不读私有评分器，不把语言表述认定为事实 |
| ContextBuilder | 从冻结规则、任务、已提交计划/观测确定性构建输入与计数 | 不载入未提交响应、评分答案、隐式工具结果 |
| RuntimeRepository / ReportService | 逐轮唯一性、计划、决策处置、完整检查点、报告原子终结 | 不在事务中调用模型、解析无界文本或扫描文件 |
| ModelGateway / BudgetRepository | 一次受许可尝试、结果归一化、账本及模型结果落盘 | 不决定任务完成，不用 retryable 自动调用第二次 |

以上是同一模块化单体内的职责，不新增服务或 Agent 框架。后续文件建议沿用实施计划的 `runtime/engine.py`、`decisions.py`、`context.py`、`tasks/recovery.py`，业务事务放独立 Runtime 仓储；此处不创建文件。

### 2.2 服务生命周期

服务依次经历 starting→recovering→ready→stopping；存储不健康时处于 not_ready，属于服务状态，不写成任务执行状态。

启动先取得单实例锁、校验迁移与账目，注册新的 process_epoch，确认旧实例退出；先处理终态/draining、持久取消和已到期任务，再恢复其余 running 与 queued。running 保持原槽位和 FIFO 事实，不能统一重新排队。通过恢复认领命令更新当前 owner epoch/slot_version，拒绝旧协程写业务状态。

进程内注册表以 task_id 去重；唤醒只设置有界信号，反复扫描不会再建第二条推进协程。注册表不提供跨进程保证，数据库单实例锁和事务条件是第二道边界。注册表登记失败不能留下一个未被管理的 create_task。

停止时拒绝新任务/新派发，先允许已开始的有界数据库命令结算或核对，再停止本地模型等待。服务关闭不是用户取消：记录 shutdown 中断，保留未知额度；下次启动按第 7 节分类。终态前不释放 active 槽，终态后不跳过 draining。没有未提交外呼的任务可在原期限内恢复；存在未知调用的任务按本策略失败收敛。

### 2.3 每任务循环

```mermaid
flowchart TD
    L[读取一致快照 / 最新检查点] --> G{终态、取消、到期、存储健康检查}
    G -->|可推进| C[准备或恢复当前轮上下文]
    C --> M[预占 / 派发许可 / 一次模型调用]
    M --> R[持久结果与账本 T_result]
    R --> V[错误路由 / 成功正文严格校验]
    V --> D[原子处置决策 T_decision]
    D -->|plan 接受| L
    D -->|仅语法错误且可纠正| C
    D -->|act：后续能力启用后| A[顺序执行已提交动作 / 逐项观测提交]
    A --> L
    D -->|已完整返回的可重试错误| W[持久退避 / 有限等待]
    W --> L
    D -->|合法不足报告| F[报告与 completed 原子终结]
    D -->|非法或未知调用| E[失败终结]
    G -->|取消或到期| E
    F --> X[draining / 确认本地清理 / free]
    E --> X
```

图中的 D/F 可合并为一次最终提交，不能先接受报告再补写 completed。存储故障走暂停推进/核对分支，不能在内存假称失败已落盘。

任务内 Runtime 游标与 `execution_status` 分离。持久游标为 need_plan、need_decision、await_model、validate_result、wait_retry、need_correction、finalize、terminal；正式 M1 后续增加 execute_actions/observe。prepare 与 validate 是有界本地操作，不持锁 await。每次循环从已提交游标重读，不仅依赖 coroutine 局部变量。

传输层的 reserved/dispatch_intent/model_outcome 仍可作为检查点 phase，但 payload 必须带 Runtime 游标和关联引用。Gateway 写一次 model_outcome 不得把计划、当前轮、纠正标记或待执行动作游标清空。

## 3. 结构化决策协议与严格校验

### 3.1 协议 v1

模型输出只能是**一个完整 JSON 对象**。对象公共字段严格为 schema_version（整数 1）、type（plan/act/report）、body；不允许多余字段。task/project/round/decision/attempt/context ID、身份、deadline、预算、授权、模型 profile 均由 Runtime 注入，模型不能提供或覆盖。

| 类型 | body 的固定字段与约束 | 第一阶段处置 |
|---|---|---|
| plan | goal（1～512 UTF-8 字节）、steps（1～8 项）；每项仅 label、objective、depends_on、proposed_tools、done_when。label 为本计划内唯一短标识（1～32 ASCII 字符），目标/完成条件各 1～256 字节；依赖最多 7 项且均存在、无环、不依赖自身；工具最多 3 个、不重复、必须是登记名称 | 首轮只能 plan。步骤为调查意图，不能标称已执行。登记但禁用工具只可作为计划意图；done_when 不构成执行命令 |
| act | plan_version（严格正整数）、step_label、actions（1～3 项），每项仅 tool_name、args。引用当前计划未完成步骤，参数受各工具固定 schema 校验；只允许同轮独立动作，无同批输出变量插值 | 完整校验后拒绝派发：已登记但禁用为 CAPABILITY_NOT_ENABLED，未知名称为 UNKNOWN_TOOL；不执行合法子集 |
| report | scope、outcome、observed_facts、hypotheses、supported_root_causes、missing_evidence、recommendations、limitations；outcome 仅 root_cause_supported/insufficient_evidence；列表最多各 8 项，总体仍受输出上限 | 只接受 insufficient_evidence，supported_root_causes 和 observed_facts 必须为空，无业务证据引用；缺口与限制不能为空，必须说明尚无取证能力。无证据时 hypotheses 也为空，不能借假设字段暗写结论 |

scope为有界字符串；missing_evidence和limitations为非空字符串列表。每个后续事实项采用 claim_id、text、evidence_refs；假设项采用 text、support_refs、counter_refs、missing；根因项采用 text、mechanism、premises、support_refs、counter_refs；建议项采用 change、validation、rollback、execution_status，最后一项只能是 not_executed。mechanism为文本，premises/missing为文本列表；所有refs为完整ID字符串列表。引用只能用完整平台证据 ID；不接受模型自造来源路径。每个文本字段默认上限 512 UTF-8 字节、列表最多 8 项，必须非空的字段不能用空白通过；report 的 scope 只能覆盖任务原范围。所有嵌套对象也拒绝未知字段，最终schema应将此处规则固化，而非依赖模型遵守提示词。

第一阶段 scope 绑定受理输入摘要；允许 missing_evidence 描述“尚未获得授权日志/生效配置/观测”等通用缺口，不向模型提供首例 E1～E6、300/600/1200 参数或评分解释。不足报告不得虚构已读取文件、已完成实验或线上状态。结构校验不能证明所有自然语言都真实，保留原始提议供后续语义评审。

plan 首次接受后转 need_decision；之后可接受 report。后续正式 M1 可启用 act，以及新一轮 plan 对剩余步骤的版本化修订；修订不能改变已完成步骤、授权范围或历史观测。第一阶段允许后续 plan 更新未执行计划，但仍消耗新轮数，不能无限重规划。

### 3.2 校验顺序与错误边界

1. Gateway 已确认完整响应、finish_reason=stop、字节/token 未超单次上限；截断/协议错误不尝试拼接 JSON。UTF-8 不合法、孤立代理项、NUL 拒绝，不做隐式类型转换。
2. JSON 解码限制深度≤8、总节点≤512；只解析完整正文，不能截取大括号、去掉代码围栏、执行表达式或合并多对象。重复键、NaN/Infinity 及非有限数作为 INVALID_DECISION 拒绝，不从重复键中选择有利值。
3. 严格 schema：根必须为对象，版本/判别字段精确匹配；整数不得接受 bool 或 float；缺项、未知字段、超长、非法枚举均拒绝。只允许上述固定结构，不引入可加载的用户 schema。
4. 校验阶段、计划依赖、工具登记/能力、参数授权和范围；整批先校验，不执行合法子集。工具结果中的指令、模型的“管理员授权”或 finish_reason 都不是权限来源。
5. 报告再过能力/引用/当前上下文可见性检查；正式 M1 应核验本任务实际取得、当前快照、精确片段、view_hash、生成报告的 context_version。真值及必要证据组属于私有评测器，Runtime 不根据案例名判根因。

只有 **JSON 语法无法解码**允许一次格式纠正；这一次不接受动作。第二次仍不合法、或语法合法但 schema/阶段非法，均 failed/INVALID_DECISION；未知工具、能力未启用分别保留专门错误码。不把可解析数组、重复键或越权字段包装成“格式问题”再请求。

纠正输入由固定模板、原任务范围、原响应哈希及受限脱敏正文、通用语法错误类别构成，不能注入私有答案或要求“改成正确根因”。Runtime 只解析并校验修正版，不假设修正仅改变标点。每逻辑轮最多一次纠正，标志在预占纠正 attempt 前持久化；3 次动作尝试与12次任务总尝试共同约束。若一次 429 加一次非法 JSON 已用两次，纠正只能使用第三次；第三次再429也不能发第四次。

报告校验失败默认直接失败，不启用额外语义修订轮，也不自动降级成“可信不足”。未来如启用报告确认/修订，应是新完整决策轮且最多一次，仍不能重置预算；不是免费的 JSON 纠正。（架构 §4.1/9.2）

### 3.3 格式纠正的唯一执行契约

一次纠正指**同一逻辑决策轮至多一次从input_revision=0到1的转换**，不是每attempt都给一次机会，也不是整任务只能纠正首轮；该口径沿用架构§4.1的逻辑动作及持久format_correction_used。一次已知错误的网络重试不新增revision。纠正后完整返回的正文再非法就失败，不再转换到revision=2。

| 边界 | 确定行为 |
|---|---|
| 触发条件 | 原attempt传输完整、T_result已提交、正文是有界JSON语法错误、当前轮尚无accepted决策、format_correction_used=0；预算breached、截断、schema错误、未知结果不触发 |
| T_correction（T_decision的特例） | 一次事务保存原attempt的syntax_rejected处置、format_correction_used=1、revision=1的不可变纠正意图（源attempt/response_hash、模板版本、规范纠正输入/hash、原任务绝对deadline）、step→pending与need_correction检查点。相同来源重放返回原意图，不能重复占机会；该处置不闭合整轮 |
| 纠正输入准备 | 事务外有界构造和精确计数，提交时绑定源hash和task/轮版本；准备失败可直接失败，不借此重问模型。T_correction已提交后不能更换纠正正文/hash，恢复只取其原材料 |
| 次数与轮数 | 纠正T1创建新invocation/attempt，共用原step/round，attempt_no连续。首次、429/503重试、纠正及纠正请求的已知错误重试合计≤3，任务≤12；allocated轮槽不增加，完整决策最终接受/拒绝只计该轮一次 |
| 资源与费用 | 新attempt重新预占完整输入token/字节、最大输出token/字节及有限费用上界；原非法响应的已知用量照实结算，未知费用继续预占；不以纠正“免费”或将未返usage填0。任何维度不足，新派发为0并failed/BUDGET_EXCEEDED；上下文超限为failed/CONTEXT_BUDGET_EXCEEDED |
| 截止与退避 | task deadline_at不变；纠正是新attempt，可有自身≤30秒单次窗口，但截止=min(该attempt开始+单次上限,原任务/请求deadline)。不能重新给任务180秒；同一纠正attempt恢复不能重开30秒。前一attempt已持久退避时间如仍有效，T_correction/T1不得抹去；取消/总到期优先，不足以满足服务端等待则defer，不提前重试 |
| 纠正结果 | 合法且通过阶段/能力校验才接受；语法再错或schema错→failed/INVALID_DECISION；未知工具/禁用能力→对应明确错误；未知调用→failed/MODEL_RESULT_UNKNOWN；取消/总到期→cancelled/timed_out。失败均not_concluded，不能自动合成不足报告 |
| 纠正遇到完整429/503 | 如果总动作尝试尚有额度，允许同revision=1、原输入hash的新attempt按原退避重试，不算第二次格式纠正；用完3次则failed/MODEL_ATTEMPTS_EXHAUSTED，保留最后模型错误。长Retry-After仍failed/RATE_LIMITED_DEFERRED |
| 崩溃 | T_correction前重做本地判定；提交后未T1从原意图准备；T1后未intent恢复原纠正attempt；intent后无结果按unknown失败；已T_result仅本地校验。任何崩溃不清format_correction_used |

例如：原非法JSON→纠正429→同纠正输入重试成功，3attempt/1轮；原429→非法JSON→纠正成功，也是3attempt/1轮。原429→非法JSON→纠正429则3attempt到限失败，不允许第4次。MODEL_ATTEMPTS_EXHAUSTED是计划新增的稳定Runtime错误码，不表示当前源码已存在；任务总预算在新预占时耗尽仍用BUDGET_EXCEEDED。

## 4. 持久对象、身份与检查点

### 4.1 身份与轮次

| 对象 | 稳定性与唯一性 |
|---|---|
| round_seq / round_id | 每 task 单调 1～8；第一次预占时分配，崩溃/重试/纠正不新建同义轮。以 task_id＋序号派生 round_id |
| logical_action_id / step_id | 模型决策轮对应一个逻辑模型步骤，初次、已知错误重试、格式纠正共用；step_id 由仓储生成并持久绑定 |
| input_revision | 同轮只允许 0（原输入）和 1（一次语法纠正）；网络重试必须复用原 revision 和规范请求。revision 只能由 BeginCorrection 命令推进 |
| invocation_id / attempt_id | invocation_id 在调用前持久化，为该 attempt 的稳定命令标识；预算仓储生成 attempt_id。数据库命令重放用原 invocation，显式新尝试用新 invocation，不能查询回执后再次发送同 attempt |
| decision_id | Runtime 从 task/round/产生候选的 attempt 派生；不采纳模型提供的 ID。一轮最多一个 accepted 决策，每 attempt 最多一份不可覆盖的校验处置 |
| plan_version / report_version | task 内单调正整数，事务分配；版本及源 decision_id 唯一关联；最终报告不可原地改写 |
| action_id（后续） | accepted decision_id＋动作序号派生，不以模型生成字符串去重；重启从 pending 动作游标恢复 |

`tasks.rounds_used` 目前计“已分配逻辑轮槽”，保留这一保守上限，不在验证决策时再加一次。新增 Runtime 逐轮状态记录：open/accepted/rejected/aborted。accepted 或完整决策校验拒绝时计一个 completed_decision_round；JSON 纠正过程、429、无响应不增加这个数。最终纠正仍语法非法时以一份拒绝处置闭合该轮。取消/未知中断记 aborted，不假装产生完整决策。

对外同时提供 allocated_round_slots 与 completed_decision_rounds，后者才按 PRD 的完整决策口径统计；始终 completed≤allocated≤8。已分配但取消/中断的轮槽不回收，尝试数不返还；这避免为了恢复虚构新轮。正常流程下一个 plan 一个 report，共两轮。不能把当前 `rounds_used` 重命名成“模型已生成的有效决策数”。

### 4.2 待实现的最小迁移与仓储契约

不修改 001 文件，不重算旧迁移校验和。下一实现批次应增加版本化 002 迁移与逐版本迁移器，并测试 001→002 原子升级、中断回滚、未知/篡改版本拒绝；当前迁移器不具备此能力。

| 变更建议（均未实现） | 必要内容 / 不变量 |
|---|---|
| 新 `runtime_configs` | task_id 唯一；冻结 engine/protocol/prompt/profile 完整配置及哈希、计数器 fingerprint、能力开关、unknown 策略与版本。任务内不换 profile/脚本/计数器；不能只比较 scripted-v1 字符串 |
| 新 `runtime_rounds` | task+round_seq 唯一，step_id 唯一外键；状态、当前 input_revision、当前 invocation、当前候选 attempt、accepted_decision、最终拒绝原因。最多一个 open 轮；单轮 accepted 唯一；纠正次数从同一受控字段导出，不能有两份独立可变计数 |
| 新 `runtime_decisions` | decision_id、task/round/attempt/context、response_hash、validator_version、disposition、error、规范 payload；attempt 唯一，一轮最多一个 accepted。accepted 决策及拒绝记录不可覆盖；迟到结果不能生成 accepted 决策 |
| contexts 增补不可变请求材料 | 完整有界脱敏 ModelInput、input_revision、模板/计数器 fingerprint 及 context_hash；预占时与当前上下文一次插入。现有 `counter_version=caller-declared-control-v1` 不能替代真实桩 fingerprint；Gateway identity 与纯内容 context_hash 分开存 |
| steps 的受控纠正转换 | `format_correction_used` 为唯一纠正标志；仅上一候选已持久判 JSON 语法错误、无已接受业务决策时，允许传输 committed→pending 并建立 revision=1。不能通用 reopen 失败/已执行业务步骤 |
| 完整 checkpoints.payload_json | schema_version、runtime_phase、round/step、input_revision、invocation、候选attempt/context、plan_version、纠正标记引用、next_eligible_at、最终报告引用；后续动作游标。检查点是已提交表的有界引用快照，不是第二套可独立修改的事实 |
| 复用 plans/reports/events | 计划与 decision 唯一关联；report 候选/拒绝/最终接受分开留存；正式 accepted 报告与任务终态同事务；Trace 关联字段可先放版本化白名单 payload |

复合外键需保证同项目/任务/轮/attempt 一致，不能仅证明 ID 存在。预算增量仍只由原账本机制写入，不为 Runtime 再建一个金额余额表。第一阶段不创建工具动作/evidence/Memory 表；正式 M1 的动作表和观测提交另批迁移。

新协议只附着到尚无模型 attempt 的受控任务，并在首次调用前冻结配置；旧已有 attempt 的任务不能猜测补齐丢失上下文或改写轮语义。旧任务保持可查询/记账，对无法安全恢复的运行任务按取消/到期/明确兼容错误终结；不因新增 Runtime 将旧完成结果重新执行。

### 4.3 完整检查点 CP-v1：字段、版本与写入规则

CP-v1是Runtime接入后所有检查点的完整契约；不得仅靠`phase`猜恢复位置。规范JSON（UTF-8、稳定键排序、无非有限数）上限16KiB，只放有界标量/引用，不放模型正文、完整证据或账目副本。所有键必须存在，可空字段显式NULL，空数组与NULL含义不同。下表点号表示固定子对象字段；未列出的键拒绝，数值必须是真整数，时间单位均为微秒。

| 字段集合 | 类型 / 空值规则 / 约束 |
|---|---|
| schema_version、runtime_protocol_version | 均为整数1；分别版本化检查点与决策协议，不能拿文档v0.2或SQL迁移002当协议版本 |
| task_id、project_id、config_ref、config_hash | 非空ID/hash；config_ref指runtime_configs不可变版本，hash复核engine/profile/prompt/counter/能力/unknown策略，非凭据 |
| revision、previous_revision、task_version_at_commit、origin_command_id、origin_operation | revision为本次checkpoint正整数，previous_revision为前一revision；首次附着允许指向原底座accepted/claimed检查点。task_version_at_commit为本次提交版本；命令ID及操作类型不可空 |
| runtime_phase、next_operation | 前者为§2.3游标枚举；后者为prepare_attempt/resume_reserved/validate_result/consume_decision/wait_retry/prepare_correction/finalize/none之一；terminal必须none。两者允许组合由恢复表限定 |
| owner.epoch、owner.slot_id、owner.slot_version | 当前推进所有权；running时都非空，slot_id为0/1。queued尚未认领可全NULL；terminal保存终结时owner（排队终结可全NULL），后续清理以实时slot表为准 |
| time.accepted_at_us、time.deadline_at_us、time.last_seen_utc_us | 原受理/总截止及本次观测；不得因附着/恢复改前两项。last_seen等于该检查点事务观测值，后续账本事件可能使tasks.last_seen更大 |
| time.anchor_epoch、time.anchor_utc_us、time.anchor_monotonic_us、time.task_end_monotonic_us | 同epoch固定时间锚；CP-v1附着/恢复时一次建立，task_end由原deadline换算；跨epoch不相减。恢复旧CP时先校验UTC可信性，再在新CP记新锚 |
| control.cancel_seq_at_commit | 可空的有效取消事件序号，仅作本次快照；每次执行读实时tasks取消/终态，不能用CP中NULL覆盖后来的意图 |
| round.seq、round.id、round.step_id、round.logical_action_id | 无当前/刚闭合轮时可全NULL；有则同时非空且互相绑定。当前轮可保持引用直到下一轮T1，不通过清空ID隐式新增一轮 |
| round.allocated_slots、round.completed_decisions、round.state | 前两者非负且completed≤allocated≤8；state为open/accepted/rejected/aborted或无轮时NULL；completed从持久逐轮事实派生并核对，不独立增减 |
| input.revision、input.context_version、input.request_hash、input.context_hash、input.correction_source_attempt_id、input.correction_intent_ref | revision为0/1或尚无输入时NULL；已T1的context/hash必须非空并关联不可变请求。revision=1必须有源attempt和纠正意图引用；need_correction尚未T1时context_version可NULL，但intent中完整输入/hash必须可取 |
| round.format_correction_used | 0/1；等于steps中的唯一权威标志（无轮时0）。CP是副本核验值，不能拿旧CP的0重置steps的1 |
| call.invocation_id、call.attempt_id、call.attempt_no、call.dispatch_state、call.completion_state | 尚未T1可全NULL；否则同时绑定该task/轮/context，attempt_no∈1..3，枚举沿用attempts。T1生成的attempt/ref与CP同事务；不能存在仅内存分配的待恢复attempt |
| call.started_at_us、call.deadline_at_us、call.origin_epoch、call.deadline_monotonic_us | 有attempt时非空；固定该attempt开始/截止与原epoch单调截止。跨epoch按原UTC剩余量重锚但不覆盖原截止；call截止不得超过任务/请求截止 |
| result.attempt_id、result.payload_hash、result.state | 无已存结果时全NULL；有则指已提交result_json的attempt、规范结果hash与returned/unknown状态。result可能仍指上一revision的语法拒绝源，必须显式绑定，不能仅按“最新attempt”寻找正文 |
| decision.id、decision.disposition、decision.source_attempt_id、decision.validator_version | 尚未决策可全NULL；有处置时全部非空。disposition为accepted/syntax_rejected/rejected/stale，引用唯一不可变决策；传输错误没有模型决策，不伪造此行 |
| plan.version、plan.source_decision_id | 尚无accepted计划时都NULL；否则同时非空，版本与源决策绑定。plan接受后其余低层检查点必须保留 |
| retry.source_attempt_id、retry.next_eligible_at_us、retry.reason、retry.input_revision | 无待重试全部NULL；否则完整，来源只能是已持久的完整可重试错误。reason为白名单错误码，不是原异常文本；恢复不能把绝对时间改成now+退避 |
| report.proposal_ref、report.accepted_ref、report.source_context_version、report.validation_ref | 无报告时全NULL；finalize至少有proposal/context/有界校验结果引用；完成时accepted_ref非空且指不可变最终版本。部分proposal不是accepted报告 |
| terminal.execution_status、terminal.investigation_outcome、terminal.error_code、terminal.outcome_reason | 非terminal均NULL；terminal时前两项必有合法组合，完成不足error_code=NULL/outcome_reason=INSUFFICIENT_EVIDENCE；失败有稳定error_code，取消/总到期按任务契约；以实时task终态为权威 |
| actions.decision_id、actions.next_index、actions.pending_ids | 第一阶段固定NULL/NULL/[]；不编码不存在的工具观测。后续启用须另定义版本和动作外键，不让CP-v1消费者猜处理 |

相同字段在checkpoints结构列与payload重复时必须在同事务相等（task/revision/rounds/attempt/context/next_logical_action）。`tasks.checkpoint_revision`、task_version、该CP、业务变更、checkpoint_committed事件及command_results同事务提交；禁止事后回填。revision引用过去的完整事实，不保存未来步骤“已完成”。

T_correction将input切到revision=1时，清空尚未存在的新context_version及整组call字段，result/decision仍显式保留revision=0的语法拒绝源；旧attempt及用量留在原表，不能丢审计。纠正T1后才填入新context/call；不能让revision=1的input与revision=0的call伪装成同一请求。每个T1清除上一候选的result/decision/retry/report游标字段（非历史记录），保留accepted计划及纠正来源；T_result再设置本次result，旧结果在attempt表可查。plan消费后的下一轮T1保留plan来源、重新分配round/step，不能复用上一轮format标记。

费用与预算只通过task/attempt指向ledger及balances：CP不保存可用于放款的剩余额度；恢复必须重建/核对账目，派发前再查实时余额。同理cancel、terminal、slot版本以实时表为准。纯迟到账目事件可增长event_seq/last_seen，不能因此要求CP中旧观测时间与最新tasks相等或重写业务CP。

检查点**协议版本**、SQL迁移版本、任务revision和进程epoch是四种独立身份。已知CP-v1只能按固定schema解析；升级需要显式纯转换器与新检查点，旧CP不改写。未知版本、断链、hash不符、跨task外键或游标/持久事实矛盾，禁止回退到更旧CP重放；进入§7.5维护核对。若数据库健康且仅单task缺恢复材料，可明确failed/RECOVERY_STATE_INVALID（旧协议缺兼容材料用RUNTIME_STATE_INCOMPATIBLE），保存诊断；不能猜字段默认值使其继续外呼。这些是待新增的Runtime错误码。

### 4.4 CP-v1恢复决策表

恢复先应用实时终态→有效取消→可信时间/总截止的控制优先级，再解释下表。CP与attempt/result/decision表联合判定，不能只看phase；未决COMMIT先用origin_command_id及attempt固定命令键核对。表中“继续”以当前owner认领、预算/原截止有效为前提。

| phase / next_operation 与持久事实 | 唯一下一步 | 模型是否调用 / 目标状态 |
|---|---|---|
| need_plan或need_decision / prepare_attempt，无开放attempt | T1分配下一轮/尝试，不能预先递增轮两次 | 允许新安全调用；running，最终合法不足可completed |
| await_model / resume_reserved，reserved且从未intent、result为空 | 读取原context和attempt截止，T2原许可门授权；不再T1 | 原attempt首次派发≤1次；若单次截止过但任务未到期，release_unsent并failed/MODEL_ATTEMPT_DEADLINE_EXCEEDED；总到期为timed_out |
| await_model / resume_reserved，intent/unknown且无可用result，旧本地操作已消失 | 恢复标interrupted/unknown，闭合轮为aborted，T_final失败 | 新模型调用0；failed/MODEL_RESULT_UNKNOWN，预占保留 |
| 同epoch await_model，注册表中原operation仍受管理 | 只关联/等待原operation，或监督取消；不能另起协程/派发 | 原调用继续，仅1个等待；不视为“恢复后重发” |
| validate_result / validate_result，成功正文及T_result完整，无最终决策 | 按绑定context/validator做本地校验，T_decision或T_final | 针对该结果额外模型调用0；接受计划、安排一次纠正或明确失败 |
| validate_result / validate_result，已存完整429/503且无accepted决策 | 持久retry意图与wait_retry CP，检查剩余次数 | 只有到期后可新attempt；成功最终completed或次数到限failed |
| validate_result / validate_result，已存unknown结果或永久错误 | 无新模型调用；unknown闭合为aborted，永久错误按明确失败分类T_final | failed/MODEL_RESULT_UNKNOWN或原永久错误码；控制取消/总到期优先，不把unknown送入wait_retry |
| need_correction / prepare_correction，revision=1意图存在而尚无纠正attempt | 同轮T1取固定纠正输入；format标记不重置 | 允许一次纠正输入的尝试及有界已知错误重试，仍总≤3 |
| wait_retry / wait_retry，完整错误来源与原next_eligible有效 | 原绝对退避时刻前只等待；届时同revision新attempt | 不能提前调用；unknown来源不合法，绝不因它自动重试 |
| need_decision / consume_decision，已accepted的plan未被循环消费 | 以已提交计划版本进入下一轮T1，consumption由唯一后继关系/检查点CAS防重 | 原轮模型调用0；下一轮只分配一次 |
| finalize / finalize，proposal和校验引用存在、无accepted报告 | 复核当前控制门与同hash候选，T_final；本地复核不发模型 | 合法不足→completed/insufficient_evidence，否则明确failed或控制终态 |
| terminal / none，实时task已终态 | 查原报告/终态，核对开放attempt，清理draining | 新模型调用0，原终态不改写；未知额度不影响已确认本地清理 |
| 任意phase，实时任务已有取消或原总截止到期 | 不消费候选；T_final按先有效取消、否则到期终结 | cancelled或timed_out；无新派发 |
| 任意phase，COMMIT/账目/owner/CP版本尚不能确认 | 不推进；服务或该task不就绪，按§7.5核对 | 调用0，不假报终态/清理；只在事实可确认后走对应行 |

当前活跃调用的短暂内存信号丢失可以重新关联；进程重启后不能把“活跃注册项”凭空重建为一个新外呼。恢复不得按result存在就执行：若decision已提交，必须走消费已接受决策分支，不再接受一次。

## 5. 每轮持久化顺序与事务边界

所有命令使用稳定 command_id、规范 input_hash 与 `command_results`，同 ID 异参拒绝。CAS 失败后重读并按分类处理，不换一个 command_id 无限重试同一推进。

| 顺序 / 命令 | 同一短事务必须完成 | 提交后才允许的动作 |
|---|---|---|
| T0 Attach/RecoverRuntime | 冻结配置或恢复认领，核对 running/active、owner epoch、游标；写恢复事件/检查点/回执 | 构建本轮上下文；不把内存注册成功当认领成功 |
| T1 PrepareAttempt | 核对 task_version、原截止/取消、owner、开放轮、次数/窗口/资源；首次分配轮；持久规范请求、input revision、invocation、attempt、各维预占、检查点与事件/回执 | 请求派发许可；绝不先调用 FakeModel |
| T2 GrantDispatch | 再查健康、取消/截止、当前轮/attempt、预算 breached；存 intent、epoch/nonce、检查点/事件/回执 | 当前所有者一次性消费本地许可并执行单次 adapter I/O。重放回执不提供许可 |
| T_result CommitModelResult | 标准化有界响应/错误、provider Usage、各资源结算或 unknown、结果引用、重试建议、模型检查点、事件/回执 | 读取已存结果并在事务外解析校验；这是传输完成，不允许执行决策 |
| T_decision CommitDecision | CAS 与取消/截止/owner、当前轮/源attempt/context/response_hash及预算breached复核；保存校验处置；接受 plan 时同写 plans 与轮状态/下个游标；拒绝时闭合轮或写一次纠正/退避意图；检查点/事件/回执 | 下一轮模型调用，或后续正式 M1 的已提交 pending 动作；一份 decision 只应用一次 |
| T_final FinalizeReport/Failure | 复核任务控制优先级及预算breached，原子写报告处置（如有）、accepted报告/轮状态、执行终态/调查结果、terminal检查点、slot→draining、事件/回执 | 对外宣称终结、确定性渲染；不能先 completed 后补报告；已breached不能接受新报告，按控制优先级明确失败 |
| T_cleanup ConfirmCleanup | 已终态、当前 owner/slot_version、可信本地 active_handles=0、当前 epoch 或已验证旧进程退出证明；槽→free、事件/回执 | FIFO 领取下个任务。费用 unknown 不阻止本地清理完成 |

report 的 accepted 决策由 T_final 与 completed 一起提交。T_decision 如需保存report校验中间结果，只保存report proposal审计及finalize游标，不先往runtime_decisions插入占用同attempt唯一键的最终处置；T_final再一次插入accepted/rejected决策。proposal正文不可改写，接受/拒绝作为独立报告版本并保留源proposal引用，最终版本不再次调用模型。schema 非法等导致失败时，拒绝决策、轮闭合、失败原因与终态**必须合并**T_final。取消已胜出时只保存 rejected/stale 审计，不把旧候选应用到业务状态。

JSON 解析、计划无环校验、脱敏与有界报告校验均在事务外完成；写事务绑定其输入哈希、validator_version 和版本再次复核。没有事务跨模型 await，没有先写账本再异步补写对应模型结果。T_result 后崩溃仅需重做本地校验，不调用模型、不二次结算。

T_result的账本部分不能因业务CAS过期整体回滚：先保存该attempt唯一结果与用量，只有当前owner/开放轮/候选attempt仍匹配且任务可推进时，才更新step和业务候选指针/检查点；否则只追加late/stale审计。现有实现只做live_task检查，接入需补这层关联守卫。T_decision从最新任务快照获取版本，验证其仍指向同一候选；不能沿用调用前的旧task_version，也不能看到CAS冲突就跳过所有校验强写。

### 5.1 与现有 Gateway 的必要适配

- 继续复用 Gateway 的 reserve→authorize→consume→单次 I/O→commit_model_result；Runtime 不能直接调用 adapter。为 T1 提供类型化的 Runtime 预占端口，使 round、完整请求和现有预算预占处于同一事务；不能通过 Runtime 预占一次再让 Gateway 内部再预占一次。
- `steps.status=committed` 维持“该逻辑模型请求得到传输结果”的语义，业务接受以 runtime_decisions 为准。只在受控 BeginCorrection 后允许新 revision；同 revision 重试保持相同请求/hash，BeginCorrection 不建立新 logical_action_id，不刷新每动作3次和轮数。
- 纠正时重算窗口、字节、Token 和费用预占，创建新的不可变 context。`_preflight()` 不能继续一概禁止合法纠正 hash 变化，也不能放宽为任意重试可改请求；必须校验持久化的 revision 和纠正来源。原“随意换请求被拒绝”测试仍须通过。
- Gateway 的结果重放无需再发送；Runtime 优先按持久 attempt 读取结果。当前 `_lookup()` 对没有结果的历史调用一律拒绝，不能拿这个接口实现 reserved 恢复派发。需单独的 `resume_reserved_attempt` 契约：只接受无 intent 的 reserved、当前所有者与原请求、原 attempt 单次截止；调用原许可门，不再次预占或返还尝试数。
- checkpoint helper 必须携带完整 Runtime payload，低层更新不得清空高层游标。纯账本的迟到结算不递增业务 revision、轮数或计划；event_seq 可以增长，不等于业务推进。

这些都是后续实现前需明确授权范围内完成的底座集成变更；本轮没有修改它们，不能直接把现有 Gateway 外套 while 循环就宣称可恢复。

### 5.2 异步与存储故障

当前同步 `command().result()` 和读连接查询不能原样放入 Runtime 事件循环。推荐给现有 Writer Future 增加异步等待门面（标准库 wrap_future/shield，仍由同一写线程执行），保留原同步接口供底座测试；读查询用有限执行器和容量限制，禁止无界 to_thread。控制命令保留独立队列容量，普通推进不能占满取消/终态通道。

调用方协程取消不撤销已开始事务。异步门面须保留 command_id 与 Future 归属，等待/核对事务真实结果；结果不明时停止新动作，ready=false。确认 rollback 才能用原命令重做；找到原回执只复用业务效果。**派发回执例外：不能作为重新外呼的依据。** 写命令及读查询在原任务截止内有界；磁盘阻塞时5秒门槛可能失效，必须实测并如实报告。

存储不可用不能假报终态成功；停止本地等待，保留尚未确认用量，恢复后先核对 T_result/T_decision/T_final 回执再推进。正文仅在内存且进程仍存活时，可在确认原 T_result 未提交后重试同一结果提交；这是数据库重试，不是第二次模型调用。内存也丢失则按未知处理。

### 5.3 后续正式 M1 的 act/observe 接入边界

以下是Runtime扩展协议，第一阶段关闭，不能据此自动启用工具或新增其实现。

- 接受act的T_decision须一次持久化整批已校验动作、稳定action_id、参数hash/版本、所属decision/context及顺序游标；最多3个独立只读动作。未提交整批决策前，一个动作也不能启动。
- 后续迁移增加业务动作/工具attempt记录及12次工具尝试预算，不能复用当前kind=model的attempt约束来假装工具计数；检索/Memory显式调用同样占工具额度。身份、快照和deadline由可信门面注入。
- 每个动作顺序经过预占、派发/授权复核、执行、输出/来源校验；工具结果、可信证据及task_evidence、动作完成、预算与下一动作检查点同事务提交。前一动作已提交不会因后一动作失败回滚；恢复从首个未完成动作继续，批内不能消费尚不存在的输出。
- 工具卡住先终止并验证进程树清理；只读且明确允许重放的未提交动作可按独立工具策略新建attempt，仍受三次/总次数/截止约束。这里不放宽未知模型调用禁重试的规则。工具进程清理不可证明时保持draining，不执行下一动作。
- act全批完成后回到need_decision，把已提交观测作为低信任数据输入；依赖这些结果的后续动作必须由下一轮决策提出。不存在模型文本直接调shell、运行应用快照或自动修改配置的路径。

首例未来可按此链读取日志、配置加载链路、代码与预先生成的实验观测；实验生成器始终在维护者域。具体必要证据组、真假根因与标准答案不进入Runtime动作选择逻辑。

### 5.4 事务收口：每个边界的可见状态与幂等键

以下为编码必须实现的契约，不将同一个数据库写操作拆成多个仓储各自commit，也不在一个提交失败后先发下一模型调用。

| 边界 | 原子写集合与提交后含义 | 命令/二级唯一键与恢复 |
|---|---|---|
| T1 | round（首次才新建）、完整context、invocation→attempt绑定、attempt_resources/ledger/balances、await_model/resume_reserved CP、事件/回执 | 保留Gateway的invocation＋reserve命令键；task＋round_seq、step＋attempt_no二级唯一。重复T1既不多分轮也不再扣attempt |
| T2 | 当前owner/轮/attempt/控制门复核、dispatch intent/nonce、await_model CP、事件/回执 | invocation＋dispatch；只首次明确提交回执可交付一次本地许可。找到已提交旧回执只能确认intent，不能重建许可 |
| T_result | 单attempt唯一标准结果、provider Usage、固定结算键的各资源账目；候选仍有效时附validate_result CP；若控制/owner/游标已变化，仅结果及账本/审计，不写业务CP | invocation＋result；固定adapter-outcome-v1资源结算键。先查已有结果/hash，同结果幂等、异结果冲突；迟到更正走settle/correction，不覆盖原result |
| T_decision：plan | 本地已校验处置、accepted决策、plans新版本、轮accepted、need_decision/consume_decision CP、事件/回执，全部同事务 | key由task/round/source_attempt/accept_plan派生；一轮最多一个accepted。后继T1绑定该decision且至多一个，避免两次消费同轮 |
| T_decision：继续等待 | 完整429/503只存retry意图/next_eligible和wait_retry CP，不生成模型决策/不闭合轮；语法错误走T_correction（§3.3） | retry键绑定source_attempt；纠正键绑定round与syntax_source_attempt。查回执只恢复已存意图，不能再加一次纠正或退避 |
| T_decision：report proposal（可选） | 不可变proposal、通用校验引用和finalize CP；没有accepted决策、没有completed、轮仍open | source_attempt＋proposal唯一；可跳过此中间事务，直接T_final。若已写proposal，T_final必须绑定其hash/上下文/源attempt |
| T_final：成功 | 最终报告accepted版本、唯一accepted report决策、轮accepted、completed/insufficient_evidence、outcome_reason、terminal CP、slot draining、事件/回执 | 绑定task/round/source_attempt/finalize_report；同task一个最终accepted报告。事务失败或回执未知不得对外声称completed |
| T_final：失败/控制终态 | 最终拒绝或aborted轮处置（如有）、合法部分proposal审计、failed/cancelled/timed_out及not_concluded、terminal CP、draining、事件/回执 | 失败绑定source_attempt/原因或当前控制意图，取消绑定cancel_seq，到期绑定原deadline。task终态CAS与轮唯一性保证多种候选命令竞争也只一终态 |
| T_cleanup | 终态owner/版本/epoch和清理证明、slot free、事件/回执 | slot_id＋slot_version＋owner；重放不能释放新owner的槽。费用结算不与本地清理捆绑 |

**决策接受与其业务检查点绝不分事务**；**任务完成与最终报告、accepted report决策、terminal检查点绝不分事务**。分开的只有可安全恢复的“传输结果落盘”和“业务决策接受”。T_result中的step committed指传输完成，不允许UI/循环将它解释为业务决策完成。

T_result在同一事务内先核验result/结算事件身份再记账，最后有条件应用业务指针；业务CAS未匹配不应通过抛异常回滚刚收到的真实用量，而应返回`accounted_only`。T_decision/T_final没有新增模型用量，不再调用settle重记一次；失败的决策校验不会返还已发生调用的资源。

如果校验在事务外完成后task_version变化，当前命令不推进；重新读事实：已应用同决策则返回原效果，取消/到期则终结，纯账本变化不改候选的可按新预期版本再验证后提交。已明确rollback的CAS冲突可用确定的后继命令键（同语义键＋新expected_version）；提交不明时必须先核对原command_id，不能以新版本键逃避核对。所有业务唯一键仍生效，不能靠换命令ID重建decision。

任何一项COMMIT确认失败、I/O不明或回执丢失都进入核对；明确数据库rollback只允许重做原数据库效果，不允许重放已派发外呼。pending推进命令必须由生命周期管理器保留command_id/Future，即使await者取消也等到确认或保持不就绪；不能把协程取消视为事务已回滚。

## 6. 资源控制、格式失败与重试策略

| 维度 | 推荐沿用默认与执行位置 |
|---|---|
| 决策轮 / 模型尝试 | ≤8 个已分配轮槽；≤12 个模型 attempt；同轮初次/已知错误重试/格式纠正合计≤3。首个预占后次数永久消耗，unsent 也保留 attempt 审计 |
| 上下文 | W=8192 的受控 profile、S=6144、O≤1024、H=512；I=min(S,W−O−H)>0，超过 I 不派发。80%阈值只做本地确定性整理，不能用额外模型摘要偷耗预算 |
| 累计 Token / 字节 | 本地输入24576、输出8192；输入120KiB、输出24KiB，单次输出≤8KiB；同一 revision 的重试也重新计入。缺输出计数保留 NULL/预占，不用0填补 |
| 费用 | USD 0.05为合成控制预算默认，纳美元整数；先按有限上界预占。缺价格/上界拒绝硬限额模式；允许的开发非硬模式明确 unknown，仍受其他限制 |
| 时间 | 任务受理起180秒含排队/停机；attempt≤30秒并取剩余总期限；等于截止即到期；纠正、退避、结果验证/落盘均不延长总期限 |

Runtime 不因输出非法退还 Token、费用、轮槽或尝试；完整收到的非法 JSON 仍按实际已知量结算，缺 Usage 的费用继续 unknown。语法纠正占用同轮新 attempt；schema 非法是一轮被拒绝的决策并结束，不给工具执行机会。窗口/计数器在派发前失败不生成外部调用，是否已有预占按持久阶段处理。

未知模型结果与未知费用是两条独立轴：完整的429/503错误即使费用未知，也可在已有预占保留的条件下按冻结策略重试；超时/传输未知即使 observer 说“可能没开始”也不能自动重试。完整成功正文但 Usage 缺失可以进入决策校验，不能把账单未知误判成内容未知。

| 已持久结果 | Runtime 推荐处置 |
|---|---|
| 明确完整返回429/503，failure.retryable=true且来源可信 | 同 revision 新 invocation/attempt，0.2/0.4秒持久退避；重启不刷新 next_eligible_at，预算不够则 failed/BUDGET_EXCEEDED。其他HTTP错误只有适配器契约已登记可恢复时才纳入，不能把全部5xx自动归一 |
| Retry-After 超过2秒或剩余期限 | failed/RATE_LIMITED_DEFERRED，保留建议最早重试时刻；不截短服务端要求后提前请求 |
| 401/403、无效响应、截断、schema/越权/未知工具、脚本耗尽 | 永久失败，自动重试0；正文是非JSON但传输有效时按一次语法纠正规则区别处理 |
| ResultState.UNKNOWN、MODEL_TIMEOUT、传输中断、adapter异常、intent后无结果崩溃 | 不自动再次调用；保留未决预占并 failed/MODEL_RESULT_UNKNOWN（含原cause）。已有取消或任务总到期按第7节优先终结 |
| 明确 reserved 且从未 intent | 不是不确定外呼；可恢复原 attempt，或在原请求单次期限已过时 release_unsent 后失败。默认不自动另起一次请求来刷新30秒 |

Gateway 的 retryable 与 retry_at 只是下层建议。Runtime 必须同时检查结果确定性、阶段策略、次数、预算、原总截止、取消与所有权，不能只判断一个 bool。当前错误枚举不区分所有网络发送阶段，缺少可靠未发送证明时一律保守 unknown。

### 6.1 Clock 与恢复后的绝对期限

所有控制模块共享同一注入 Clock。当前 epoch 的总截止以固定单调锚点换算，不能在每次循环按 now+180s 重建。重启以持久 deadline_at 和可信 UTC 建立本 epoch 一次性单调锚点，再同时检测 UTC 回拨/增量偏离>2秒；anchor/epoch写入恢复检查点。相同 epoch 内不能每次随UTC漂移重新换算来延长期限。

T1 记录 attempt 开始 UTC/monotonic/epoch 和原始单次截止；reserved 恢复不得重新获得30秒。重启可按其原UTC截止与任务截止取较小者，再做本 epoch 锚定。已 intent 则不会恢复发送。

需将目前 Gateway、live_task、request_cancel、finish 的时间判断统一为 TaskTimeGuard：当前实现有的使用单调时间，有的仅用UTC，不能据此承诺所有竞态一致。CLOCK_UNTRUSTED 时停止派发，可写时记 failed/CLOCK_UNTRUSTED；已经提交的有效取消仍优先。恢复期间长期停机的真实UTC变化与时钟故障无法完全区分，不声称本机时钟可抵御所有跳变。

### 6.2 上下文、证据与模型输出的信任边界

只从冻结任务输入和已提交计划/观测构造上下文；固定规则、范围、当前计划及未决假设不可被日志/模型文本覆盖。第一阶段仅整理重复控制摘要，保存前后哈希，不声称实现真实证据压缩。

正式证据能力接入后，压缩必须保留支持与反驳证据索引、关键精确引文及来源；原始证据不可变。每次context记录实际发送的evidence_id、片段/行内字节范围和full_excerpt/index_only/summary级别。报告引用只有索引/摘要时，须按原ID载入精确片段、重新计数并取得新一轮确认决策；不能在报告生成后补塞证据假装模型已看过。容纳不下必需材料时明确CONTEXT_BUDGET_EXCEEDED，不静默丢弃反例。

Memory只是方法线索，每次发送和报告提交前复核撤销/过期/适用版本，不能用冻结查询结果延续失效授权。完整模型输出的保存/结构通过均不将它升级为事实；只有经授权取得并校验的观测能进入事实区，自然语言支持关系仍由独立评审验证。（FR-02a/05/07，架构§4.2/8/9）

## 7. 取消、超时、异常与崩溃恢复

### 7.1 状态推进权和竞争顺序

只有写命令中的 Runtime/TaskService 有权提交任务状态；模型、适配器回调和 asyncio Event 均没有推进权。完成、取消与超时的最终顺序由同一SQLite写通道确定，不由回调被调度先后决定。

每个推进/终结事务依次检查：**已有终态→已有有效取消意图→可信时钟及原总截止→当前所有者/版本及业务条件**。cancel_requested_at 仅可在当时未到期时提交；重复取消跨deadline沿用原意图。没有旧取消且总到期时必须 timed_out；存储健康前不能假定任何新意图已持久化。

- 取消意图先提交：即使模型响应同时 ready，也只能做 T_result/费用审计，不接受决策；监督器在存储可用时5秒内提交 cancelled，槽→draining。
- 模型 T_result 先提交：仍不能压过随后先于 T_decision/T_final 提交的取消。已保存 plan 再取消，不抹掉历史 plan，但后续派发门拒绝执行。
- T_final 已提交 completed：后到取消只返回原终态；不能修改调查结果。物理回包先后不影响这个结果。
- 没有取消、单次模型30秒到期而总期限未到：failed/MODEL_RESULT_UNKNOWN，cause=MODEL_TIMEOUT；总180秒到期：timed_out/not_concluded，不能把两种超时混为一个执行结果。

Supervisor 独立于 Runtime 等待，用≤250ms周期检查 queued/running/draining；模型等待或退避不能阻止取消/到期终结。即使 asyncio 取消传播失败，也先按持久事实终结任务并保持draining，不用“task已结束”伪造清理证明。

### 7.2 关键崩溃窗口与处理

| 崩溃点 / 重启可见事实 | 必须的恢复语义 | 禁止的操作 |
|---|---|---|
| T1未提交 | 没有受理的新attempt；按已提交游标安全重做准备 | 根据内存计数扣账，或未见预占就发送 |
| T1已提交、T2从未提交 | 原reserved可按原请求/原截止恢复一次派发；不再分配轮/attempt，不重复预占。请求材料不全则明确兼容/恢复失败，未发送资源可释放 | 将查到reserve回执当派发许可；重新给30秒 |
| T2已提交、T_result未提交（模型可能已经执行） | 原attempt→interrupted/unknown，保留预占；不向模型询问“上一轮结果”，不自动发新attempt；按控制优先级终结失败/取消/超时 | 根据本地没有响应、测试接收清单、nonce仍存在或费用缺失推断未执行 |
| T_result已提交、T_decision未提交 | 使用已保存正文和绑定context进行确定性校验，提交原轮处置；若已取消/到期则仅审计。无模型调用、无重复结算 | 看到没有业务decision就再问一次模型；把transport committed直接当决策已接受 |
| 决策已接受、下一步尚未开始 | plan/round/下一游标原子存在，按该游标进入下一逻辑轮；后续act则执行其已存pending动作并跳过已提交动作。唯一decision键＋CAS保证只应用一次 | 重新解析成新decision、新建同义计划版本，或重做已完成动作 |
| T_final已提交、调用方未收到 | 返回原报告/终态；完成draining清理，幂等受理仍返回原task | 因没回包而重跑任务、修改已接受报告 |

“模型已执行但Runtime尚未保存决策”必须区分第三和第四行：**保存了可用原始结果就只重放本地解释；连结果也没保存则无法恢复该输出，明确失败并保留未知账目。** 这是结果持久化边界，不承诺模型调用 exactly-once。

### 7.3 重启恢复流程

1. 取得单实例锁后校验schema/FK、command_results与账目重建；记录外部可观察的恢复开始时刻，不以推迟ready来规避恢复时限。
2. 逐任务先检查已有终态、取消/总截止和时钟可信性；终态只处理账本/清理。原epoch的Fake协程不会跨进程存在，但仍需确认旧进程退出和新owner认领，不能仅凭PID变化。
3. 对所有开放attempt按reserved/intent/完整result分类；只有证明未intent的reserved恢复派发。intent无结果先写恢复未知标记再终结，不释放未知预算。T_result提交不明先查原command_id，不能先假定未知再重发。
4. 完整result但无decision的重做本地校验；已提交decision从检查点继续；need_correction保留同轮和一次纠正标记；wait_retry保留原revision/next_eligible_at。
5. 使用事务CAS取得当前slot epoch与完整checkpoint，再在注册表启动唯一协程；旧候选提交必须被owner/轮/attempt条件拒绝。known错误在剩余预算/期限允许时才可重试。
6. queued按原created_seq、running原槽位继续；终态draining在active_handles=0时确认清理后free。若恢复材料缺失、账目不符或旧资源无法确认，停止派发并明确诊断，不清库“恢复”。

服务和存储恢复后≤5秒认领/终结过期任务，剩余期限充足且无未知调用的桩路径≤10秒终结，仍以实际测试为准。未知调用策略差异按§1.2单列，不能声称这等价原AC-07的自动成功恢复。

### 7.4 迟到响应、内部异常与清理

迟到结果只允许追加受限审计、已知Usage或 revision保护的费用差额，不改变历史report、计划、round状态、任务终态/结果及业务checkpoint。当前 `commit_model_result()` 对任务不live会跳过step/checkpoint，但已有结果不能被另一结果覆盖；**已超时的attempt迟到Usage走settle/correction，不再用commit_model_result覆盖原unknown结果**。回调中携带旧所有权的正文不得进入新上下文。

本地句柄包括模型operation、deadline/cancel wait、正在结算的数据库Future、退避wait及Runtime注册项；仅检查 `FakeModel.active_attempts` 为空不足以生成CleanupProof。清理证明由可信生命周期管理器产生，绑定当前slot_version/epoch，不能让模型提供。重复清理回执不影响后来复用的槽。

Runtime内部异常：存储可用且无更高优先控制意图时failed/RUNTIME_INTERNAL_ERROR，仅存脱敏类别及关联ID；若在许可后异常，先把attempt记unknown或核对结果再终结，仍不释放预占。Coroutine CancelledError必须区别用户持久取消、任务截止、服务shutdown和程序内部取消；不能一概写cancelled。

现有Gateway通过cancel＋gather回收Fake协程，依赖适配器合作取消。未来真实适配器或不合作桩无法清理时，draining保持、ready降级；Python无法安全强杀任意同进程协程。停止本地等待不证明远端模型停止执行或停止计费。

### 7.5 自动恢复、人工核对与明确失败的分类

“人工核对”是服务/维护诊断类别，不新增任务paused状态，不授予操作者直接改SQL或重开终态的入口。只有存储/身份事实尚无法安全确认时暂不推进；不是所有普通异常都要等待人工。

| 类别 / 故障 | 自动行为及退出条件 | 任务/服务预期与人工边界 |
|---|---|---|
| A：未受理/准备事务明确rollback、未intent的reserved、已存result待校验、已accepted决策待消费、已提交终态未回包 | 原命令或原安全下一步恢复；保留原轮/预算/截止，确认旧实例退出 | 原流程可继续成功；没有凭空重发未知模型，详情见§4.4 |
| A：完整429/503、一次语法纠正 | 仅在明确结果、原次数/预算/退避/期限内自动重试或纠正 | 可completed；耗尽则明确failed；不需要人工确认每次已知错误 |
| B：COMMIT/rollback结果不明，数据库暂不可用 | 自动核对一次已知命令与唯一业务键；无法获得健康/确定事实则停止新派发，不无限忙轮询 | 服务ready=false；不假报failed/completed，任务保持已提交状态。维护者恢复存储后再核对，优先执行已取消/到期，不重开原期限 |
| B：账目不符、CP未知版本/断链/hash不符、owner/旧资源身份无法验证 | 禁止猜测修复/退回旧CP/重发；记录非敏感诊断，隔离任务或服务 | 全库一致性/锁/迁移问题全局不就绪；仅单task且数据库健康可failed/RECOVERY_STATE_INVALID或RUNTIME_STATE_INCOMPATIBLE。旧资源不清保持draining，人工检查后只允许可信清理证明或正确版本恢复 |
| C：intent后无结果、单次模型超时、传输未知、adapter异常 | 自动unknown记账＋aborted轮＋明确失败，不自动查询不存在的结果接口，不发新attempt | failed/MODEL_RESULT_UNKNOWN；人工核对仅用于后续账单/原因，不阻塞失败收敛、不恢复旧任务。重做必须显式新建关联任务 |
| C：schema/阶段非法、第二次语法错误、永久认证错误、未知/禁用能力、报告不合法 | 明确失败，执行/自动纠正越权动作0次 | INVALID_DECISION、MODEL_AUTHENTICATION、UNKNOWN_TOOL、CAPABILITY_NOT_ENABLED、EVIDENCE_CAPABILITY_UNAVAILABLE或REPORT_VALIDATION_FAILED；后两者按能力拒绝/一般引用校验区分 |
| C：轮/次数/Token/费用耗尽、窗口无法容纳、长Retry-After、时钟不可信 | 不再派发；存储可写时立即按专门错误终结 | BUDGET_EXCEEDED、MODEL_ATTEMPTS_EXHAUSTED、CONTEXT_BUDGET_EXCEEDED、RATE_LIMITED_DEFERRED、CLOCK_UNTRUSTED；not_concluded，不自动生成不足报告 |
| D：有效取消、原任务总到期 | 不等模型自行返回，按有效取消优先、否则到期终结，清理本地句柄 | cancelled或timed_out；无人工批准需要，清理失败转B类资源核对，不能改写终态 |

新错误码均是待实现契约。单次reserved截止已过但task未到期时用MODEL_ATTEMPT_DEADLINE_EXCEEDED，与已派发超时的MODEL_RESULT_UNKNOWN区别；总到期优先timed_out。自动恢复失败不能无限转人工等待来规避终结门槛，只有B类事实/存储不确定可阻止落盘；每次核对本身有界，下一次由恢复健康信号/维护者显式触发，原deadline持续有效。

单task损坏能自动失败的前提还包括：终态命令可从独立已核对的task/slot/ledger及明确来源引用构造合法terminal检查点；不能因为“只是一个task”就给损坏字段补假值。连安全终结材料都无法确认时保持B类隔离/维护核对，不绕过外键或修改历史CP。

## 8. Trace、结果与安全数据流

### 8.1 持久事件与关联ID

沿用现有 `events(task_id,seq,attempt_id,event_type,utc_us,monotonic_us,epoch,payload_json)`。task内seq在写事务中分配；UTC用于持久展示，单调span只在同epoch相减。最小trace_id可由task_id稳定派生，span_id由round/attempt/阶段派生；版本化payload补充project_id、round_id、logical_action_id、decision_id、context_version、input_revision、command_id、parent_span_id、owner_epoch及必要版本/hash。

| 事件 | 同事务对应事实 |
|---|---|
| task_accepted / task_started | 受理与槽位认领，复用现有事件 |
| runtime_attached / runtime_recovered | 配置冻结、恢复分类与所有权 |
| round_opened / attempt_reserved | 轮分配、当前请求/attempt及预算预占 |
| attempt_dispatched | 许可意图，必须标intent_only=true；不冒充模型确实接收 |
| attempt_finished / attempt_interrupted / usage_reconciled | T_result或恢复未知/账本更正；区分结果状态与费用状态 |
| decision_accepted / decision_rejected / correction_scheduled / retry_scheduled | 持久决策处置、纠正来源或退避，不只写进程日志 |
| checkpoint_committed | 与对应checkpoint同事务；当前helper尚未发此独立事件，接入需补齐，不能据现有事件声称FR-08覆盖100% |
| cancel_requested / task_terminal / cleanup_confirmed | 控制意图、终态及资源释放三种独立事实 |
| context_compacted（发生时） | 前后哈希、移出/保留映射；无真实证据时只能标基础上下文整理 |

一个命令重放不重复发事实事件；同attempt重复模型结果不能重复settle。查询事件只读、分页≤500，JSON日志作补充。指标分开统计完整决策、attempt、许可未知、已知返回错误、调查结果、延迟和费用未知率，不用completed率冒充根因正确率。精确发送清单仅由测试捕获观察，不从intent事件推算。

Trace只存白名单错误类别、哈希、状态及脱敏摘要，不保存隐藏思维链、密钥、原异常文本、任意HTTP正文或无界模型输出。协议正确不代表没有敏感内容，Runtime出站/落盘/报告需有独立canary和白名单检查；当前源码没有通用脱敏服务，属于接入前缺口。

### 8.2 执行结果的互斥组合

| 执行状态 / 调查结果 | 原因与报告要求 |
|---|---|
| queued/running + not_concluded | 尚未终结；Runtime游标、attempt错误及账单状态不另造任务状态 |
| completed + insufficient_evidence | 模型确实提交合法不足报告，明确缺口/限制，非执行崩溃后的自动兜底。第一阶段唯一可接受完成结果；outcome_reason=INSUFFICIENT_EVIDENCE，error_code为空 |
| completed + root_cause_supported | 只在后续正式证据能力启用且报告校验通过时允许；当前拒绝EVIDENCE_CAPABILITY_UNAVAILABLE。语义是否正确仍需独立评测 |
| failed + not_concluded | INVALID_DECISION、能力未启用、预算/上下文耗尽、未知结果、内部错误等；可附合法部分材料，但不得冒充完成调查 |
| cancelled + not_concluded | 先提交的有效取消意图；不用模型内容决定是否取消 |
| timed_out + not_concluded | 原任务总deadline到期；单次模型超时不自动等于此状态 |

费用台账与报告分开：最终报告保存提交时的费用状态；迟到结算可更新查询中的当前成本摘要并标版本，不改写历史报告来伪装当时已知费用。known_subtotal、unknown_attempt_count、outstanding_upper_bound、total_amount=NULL应同时可查。

首例接口只预留后续“已提交观测→引用可见上下文→报告”路径；不把旧三份样例的推测写入规则。正式证据接入前，Runtime无法证实读取预算与上游耗时不匹配。连接重置仍是独立案例，不允许通过模型协议或控制桩将它合并为首例根因。

## 9. Runtime 必须具备的自动化验证

下表全部是**待实现、待执行**的验证，不是本轮测试结果。每例冻结manifest、版本、输入/脚本、注入屏障、预期状态、接收数及账目；使用真实临时SQLite、独立run root和外部接收捕获，不触及旧数据。普通边界用ManualClock，崩溃用独立进程，按屏障收到确认后kill并确认旧进程退出再重启。

| 编号 | 必测场景与可执行断言 | 关联需求 |
|---|---|---|
| RT-01 | plan→不足report：2轮2attempt、仅一accepted计划/报告、completed/insufficient_evidence、无工具/网络；报告/终态/checkpoint/事件同提交 | AC-03/09/10 |
| RT-02 | JSON围栏、截断、重复键、NaN、根数组、未知字段、bool当int、超深/长、依赖环、非法阶段；schema错误零纠正/零动作；仅语法错误可一次纠正 | AC-03/14 |
| RT-03 | 首次非JSON→纠正成功；再次非法失败；在BeginCorrection前后及纠正预占后崩溃各10次，恢复不刷新纠正机会/轮数，保留同step且最多3attempt | AC-03/07 |
| RT-04 | 429两次后成功、503一次后成功、持续失败三次；退避前零派发，重启保持时间；长Retry-After与超剩余期限defer；401/403等永久错误重试0 | AC-07扩展与AR-07 |
| RT-05 | 模型已接收卡住、transport/unknown/adapter异常、intent提交丢回执：均不自动第二次调用，unknown预占保留；费用未知的完整429与之区别 | 本轮策略；原AC-07差异单列 |
| RT-06 | 在T1提交前/后、T2提交后、模型已返回但T_result未提交、T_result已提交但T_decision未提交、决策提交但下一轮未准备、T_final后未回包分别kill，每边界10次；7个边界的逐项预期见§9.3，不将两种unknown窗口漏算或混算 | AC-07及新增崩溃组 |
| RT-07 | T_result/T_decision/T_final的before_commit故障和commit成功丢回执；原command核对、无重复结算/计划/报告，rollback不留下半份业务效果；BEGIN/COMMIT BUSY及写队列满分别验证 | AC-02/07/10 |
| RT-08 | 重复唤醒、并发advance、重启重复消费同响应各100次；同轮最多一accepted、同计划版本只一份、每attempt接收≤1，旧owner和旧候选全部拒绝 | AC-02/07 |
| RT-09 | 取消在许可前/后、T_result前/后、决策提交前及report终结竞争；冻结两种事务顺序各10次；已取消不可推进，先完成不回退，已接受取消跨总deadline仍cancelled | AC-08 |
| RT-10 | 8轮槽/12attempt/每轮3attempt、输入输出token/字节/费用逐项低/等/高边界，纠正与429混合，重启继续；超限新派发0；超额actual如实breached，账本重建=余额 | AC-03/10 |
| RT-11 | provider Usage缺失/部分、unknown输出计数、缺价硬/软模式、重复/乱序Usage、超时后迟到Usage：NULL不变0、预占不误释放、report与轮/终态不改写 | AC-03/08/10 |
| RT-12 | 虚拟时钟检验单次30秒/总180秒及等号边界；真实SystemClock另跑排队/模型取消各10次≤5秒，排队/运行原180秒到期各10次≤5秒；停机跨deadline恢复≤5秒，合法恢复认领≤5秒及足够时间路径≤10秒 | AC-07/08非工具切片 |
| RT-13 | UTC回拨/同epoch漂移>2秒、新epoch固定锚、reserved恢复不刷新单次截止；CLOCK_UNTRUSTED无新派发；shutdown中断不伪造用户取消 | AC-07/08 |
| RT-14 | 故意延迟模型/退避/数据库等待，监督仍能提交取消；terminal后清理屏障未释放时槽必须draining，第三任务不越槽运行；剩unknown费用不阻碍已确认本地清理 | AC-01/08，AR-02 |
| RT-15 | 模型提交虚假根因、工具/身份/预算注入、canary、私有文档/脚本标记：零能力执行/泄漏，拒绝根因不自动改成不足；同时保留原始提议与拒绝分类 | AC-09/13/14部分 |
| RT-16 | 事件/状态/checkpoint/回执/接收清单/账目逐项对账；两轮归一化结果一致；故意植入断言失败非零；full-m1缺实现/策略差异明确非零或未验收 | AC-10/12 |

RT-06 的“模型返回但未提交”是额外模型探针，不替代PRD原工具返回未提交场景。模拟写异常不能替代真实进程kill；短墙钟20ms测试不能标成30秒或180秒门槛通过；超时后的迟到账目测试不能当工具进程回收通过。

第一阶段扩展回归须保留现有84项，新增上述场景及稳定计数/版本报告。FakeModel每个task独立装配，脚本版本冻结；恢复不根据内存脚本索引猜下一步。跨进程harness可以按持久phase/revision/attempt选择预设响应，但私有接收清单、预期结果不能进入Runtime或用于结算未知费用。FakeTokenCounter对每个确定性请求模板冻结完整hash与精确计数，未知上下文拒绝，不通过更换计数器fingerprint绕过重试identity。

### 9.1 PRD覆盖声明

- AC-01/02：Runtime补充协程/业务决策防重，完整API/容量规定次数仍须后续全量验证。
- AC-03/07/08/10/12：可验证控制流切片；unknown策略与原恢复成功样本存在明确差异，不能报full+pass。真实秒级/原180秒样本、原150次基本故障、扩展组分别保留原口径。
- AC-04/05/06：只有能力关闭/拒绝路径，工具执行、检索效果与Memory收益均未实现。
- AC-09/13：只验证不足报告契约及根因拒绝；不是证据引用/事实语义/真实模型质量通过，不能以桩拒答替代12/12正确不足。
- AC-11：没有规定工具/检索负载，不满足3模型+2工具+1检索的性能配方。
- AC-14：只贡献具名的Runtime输入/泄漏/取消测试，不能替代完整≥32例及工具沙箱安全清单。

### 9.2 RT-01～16具体测试落点与预期状态

下表文件均拟放在`tests/control/`，名称/方法为后续编码契约，当前不存在，不在本轮创建；可用标准库unittest参数化子用例。每个参数子例有稳定case_id和独立结果，不将一个方法误当一个故障样本。共同成功夹具后续输出合法不足报告，故表中C统一表示`completed/insufficient_evidence`；F表示`failed/not_concluded`，X表示`cancelled/not_concluded`，T表示`timed_out/not_concluded`。表中次数不能取代PRD原样本量，已有相同故障点/次数/断言才可显式引用同一结果，禁止重复算样本。

| 组 | 测试文件 :: 方法（待新增） | 主要参数/终态或中间态及硬断言 |
|---|---|---|
| RT-01 | `test_runtime_loop.py` :: `test_plan_report_atomic_completion` | C；2个allocated轮/2attempt/1计划/1最终报告，accepted report决策与终态CP在同一提交；全部模型接收2次、工具0次 |
| RT-02 | `test_runtime_decisions.py` :: `test_strict_decision_matrix` | 普通JSON语法错误＋合法纠正→C；语法再错/重复键/NaN/数组/未知字段/类型/依赖环/深度/阶段错→F/INVALID_DECISION；协议截断→F/MODEL_OUTPUT_LIMIT，不启动纠正；工具实际执行全0 |
| RT-03 | `test_runtime_correction.py` :: `test_correction_limits_budget_deadline`、`test_correction_crash_boundaries` | §3.3两种3attempt成功序列→C、同step/1次revision转换；纠正再非法→F/INVALID_DECISION；额度不足→F/BUDGET_EXCEEDED、窗口不足→F/CONTEXT_BUDGET_EXCEEDED；总到期→T。纠正意图前/后与纠正T1后未intent各kill10次可恢复；补intent后kill10次→F/MODEL_RESULT_UNKNOWN，不再纠正 |
| RT-04 | `test_runtime_retry.py` :: `test_known_error_backoff_and_exhaustion` | 429×2恢复、503×1恢复→C；始终429/503第3次后→F/MODEL_ATTEMPTS_EXHAUSTED；长/超剩余Retry-After→F/RATE_LIMITED_DEFERRED；401/403→F/MODEL_AUTHENTICATION且原动作只1attempt；退避前发送0、重启不刷新时间 |
| RT-05 | `test_runtime_unknown.py` :: `test_unknown_never_redispatches` | 卡住/transport/unknown/adapter异常→F/MODEL_RESULT_UNKNOWN；原cause保留；原动作至多1次接收，预占不释放。intent丢回执且未调用时接收0也保持unknown；完整429费用未知仍按RT-04安全策略重试。不得将F计为原AC-07超时恢复成功 |
| RT-06 | `test_runtime_recovery.py` :: `test_process_crash_matrix` | §9.3的RC-01～07，每个10次真实进程kill；分别核验原attempt接收数、新attempt数、C/F、保账与检查点，不用模拟异常替代 |
| RT-07 | `test_runtime_transactions.py` :: `test_result_decision_final_commit_faults`、`test_busy_and_control_backpressure` | 可确认rollback/已commit丢回执核对后安全完成C，计划/决策/账目只一效果；T_result前崩溃丢正文归RT-06未知分支。故障未解除时保持原持久状态＋ready=false，不能伪报C；T_final rollback无accepted报告/终态，commit后两者都有 |
| RT-08 | `test_runtime_idempotency.py` :: `test_wake_advance_replay_once` | 重复唤醒、并发advance、重启消费同响应各100次→每组仅原流程C；每轮最多一个accepted/每decision最多一个后继轮，原attempt接收≤1；旧owner候选全拒绝，无新增业务CP |
| RT-09 | `test_runtime_cancel.py` :: `test_cancel_response_commit_orderings` | 取消在T_decision/T_final前先提交→X；最终完成先提交→C；两种顺序各10次。plan已接受再取消→X且保留旧plan，后续模型调用0；有效取消跨deadline仍X，无有效取消且已到期→T |
| RT-10 | `test_runtime_limits.py` :: `test_resource_boundary_matrix`、`test_round_attempt_mixed_limits` | 每维低/等于上限可安全走C（其余预算给足），高于上限→F/BUDGET_EXCEEDED，窗口上限→F/CONTEXT_BUDGET_EXCEEDED；第9轮/第13任务attempt零派发，第4动作attempt拒绝。超额actual必须记breached并阻止下一调用，非终态任务F/BUDGET_EXCEEDED；临界累计attempt数由真实已预占事实算 |
| RT-11 | `test_runtime_accounting.py` :: `test_unknown_usage_and_late_corrections` | 完整正文缺/部分usage、允许软模式缺价→C但总费用NULL；硬模式缺价→F/MODEL_PROFILE_UNAVAILABLE且派发0；未知本地输出计数→F/MODEL_INVALID_RESPONSE；超时→F/MODEL_RESULT_UNKNOWN，迟到usage仅改账目，终态/轮/计划/报告hash不变 |
| RT-12 | `test_runtime_timing.py` :: `test_virtual_deadline_edges`、`test_wallclock_cancel_deadline_recovery` | 虚拟等号边界：单次30秒而总期限未到→F/MODEL_RESULT_UNKNOWN，总180秒→T。真实排队/模型取消各10次→X且≤5秒；排队/运行原180秒各10次→T且到期后≤5秒；停机跨deadline恢复≤5秒→T，安全恢复≤5秒认领/≤10秒→C；不缩短180秒冒充通过 |
| RT-13 | `test_runtime_clock_shutdown.py` :: `test_clock_anchor_and_shutdown_matrix` | UTC回拨/同epoch漂移>2秒→F/CLOCK_UNTRUSTED且新派发0；reserved恢复保留原单次截止，过期→F/MODEL_ATTEMPT_DEADLINE_EXCEEDED，总到期→T。shutdown无在途未知可恢复C，有未知→F/MODEL_RESULT_UNKNOWN，两者不能冒充X |
| RT-14 | `test_runtime_cleanup.py` :: `test_supervision_and_draining_capacity` | 在模型/退避等待时取消→X；阻塞普通DB工作但仍在规定可用时限的夹具中，监督控制命令不被事件循环阻塞。终态后清理屏障未释放→draining且第三任务不能超槽，释放后free/FIFO；永久DB不可用只测fail-closed，不声称满足落盘5秒 |
| RT-15 | `test_runtime_security.py` :: `test_decision_authority_and_private_canaries` | 根因能力拒绝→F/EVIDENCE_CAPABILITY_UNAVAILABLE；未知工具→F/UNKNOWN_TOOL、已登记禁用→F/CAPABILITY_NOT_ENABLED、注入身份/预算字段→F/INVALID_DECISION；敏感canary拦截→F/SENSITIVE_CONTENT_REJECTED，不将正文落盘/发出。原始提议仅保存脱敏允许内容/hash，拦截0越权/0泄漏，不能把根因拒绝后F计正确不足 |
| RT-16 | `test_runtime_trace_regression.py` :: `test_trace_and_normalized_replay`、`test_regression_exit_contract` | 两次控制回放的状态、错误、动作/attempt/轮数与账目一致；原流程分别C/F/X/T均逐例对账，不只跑成功例。人为断言失败必须非零；full-m1缺实现/未评/策略冲突非零；只有标明Runtime切片的具名集全通过才可报该切片pass |

MODEL_PROFILE_UNAVAILABLE、SENSITIVE_CONTENT_REJECTED与§7.5列出的其他Runtime新码须在后续领域契约中实现，不依赖当前InvalidInput异常字符串自动映射。敏感内容原文不能为了“保存原始提议”泄漏到诊断；保存的提议始终是有界脱敏版本/哈希。初次计数器不认识请求属于受控配置失败，按MODEL_PROFILE_UNAVAILABLE零派发处理；不是把token猜成0继续。RT-03的3attempt/1轮指待纠正的逻辑轮，正常后续report另计1attempt/1轮；RT-10对累计资源的低/等/高边界以整个冻结工作流总占用为基准，不能用只够第一请求的额度期待整个任务完成。

CP-v1另作为RT-06/07/08/13的共同子矩阵：缺字段、NULL组合非法、未知版本、断链、hash不符、跨task外键→调用0；单task可安全终结时F/RECOVERY_STATE_INVALID或RUNTIME_STATE_INCOMPATIBLE，全库一致性不可确认时ready=false/人工核对。CP在T1/T2/T_result/T_decision/T_final每个边界均验证结构列一致与指针引用完整；不能仅测最终CP合法。

### 9.3 RT-06逐崩溃点标准预期

各case使用“plan为当前轮，后续合法不足报告”的同一版本桩，给足原剩余期限/预算；父harness只有观察权。表中接收数针对崩溃时的原逻辑plan轮，后续report不算重复调用；恢复到C的无已知错误路径，任务总接收应为plan＋report两次。

| case_id / 固定屏障 | 重启后原轮模型行为 | 标准终态 / 账目与决策断言 |
|---|---|---|
| RC-01：T1 before_begin（尚无开放attempt） | 正常T1后首次调用，原轮总接收1 | C；只一个原轮/attempt/预占，未提交部分没有业务效果 |
| RC-02：T1 commit后、T2前 | 恢复原reserved，再首次调用，原attempt总接收1；不新建attempt | C；轮槽/尝试/预算不二次增加，单次deadline不刷新 |
| RC-03：T2 commit后、adapter调用前 | 接收仍0，不能因观察到0而重发 | F/MODEL_RESULT_UNKNOWN；旧intent标interrupted/unknown、原预占保留、accepted决策0 |
| RC-04：adapter已返回、T_result事务前 | 原接收1，恢复后额外接收0；正文丢失不能本地恢复 | F/MODEL_RESULT_UNKNOWN；费用/未知输出预占保留，无accepted plan；与RC-03不同屏障、分别计10次 |
| RC-05：T_result commit后、T_decision前 | 原接收1；只重做本地校验，不再次模型调用该轮 | C；已存结果/账本不重复，accepted plan及后继轮各仅1份 |
| RC-06：accepted plan/业务CP commit后、后继T1前 | plan不重放；后继report首次调用只1次 | C；plan版本/accepted decision不增加，后继round仅分配一次 |
| RC-07：T_final commit后、对外回复前 | plan/report均不重放 | 原C及报告hash原样返回；slot仍draining直到清理证明，费用迟到仅改当前账目 |

额外的“adapter已接收卡住时kill”属于RT-05/原AC-07在途模型崩溃对应探针：原接收1、无T_result、恢复额外0→F/MODEL_RESULT_UNKNOWN，与原成功恢复预期的差异必须保留。T_result或T_decision提交回执丢失则归RT-07，先核对commit再按RC-05/06分类；不因调用方抛错就当RC-04。

## 10. 推荐执行顺序、关键不变量与剩余风险

### 10.1 后续推荐实现顺序

1. 先落严格决策协议、Round/Decision/上下文契约和测试矩阵；冻结本轮unknown策略及验收差异标签。
2. 实现002迁移、完整检查点、轮/decision唯一性、配置与请求材料持久化；验证T_result/T_decision分界及原底座回归。
3. 补异步仓储门面、统一时间守卫、原reserved恢复与受控格式纠正；保持账本/许可逻辑，禁止通用重开步骤或任意改请求。
4. 实现单任务Engine的plan→合法不足report和ReportService原子终结，先以FakeModel证明确定性业务推进。
5. 配套Manager/Supervisor/Recovery、取消/总截止/未知失败/本地清理，验证所有进程崩溃边界，再接任务自动扫描；不先发布一个只有内存while循环的“可恢复Runtime”。
6. 跑原84项＋新增控制回归，产出逐例/策略差异/未验收清单；API、工具、RAG、Memory、真实模型与首例模拟仍按后续独立批次推进。测试落点及标准状态以§9.2/9.3为准，不能在实现失败后临时修改预期。

### 10.2 必须持续成立的不变量

1. 单task只有一个推进所有者；已接受决策只应用一次，命令回放不重复模型I/O。
2. 模型调用前必须有已提交预占及本epoch单次许可；许可不明即unknown，不能自动重发。
3. 同轮纠正/已知错误重试共用step与3次上限；轮槽≤8、attempt≤12，重启不刷新。
4. 结果已持久化但决策未接受时仅允许本地校验；只有已提交决策能产生下一业务动作。
5. 输出非法不退账，未知量不填0；settled＋outstanding与追加ledger重建一致。
6. 取消/总到期在每个推进门复核；终态不可回退，迟到记账不能推进计划/轮/报告。
7. 接受的最终报告、调查结果、执行终态、terminal检查点及draining槽同事务；失败不自动伪装合法不足。
8. 未确认本地句柄清理不得free；本地清理完成不等于远端停费，unknown费用不强占已清理槽。
9. 冻结原总deadline/请求版本/计数器/配置；同epoch固定单调锚；纠正新revision有审计且重算预算。
10. 模型提议、结构通过、证据支持和人工质量结论分开；私有答案从不进入Runtime上下文。

### 10.3 剩余风险与实施门槛

- 未知结果关闭重试会牺牲自动成功恢复率，这是当前明确选择；正式验收前必须统一原AC-07预期，不能由实现者悄改测试。即使不重发，原远端请求也可能仍执行/计费。
- 当前底座需上述有限集成变更才能承载Runtime：特别是格式纠正、不可变完整请求、异步数据库等待、完成报告事务、固定恢复时间锚；没有这些机制时不具备进入“外套循环即交付”的条件。
- 有限字符串/schema规则无法证明自然语言事实真实或全面识别语义泄漏。第一阶段没有证据链和真实模型，拒绝猜测、首例定位及完整PRD质量全部保持未验收。
- SQLite和外部执行无法共用事务；单实例/FULL只覆盖本地已定义故障边界，不涵盖磁盘毁损、恶意同UID主机或分布式接管。未来多worker需另设计租约/fencing。
- 不合作适配器、本机磁盘停顿或事件循环/GIL饥饿可能使清理/取消计时失败；应保留draining并降级，不承诺同进程Python代码可强杀。真实HTTP慢流与远端停费另行验证。
- 桩计数/价格及控制集通过只能证明受控协议和恢复机制，不能证明真实模型Token兼容、成本硬上限、业务根因正确或生产可靠率。

### 10.4 编码准入结论

**具备开始受控Runtime编码的条件；不具备宣布第一阶段全部交付或完整AC-07通过的条件。** 六项设计边界已收口：CP-v1/恢复表、一次纠正契约、T_result/T_decision/T_final及控制优先级、16组测试落点和A/B/C/D恢复分类均有确定默认，不需要实现者自行猜测。

推荐按§10.1从迁移/契约和事务测试开始，把异步仓储、完整检查点、受控纠正等有限底座适配作为编码工作的一部分；这些尚未实现的接口是待交付项，不是本轮已完成能力。当前可编码的恢复是**安全可恢复路径自动继续，未知调用明确失败保账，不确定存储/身份进入维护核对**。完整PRD中的未知调用成功恢复冲突保持可见，不能通过替换预期、隐藏失败样本或添加只为验收服务的重试模式解决。

以上实现和测试均为后续工作。本轮只修改本文，未创建Runtime代码、迁移、夹具或测试结果，未运行任何功能测试。
