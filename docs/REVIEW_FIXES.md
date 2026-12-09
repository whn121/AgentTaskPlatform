# 候选交付七项独立审查问题修复

本轮仅修改七项问题直接相关的源码、测试和文档。保留开始时工作区其他修改。
不 commit/push，不操作部署目录，不启动服务、真实 supervisor 或工具进程，不连接外部数据源。
所有进程/信号/pidfd 边界测试使用原有显式模拟；不宣称独立审查或真实 Linux 验收通过。

## 状态与文件清单

七项状态均为「已修复并测试」，具体结果以本文验证记录为准，待外部独立源码复审。

| 问题 | 实现及文件 |
|---|---|
| P1-1 | `domain/types.py` 冻结输入副本；`diagnostics/scope.py` 校验事件/实际来源范围；`diagnostics/report.py` 提交与恢复共用范围门禁；`diagnostics/records.py` 回放适用和 tested_cause_id；`runtime/repository.py` 冻结 scope hash；`runtime/engine.py`、`tools/context.py` 将原始范围与背景分类传入模型 |
| P1-2 | `product/host.py` 前端首次 await 前登记、取消后观察、关闭顺序、受限维护通道和关闭幂等；不改 Database/Writer/固定执行器协议 |
| P2-1 | `diagnostics/collect.py` 保存实际序列标签、series_id、请求/实际服务和未知身份；`diagnostics/records.py` 兼容旧记录和新未知身份记录 |
| P2-2 | `models/openai.py` 统一 5xx/timeout 的 UNKNOWN 与不可自动重试；`tests/product/test_provider.py` 更新 503 的契约期望，保留原断言并加强实际 Runtime 验证 |
| P2-3 | `evaluation/cases.py` 保留十类机制并新增八类困难数据；`evaluation/reference.py` 仅作为公开数据规则策略；`evaluation/scoring.py` 独立判分；`evaluation/run.py` 分离指标并保存每例输出和判分依据 |
| P2-4 | `product/maintenance.py` 文件、目录屏障及无覆盖发布，失败不返回持久化成功 |
| P3-1 | `product/api.py` 确定性、转义、完整报告渲染及事件 scope Schema |
| 测试 | `tests/product/test_review_fixes.py` 新增专项测试；既有测试未删除 |
| 文档/结果 | `docs/PRODUCT_DELIVERY.md` 更新契约和限制；本文件；`docs/validation/review-fixes-offline-evaluation.json` 保存新结果，保留历史结果文件 |

本轮共 21 个有效变更文件。没有修改部署脚本、历史 SQL、Runner、supervisor、
Database/Writer 关闭实现或 Session/RepositoryIO 权限状态机。

## incident scope 与证据

新增事件字段 `incident_scope` 仅接受 service/environment/instance/revision。
project、snapshot_id 和 sources 来源集合由宿主绑定授权快照；time_window 沿用事件顶层字段。
兼容旧入口时，只能从已审阅快照的唯一实际服务推导；多服务或无服务保持未知。
目标身份由操作者事件声明，不能证明声明或来源生产者诚实，也不解析自由文本以推导身份。

`TaskInput` 保存 canonical JSON 副本，修改原 dict 不影响持久化输入或幂等身份。
新 CP-v4 config 保存 incident_scope_hash。恢复校验直接读取原 task_inputs，并核对
project/snapshot/window 与原 hash，不从当前配置或模型文本重建范围。

证据原始 JSON 和哈希仍使用既有 evidence-v1 身份，避免改变旧协议证据 ID。
实际 service、timestamp/time_window、source、环境/实例/版本来自已独立重算的来源字节。
API/context 的 evidence_scope 和 applicability 是这些持久字节的确定性投影；
模型或工具参数中的 requested_service 不能替代实际身份。

根因所有 support_refs 必须属于当前已取得上下文，并匹配原 project/snapshot、来源、
service/window 和提供的可选身份；verification_refs 还要通过成对受控回放规则及
显式 applicability 的额外限制。timestamp 不能用更窄的声明 window 遮蔽。
相关冲突回放不能被遗漏或无条件升级为 supported；背景反证不跨范围否定当前验证。
背景/未知证据仍可展示和形成假设，不能单独支持根因。

旧 CP-v4 缺失故障范围证明的根因不会自动追认；旧数据不被改写。
CP-v1/v2/v3 原有根因禁令不变。

## ProductHost 责任顺序

前端状态 OPEN → STOPPING → CLOSED；失败停留 STOPPING 并保留关闭 owner。
`_front_call` 在同一循环同步片段完成检查与底层 Task 强引用登记，之后才 await。
submit、cancel、view、history 均走登记入口。调用者取消继续观察底层责任。

close 的同步片段冻结接纳，共享 shield 的 `_closing`：

1. 停止 dispatcher 并等待它退出。
2. 等待所有已登记前端请求。
3. 关闭前端 IO：确认所有 raw/submission 终态，UNKNOWN 则拒绝继续。
4. Engine shutdown 收束运行，保持原 N2/N3 门禁，之后才释放 Database 归属。
5. 仅允许 Database.close 的维护 IO 执行 writer join/FD 关闭。
6. 关闭维护 IO，最后发布 CLOSED；成功后的 close 不重领责任。

维护通道的 resource guard 同时要求前端已关闭、Engine CLOSED、宿主 STOPPING，
拒绝其他 callback，不能作为普通 RepositoryIO 使用。数据库管理动作沿原唯一关闭 Future。
等待者取消、部分关闭失败和 UNKNOWN 均不能伪造 CLOSED。

## Provider 矩阵

| 观测 | result_state | 自动重试 |
|---|---|---|
| 完整 429 拒绝 | RETURNED | continuation，单步最多三次，受总预算、deadline、取消约束 |
| 401/403 | RETURNED | 否 |
| 502/503/504 等非 200 | UNKNOWN | 否；完整错误响应不证明推理未发生 |
| 传输异常/超时 | UNKNOWN | 否 |
| adapter 入口取消/deadline | UNKNOWN | 不发送 HTTP；不据此清除此前已发布的 dispatch intent/未知预算 |
| 正常返回 | RETURNED | 不重复请求；usage 缺失保留未知额度 |

次数和最终停止原因保存在 attempts、begin_retry、continuation_refused 与 task.error_code。
真实 Provider 状态转换由 HTTP 响应替身沿实际 Adapter → Runtime 测试；没有网络模型验证。

## 指标与评测

指标记录 schema_version=2，保留 labels、稳定 series_id、response_hash、collected_at_us、
requested_service、实际 service、request_service_match 和 identity_status。
服务标签缺失或互相冲突保持未知；不同 instance/route/job 不合并。
旧有效记录继续可读，原始记录及实际身份处于证据哈希保护之内。

独立 judge 不读取 ReferencePolicy 内部状态，也不调用生产根因验证器作为评分依据：

- citation_existence：引用 ID 是否存在。
- traceability：证据 ID、原始来源 hash、摘录字节及 view_hash 是否一致。
- scope_applicability：引用是否适用于案例服务、窗口及声明身份。
- conclusion_supported：预期根因和独立实验标准是否被实际验证引用支持。
- counterevidence_handled：预期反证已采集、引用或通过明确不足结论处理。
- evidence_sufficiency：实际采集覆盖、来源/范围/验证/结论和反证共同满足标准。
- false_root_rate：全部样本中出现错误或无证据支持根因的比例；保留 missing_false_root_rate。

新增错服务、错时间、干扰、冲突、假设错配、部分证明、范围未知、非唯一根因案例。
公开源与私有 scoring.json 分离，评测保存实际报告及逐引用判分依据。
ReferencePolicy 公开读取 cause_id，仅用于协议/规则机制回归，不代表自主模型能力。
100% traceability 不代表所有引用都适用或所有结论都是真实生产事实。

## 持久化顺序与失败

备份：同目录私有临时文件 → ZIP 结束 → flush → 文件 fsync → 无覆盖 link 发布 →
父目录 fsync → 移除临时名 → 父目录 fsync。新建祖先目录同样执行目录项屏障。
恢复：完整校验 → 暂存写入和权限 → DB 完整性检查 → 所有文件 fsync →
由内到外目录 fsync → rename → 父目录 fsync。

只有所有步骤成功才返回 validated/published/fsync_completed。
发布前失败清理本次暂存；发布后屏障失败保留完整目标并抛错，不覆盖或自动回滚未知目标。
旧备份和非空目标不会被删除。测试不证明文件系统、磁盘控制器或网络存储诚实实现 fsync，
没有断电或宿主崩溃实验。

## 新增测试与真实交错

专项共 53 项 unittest 方法，其中困难案例测试实际运行 8 个独立 Runtime 调查。

| 类 | 数量 | 实际证据 |
|---|---:|---|
| ScopeGateTests | 16 | 服务、窗口、来源、project/snapshot、环境/实例/revision 错配；修改请求字段不能更改来源；部分匹配；原 dict 修改不改冻结输入；hash 重新校验；相关/背景冲突区分 |
| HostTests | 8 | 真实线程 Event 暂停在 Database.command 前；asyncio Event 暂停前端执行；关闭与新提交、父取消、关闭等待者取消、多个 close、真实 submit UNKNOWN；CP-v4 关闭重开；受限维护通道与幂等关闭 |
| SeriesIdentityTests | 6 | 单序列、多服务/实例、标签缺失/冲突、旧记录和哈希追溯 |
| ProviderRuntimeTests | 5 | 实际 Adapter 沿 Runtime 处理 429/503/401、三次上限、重试授权后的持久取消 |
| MaintenanceBarrierTests | 11 | 写入、文件/目录 fsync、rename、发布后错误、并发目标占用；旧归档及未知目标保留 |
| ReportRenderTests | 2 | 全部核心结构化字段、HTML/Markdown 转义、确定性、缺失字段未知 |
| IndependentScoringTests | 4 | 存在 ID 但字节不符、正确来源但错误根因、未采集就弃权均不能计充分 |
| ProviderFinalBoundaryTests | 1 | deadline 已过时 HTTP 零调用，保留意图 UNKNOWN |

既有 Session、运行取消、deadline、Writer、并发关闭、F1/F3/M1/M4/N2/N3/R1/R2/R4
回归没有删除。UNKNOWN 故障注入后的物理夹具处置不清除生产 UNKNOWN、不伪造 Engine CLOSED，
不作为生产关闭成功证据。测试没有通过状态篡改绕过本轮生产门禁。

## 验证记录

最终命令、数量、退出码、耗时见本节收尾记录。所有测试有 timeout。
初次沙箱执行由于本地 socketpair 被拒绝而不能完成 asyncio 唤醒；不计为通过。
确认 PermissionError 后使用已获准沙箱外本地测试，未扩大到真实服务/进程实验。

新增定向首轮 78 项中两项失败，是新测试假定既有状态/事件名为 unknown/continuation_authorized；
实际存储为 interrupted + failure.result_state=unknown，以及 begin_retry。
修正为核验实际协议并加强 UNKNOWN/retryable 断言，未删除或降低原测试断言。
其后 82、89 项阶段集合通过；最终集合见下。定向与完整集合相互包含，不相加。

## 外部验证与既有限制

真实模型、真实数据源、真实 Linux 回收、掉电持久性、真实部署均未验证；
关闭重开不等于进程崩溃恢复。来源生产者与操作者事件身份仍需外部可信审阅。

本轮范围内七项问题未发现 P0/P1/P2/P3 遗留，等待外部独立复审确认。
未扩大为其他产品边界修复：已有事件文本接纳上限 4096 字节与 Runtime report scope 的
512 字节上限仍不一致；真实 Provider 的 UTF-8 计数与既有 Reservation 单次 6144 输入额度
也需要单独验证和对齐。本轮不修改既有 Runtime 额度或文本协议，这两点作为既有 P2
产品边界记录，不应据本轮绿色回归宣布候选交付通过。

## 最终执行命令

```bash
timeout 150s /usr/bin/time -f 'ELAPSED=%e EXIT=%x' \
 env PYTHONPATH=tests/product:tests/isolation:tests/control .venv/bin/python -B -m unittest \
 test_review_fixes test_product test_provider test_diagnostics test_delivery_runtime -v \
 > /tmp/atp-review-fixes-targeted-final.log 2>&1

timeout 480s /usr/bin/time -f 'ELAPSED=%e EXIT=%x' \
 env PYTHONPATH=tests/product:tests/isolation:tests/control .venv/bin/python -B -m unittest \
 test_review_fixes test_product test_provider test_diagnostics test_delivery_runtime \
 test_runtime_boundary test_runtime_permissions test_runtime_m_fixes test_runtime_fixes \
 test_runtime test_session test_migrated_entries test_runtime_persistence test_models \
 test_tools_contracts test_runtime_decisions test_investigation_contracts \
 test_foundations.DomainAndClockTests test_foundations.TaskAndSlotTests test_foundations.BudgetTests \
 test_foundations.TransactionFaultTests.test_bounded_writer_queue_retains_control_capacity \
 test_foundations.TransactionFaultTests.test_expired_queued_command_does_not_run -v \
 > /tmp/atp-review-fixes-full-final.log 2>&1

timeout 180s /usr/bin/time -f 'ELAPSED=%e EXIT=%x' \
 .venv/bin/python -B -m agent_task_platform.evaluation.run \
 --output docs/validation/review-fixes-offline-evaluation.json \
 > /tmp/atp-review-fixes-evaluation.log 2>&1

timeout 10s /usr/bin/time -f 'ELAPSED=%e EXIT=%x' git diff --check
```

前一完整集合 679/679 通过，命令退出码 0，225.28 秒；随后在 P1 自审增加了逐条
verification_ref 的 cause/type 校验，防止一条有效回放掩盖另一个错误验证引用。
该变更增加一个对抗测试，触发最终定向及完整回归重跑；前次完整日志保留在
`/tmp/atp-review-fixes-full-before-refcheck.log`，并非为提高数量重复计算。

真实进程崩溃、信号和部署用例因本轮明确禁止而未执行；迁移入口沿既有模拟集合测试。
没有通过跳过失败断言获得绿色结果。

## 最终结果

| 验证 | 实际结果 | 退出码 | 耗时 |
|---|---|---:|---|
| 最终定向 | 91/91，失败 0（含新增专项 53 项） | 0 | unittest 25.657 秒；命令 27.09 秒 |
| 最终相关完整回归 | 680/680，失败 0 | 0 | unittest 214.981 秒；命令 223.90 秒 |
| 最终离线案例 | 28/28；原 20 变体 + 新 8 困难案例 | 0 | 含关闭重开共 39.67 秒 |
| 保存结果后关闭重开 | 10/10；不是进程崩溃实验 | 同上 | 同上 |
| git diff --check | 通过 | 0 | 小于 1 秒，最终日志 /tmp/atp-review-fixes-diff-check.log |
| 本轮 21 文件额外空白检查 | 包含未跟踪文件，尾随空白 0 | 0 | 小于 1 秒 |

最终评测：引用存在率 100%；来源字节可追溯率 100%；引用范围适用率
73.6842105263%；规则证据充分性 100%；全样本错误根因率 0；
人工和普通 LLM 基线保持 null，费用保持未知。
这些是本地规则机制成绩，不能据此宣称模型推理准确率或生产证据正确率。

F1/F3/M1/M4/N2/N3/R1/R2/R4、Session、Runner 租约及回收约束在上述模拟/本地
回归中未发现回退；本轮没有重写它们。所有七项修复已完成本地测试与自审，
不等于独立审查通过；真实模型/数据源/Linux/部署仍未验证。

后续只交由外部独立源码复审。本轮到此停止，不批准候选交付或真实隔离验收。
