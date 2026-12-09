# 2026-12-09 本轮最终验收与 UI 交付结论

**结论：已修复反证 P2，并交付可操作的本机 UI 产品候选版；尚不具备真实环境验收完成的 1.0 发布资格。**
本节是当前代码的本轮结论。下方历史质量报告保留供追溯，不作为本轮执行凭据。

| 阶段 | 状态 | 可复核证据及边界 |
|---|---|---|
| 1 counter_refs 修复 | PASS | 定向 11 项及最终 tests/product 153 项通过；原有报告门禁 44 项通过 |
| 2 真实 Linux 隔离 | BLOCKED | 无独立授权实验机；未进行内核隔离实验 |
| 3 五类真实数据源 | BLOCKED | 0/5；仅有示例端点，所需只读凭据均未配置 |
| 4 真实模型与留出集 | BLOCKED | 真实调用 0、真实样本 0；已补真实 Provider 留出运行入口与独立判分汇总 |
| 5 独立测试部署 | BLOCKED | 无测试部署目标/授权；包安装及本地 HTTP 检查不能替代部署验收 |
| 6 实际 UI | PASS | 八页业务流，真实 Chromium/HTTP/SQLite 联调 12 项通过；模型/来源/工具 OS 边界明确为模拟 |

## 本轮具体修改

- `agent_task_platform/diagnostics/report.py`：逐条验证 counter_refs 已实际取得且在当前上下文可见、payload hash、
  项目/snapshot、来源、服务/environment/instance/revision、时间及 replay 适用声明。
  反证必须是同根因、可信快照 experiment 中的明确 counter 负向 paired replay：有效 trials、对照/基线、
  改变变量、来源声明及仍失败的干预结果。普通 metric/log、仅有相关性、伪角色或错误根因不能通过。
  合法负向反证进入原有冲突门禁并阻止确定根因；遗漏检查、支持/验证要求、UNKNOWN 和预算语义保留。
- `tests/product/test_counter_refs.py`：7 项独立定向测试，包含普通 metric/log、异服务/异窗口/不可信来源、
  内容无效、项目/snapshot、不可见、合法冲突与反证遗漏；原正确报告和冲突由既有回归覆盖。
- `agent_task_platform/evaluation/heldout.py`、`tests/product/test_heldout.py`：真实配置 Provider 运行入口，
  八类场景、调试/留出 ID 隔离、私有 manifest 路径隔离、逐例原始 view 与引用保存、独立 judge、所需指标汇总。
  未测值保持 null，不把参考策略或模拟成绩计为真实模型能力。
- `agent_task_platform/product/api.py`、`product/resources/ui.html/ui.css/ui.js`：八页原生 UI，
  通过现有 API 完成提交/状态/取消/证据/分析/报告/历史；新增认证的 `/system` 安全只读状态投影。
  CSP、纯文本来源显示、内存 token、不暴露密钥；明确加载/空集/失败/超时/权限错误，保留 UNKNOWN。
- `tests/product/test_ui.py`、`scripts/ui_acceptance.py`：认证边界、真实 API 业务链与浏览器联调；
  浏览器验证工具只在 /tmp，不加入产品依赖。
- `pyproject.toml`：将 UI 与操作指南纳入 wheel；README 与 docs/EXTERNAL_ACCEPTANCE.md 指向本轮指南。
- 本轮根目录六份交付材料及 `docs/validation/final-1.0` 记录。没有修改 AgentRuntime、提交或推送 Git。
  当前仓库进入任务时已有大量修改，均保留；未覆盖无关文件或删除用户数据。

## 实际执行与失败记录

| 检查 | 退出码 | 数量 | 测试耗时 |
|---|---|---|---|
| 新增定向（counter/heldout/UI） | 0 | 11 | 1.575s |
| 最终 tests/product 全量 | 0 | 153 | 37.185s（墙钟 39.18s） |
| 原有 final_report_gate | 0 | 44 | 64.966s（墙钟 68.84s） |
| Chromium UI 全链路 | 0 | 12 个检查 | 见 browser-final/result.json |

完整命令、日志、实际耗时、包安装/本地 HTTP 结果及初次失败见 TEST_RESULTS.json。
最终产品回归入口：
`timeout --kill-after=10s 480s env PYTHONPATH=tests/product:tests/control:tests/isolation .venv/bin/python -B -m unittest discover -s tests/product -v`。
定向：同 PYTHONPATH 下 `-m unittest test_counter_refs test_heldout test_ui -v`。
原门禁：`-m unittest test_final_report_gate -v`；浏览器入口详见 UI_GUIDE.md。
原生 UI 无前端构建步骤，执行 `node --check agent_task_platform/product/resources/ui.js` 并通过实际浏览器验证。

沙箱内全量测试遇到既有线程通知机制阻塞，退出 130；同组测试及完整产品回归在获准的沙箱外通过。
早期反证测试通过继承/导入导致重复收集（39 项），已消除重复；最终按独立 7 项及全量 153 项统计。
浏览器初次两次失败均发生在验证脚本：模拟 Popen 误拦截浏览器启动；字符串等待条件被 CSP 拒绝。
分别调整模拟上下文时机、使用函数等待条件后通过，未放宽产品 CSP 或隔离要求。
视觉检查后修复品牌溢出、移动端表格和断开入口，并重跑完整浏览器流程；所有原始失败日志保留。

## 真实环境及剩余限制

本机只读环境信息：Ubuntu 24.04.4 LTS，WSL2 Linux 6.6.114.1，x86_64，Python 3.12.3；
cgroup v2 控制器可见但未验证委派或隔离。实际使用的真实隔离机制：无（未授权实验）。
真实数据源权限/身份/时间/来源/故障行为没有执行记录；模型精确版本、usage、成本、真实准确率均未知。
禁止将 UI 的服务 READY、合成 HTTP 结果、普通进程回归或历史报告当作真实内核/模型/源验收。
外部所需环境、准确配置字段/变量、只读角色、命令入口和未覆盖实验见 EXTERNAL_ACCEPTANCE.md。

产品仍是本机单操作者、只读快照调查候选：不是多租户平台，没有自动修复、生产写入、实时数据源管理、
生产因果认证、真实 LLM 能力成绩、VM 重启/掉电认证或通用 1.0 升级回滚认证。
UI 显示 source-replay confidence，不把它变成置信概率；无证据时保持 UNKNOWN。
留出运行器检查路径和 ID，无法证明操作者没有将答案复制进来源或模型训练集；独立性仍须独立评审者担保。
真实源缺失的环境/实例/版本身份保持未知；response hash 只能追溯字节，不认证事件真实性。
模型本身、平台本身及组合能力需分别实测，目前只有本地机制/组合流程的合成验证。

## 启动与交付

获授权测试环境按 UI_GUIDE.md 配置只读快照、实际模型、安全环境变量及 0700 数据目录。
`atp validate-config --config /private/product.json`；
`atp serve --config /private/product.json --port 8000`；打开 `http://127.0.0.1:8000/ui`，
登录后依次提交故障 → 查看任务 → 证据 → 根因/UNKNOWN → 报告/导出 → 历史。
取消走真实 cancel API；进度来自后端事件，没有虚构百分比。

最终源码 ZIP、安装 wheel、文件大小与 SHA256 以 ARTIFACTS.json 为准。该清单外置，排除自身散列以避免自引用。
源包包含当前源码和本轮验证记录，不包含用户数据、凭据、.git、虚拟环境或历史构建产物。
独立测试部署仍 BLOCKED；本地新 venv 安装检查结果仅用于确认交付包可加载和运行本地验证。

---

# 历史质量报告（保留，非本轮验收凭据）

# AgentTaskPlatform 1.0 最终质量报告

## 1. 最终定位与结论

**本地候选产品工程收尾完成，可进入受控真实环境验收。**

本版是 Linux / Python 3.12+ 的单操作者、本地只读快照调查产品候选版。
截至本轮最终本地验证，没有已确认且未解释的 P0/P1，也没有留待下一轮处理的已知本地阻断缺陷。
不宣称生产可用、真实模型准确率、真实第三方兼容性或 Linux 内核隔离已验收。
历史 PRD/first_case 的全部愿景并非本版承诺；旧 app/ 原型不在产品启动链或 wheel 中。

本轮直接读取当前源码、配置、测试与打包声明；历史报告只作为历史记录，不作为当前通过证据。
唯一最终质量报告为根 FINAL_QUALITY.md；docs/FINAL_QUALITY.md 仅为指向本报告的入口。

## 2. 基线与用户修改保护

HEAD：`8a6c2f716059d115d49303f992e874376cb2b5c0`，分支 `main`。初始状态包含大量用户未提交修改和新增产品代码。
`validation/baseline.json` 保存原 HEAD、分支、完整状态和 197 个关键源码/SQL/文档文件的 SHA256。
没有 reset、checkout、clean、commit 或 push；没有覆盖用户工作区以回退到 HEAD。
修改基于当前已有实现逐处补丁；本轮源码差异列表见第 4 节及 validation/change-manifest.json。
没有访问或修改 /opt/atp、/var/lib/atp、/run/atp，没有读取继承环境中的未知凭据。
验证子进程采用显式最小环境，只有 CLI 静态配置测试显式提供合成 token。

## 3. 真实架构、入口与状态传递

`atp` console script → product.__main__ → 静态配置/预绑定 loopback 端口 → ProductHost pre-loop prepare →
serve_host/FastAPI lifespan → 持久接纳与冻结 Incident Scope → 调度 → RuntimeEngine → ModelGateway →
Provider 严格决策协议 → 固定 ToolRegistry/ToolService/Runner → 独立来源重算 → evidence/task_evidence →
事务内报告门禁 → reports 与 CP 检查点 → JSON/确定性转义 Markdown。
Database/Writer 是持久事实源；模型文字、内存队列和临时返回值不能伪造执行成功。

| 用户功能 | 源码入口 | 状态、异常与本轮依据 |
|---|---|---|
| 安装/资源 | pyproject.toml；product/resources；persistence/migrations | 实际 wheel 构建、干净 venv、pip check、包内容逐字节核对；源码也实际 pip 安装 |
| 初始化 | product/bootstrap.py:init_config | 新目录独占，模板/QUICKSTART/constraints 来自安装包，无凭据；拒绝覆盖 |
| 配置模型/数据源 | product/config.py；diagnostics/config.py；models/openai.py | 静态类型/重复字段/预算/路径校验；显式配置读取密钥，validate 不 DNS/HTTP/开库 |
| 启动 | product/__main__.py；server.py；host.py:start | 端口错误先于 Host；启动责任加入共享 drain，close 后不重新开放接纳；并发 start 拒绝 |
| 健康/认证 | product/api.py:create_app；host.py:health | 所有路径含 health/OpenAPI 需 Bearer；默认 127.0.0.1；UNKNOWN/停止时非 READY |
| 事件/幂等 | api.py:submit → host.py:submit → persistence/repositories.py:TaskRepository.submit | project+key+输入 hash；相同输入同 task，异输入冲突；queued/running 持久化 |
| 排队/调度 | host.py:_scan/_schedule/_dispatch | 两 active/draining 槽、20 queued；deadline 包含排队/停机时间；持久取消 |
| 多轮调查 | runtime/engine.py:_execute；runtime/decisions.py；tools/context.py | 先合法计划、再白名单动作；新证据进入下轮；计划冻结，显式重写拒绝 |
| 工具执行 | tools/contracts.py；service.py:advance/verify_result；runner.py | 每个 action/attempt 先保存派发责任；实际结果再独立来源重算；取消/晚结果/清理不确定保守拒绝 |
| 证据/范围 | tools/observations.py/repository.py；diagnostics/scope.py | 原文、source hash、view hash、来源、范围、snapshot、task/attempt/acquired_at 保留；身份来自实际来源 |
| 假设/反证 | decisions.py；diagnostics/report.py:validate_roots | 引用必须已取得；根因支持与验证逐条适用；显式适用反证不可漏；模型声称不是证明 |
| 验证/UNKNOWN | diagnostics/records.py:controlled_result；report.py；runtime/storage.py | 仅匹配范围且结构完备的成对受控回放可支持根因；缺证据为 insufficient_evidence；执行/费用 UNKNOWN 单独保留 |
| JSON/Markdown | host.py:_view；api.py:render_report | 相同已接受报告，展示事实/假设/支持/反证/验证/缺口/建议/原文与平台限制；转义 HTML/Markdown/换行 |
| 历史/查询 | GET /tasks；GET /tasks/{id}；GET /tasks/{id}/report | 项目筛选，不重新执行模型；停止时明确 InvalidState 映射 409；未知存储 503 |
| 取消/超时 | host.py:cancel；TaskRepository.request_cancel；engine/gateway/tool service | 本地取消意图与远端是否停止区分；已可能派发不释放未知费用、不盲目重试 |
| 关闭 | host.py:close/_finish_close；engine.shutdown；runtime/io.py；database.py/writer.py | 冻结前端、共享 drain、关闭 IO/Engine、维护 IO 关闭 DB；超时/异常保留 owner，不推断 CLOSED |
| 重启 | RuntimeRepository/CP1–4/storage/tool_checkpoints | 保存结果复用；未知派发不重放；快照范围和来源恢复复核；报告 hash 保持 |
| 备份/恢复 | product/maintenance.py；CLI backup/restore | 活实例排他锁拒绝；路径/归属/清单/hash/DB 注册一致性；原子发布+文件/目录 fsync；失败保留旧数据 |
| 升级 | database.py:_migrate；PRODUCT_DELIVERY.md | checksum 不匹配拒绝；不改已执行迁移；停止→备份→新 venv→校验→受控启动；无在线降级 |
| 采集/评测 | diagnostics/collect.py；evaluation/run.py/comparison.py | 操作者只读采集/审阅后快照；Agent 无网络采集能力；机制/对照格式与实际成绩分开 |

## 4. 本轮发现、修复与工程决定

| 级别 | 缺陷/缺口 | 修复与验证 |
|---|---|---|
| P1 | start 在恢复调度 await 后可能覆盖 close 的停止接纳状态 | 启动独占、shielded 责任登记、close 加入 drain、恢复前后检查 OPEN；取消 start 等待者也不丢责任。test_closeout 两项竞态通过 |
| P1 | 快照文件落盘但内部目录缺少持久化屏障，重试把 exists 当凭据 | 文件只读权限先于 fsync；导入注册 DB 前同步内部目录、store 及祖先；失败不登记，重试重新确认；失败注入通过 |
| P1 | 维护路径先 resolve 会抹去指向其他目录的 symlink；归属未充分检查 | 维护路径逐组件拒绝 symlink；确认目录 owner/写权限、数据库 owner/单链接/regular；空目标链接不被删除或填充 |
| P1 | Loki 冲突 service/service_name 被任选一个，实际环境/实例/版本丢失 | 从 labels 重算唯一身份；冲突 UNKNOWN；保留 labels 与全部实际身份；scope 和独立 judge 同步解释 schema v2 |
| P1 | HTTP int() 接受 +2/0_2/0x2 等非协议数字，header 冒号前空白被容忍 | 严格状态行、CRLF、字段名、十进制 Content-Length、十六进制 chunk；重复 framing 继续拒绝；拒绝 HTTP/1.0 chunked |
| P2 | Retry-After 仅支持数字，HTTP-date 被忽略 | 支持有时区日期并向上取整；非法/组合字段不自动重试；超过本地重试时间/总 deadline 拒绝，不提前重派 |
| P2 | 真正独立 collect CLI 暴露 HTTP/1.0 不兼容和传输失败 traceback | 有界 HTTP/1.0 长度/EOF 响应兼容；HTTPFailure/启动 RuntimeError 给出脱敏非零退出；真实 loopback CLI 重跑通过 |
| P2 | 查询/取消/报告在关闭时 InvalidState 未明确映射 | 显式 409；历史同时映射存储不可用 503；产品全回归通过 |
| P2 | 旧安装器静态清单缺新模块，24 个摘要落后于当前源码 | 补齐静态 98 个 code/SQL 文件及 102 个候选 pins；安装时仍比对固定摘要；没有修改迁移 SQL/checksum；篡改拒绝测试保持。只代表字节身份，不冒充管理员审计 |
| P2 | requirements.txt 与 pyproject 版本上界不一致 | 同步三个直接依赖范围；17 个运行传递依赖闭合并干净安装；未增加框架 |
| 功能准备 | 缺少统一真实模型/人工/普通 LLM 对照记录入口 | evaluation/comparison.py 使用同一个独立 judge，comparison-v1 保留 usage/费用 null、provenance_verified=false；策略等价验证通过；没有伪造真实成绩 |
| 交付 | 外部条件、操作入口及最终包缺本轮可核验证据 | EXTERNAL_ACCEPTANCE.md、唯一报告、命令日志/JSON、实际 wheel/source ZIP、依赖来源与 SHA256 清单 |

本轮修改文件（相对初始工作区，不将已有用户改动冒充本轮工作）：
- `agent_task_platform/diagnostics/collect.py`
- `agent_task_platform/diagnostics/scope.py`
- `agent_task_platform/evaluation/comparison.py`
- `agent_task_platform/evaluation/scoring.py`
- `agent_task_platform/models/http.py`
- `agent_task_platform/models/openai.py`
- `agent_task_platform/product/__main__.py`
- `agent_task_platform/product/api.py`
- `agent_task_platform/product/host.py`
- `agent_task_platform/product/maintenance.py`
- `agent_task_platform/tools/snapshots.py`
- `docs/EXTERNAL_ACCEPTANCE.md`
- `pyproject.toml`
- `scripts/install_isolation.py`
- `tests/product/test_closeout.py`

## 5. 核心安全边界与 Agent 真实能力

- API 单操作者令牌，不是多租户；project_id 只用于分区。所有端点认证，默认本地监听、单 worker、无 reload。
- Agent 不能执行任意 shell/代码/URL、动态插件、采集器或生产修复；只读预先授权且 hash 固定的快照。
- 工具父进程独立重算实际来源，路径/manifest/参数/FD/链接/大小门禁不由模型控制；结果先持久化再推进。
- scope 冻结 project/snapshot/time/service/environment/instance/revision/source；未知身份或其他服务/窗口只能背景展示。
- 根因须有实际取得的适用来源回放，所有支持/验证引用适用；冲突/反证/缺来源不自动支持。生产因果不因回放结构合法而被认证。
- 模型输入严格 decision-v1；超额度在派发前拒绝，输入包含 system/schema/历史/证据和封装，6144 字节分词上界并非真实 tokenizer。
- 429 完整拒绝可有限重试；503/发送后超时/不确定响应 UNKNOWN，不自动重复；连接 fallback 仅在确认未发送字节前。
- usage 超预占保存实耗、breach 阻止后续；usage/价格缺失保留未知，不显示免费。取消 TCP 不证明远端推理已停止。
- DNS/TLS 在显式 pre-loop 准备，固定解析地址；不使用环境代理、不重定向；metadata/link-local/multicast/unspecified 拒绝；HTTPS 验证证书/主机名。
- 采集限一天窗口、5 秒/来源、1 MiB 响应、最多 1000 记录；cap/截断保守拒绝。空集明确空；失败不发布可导入假成功。
- 生产凭据不写普通配置、日志、报告；错误只输出类别。内容 deny-list 是纵深防护，人工脱敏审阅仍是前置条件。
- 硬限制包括两 active/draining、20 queued、8 轮、12 模型/12 工具、180 秒；模型输出 1024 token/8192 字节。配置只能降低。
- 缺少确定归属/释放/派发证明时保留 UNKNOWN 和原 owner；属性缺失、异常和超时不构成释放证明。

## 6. 生命周期、恢复与持久化结论

前端请求/启动在首次 await 前登记责任；close 停止接纳并 join 同一 drain，10 秒观察超时保留原任务。
IO submission、Writer command lease、Runner FD lease、Engine/Session loop authority 保证唯一责任，不靠数字 FD/PGID 猜测。
关闭等待者取消不撤销底层收尾；多个 close 观察同一责任。部分初始化不确定保留强引用与 DB owner。
数据库 FULL/WAL、事务原子性、迁移 checksum、SQLite 故障/回执丢失及自有子进程崩溃恢复均有本轮回归。
控制测试也使用了临时工具子进程和测试自有 SQLite 子进程的故障注入；不属于生产 Supervisor 或真实部署启动。
大批工具生命周期与隔离测试使用模拟 OS 边界，不能声称真实 Linux 内核隔离通过。
备份用停止实例锁和一致 SQLite 副本；恢复核对 DB snapshots 注册、manifest/hash/所有成员后发布原路径。
fsync 失败抛错且不假报 durability；发布后的 fsync 失败保留完整目标，不能盲目覆盖重放。
真实掉电、网络文件系统/磁盘诚实实现、内核后代回收和真实远端推理停止均不由本地测试证明。

## 7. 28 例评测方法及统计口径

保留 10 完整 + 10 缺证明 + 8 困难案例，未改答案、未降低断言、未删除合法背景引用。
评测经真实 ProductHost→Runtime→模型协议→ToolRunner/来源复核→DB→报告，OS 工具边界为显式模拟；不直接构造终态报告。
ReferencePolicy 使用公开 cause_id 与规则，不读私有 scoring 答案；此成绩是机制回归，非自主真实模型准确率。

| 指标 | 实际结果 |
|---|---|
| 机制调查/证据充分性 | 28/28；独立来源/范围/采集覆盖/实验/反证与结论判定 |
| 引用存在/来源可追溯 | 38/38；ID、payload、source hash、excerpt/view hash 检查 |
| 范围适用 | 28/38 = 73.6842105263% |
| 根因支持/验证引用适用 | 11/11 |
| 错误根因 | 0/28，全任务级错误结论率 |
| UNKNOWN/不足 | 17/17（10 缺证明 + 7 困难） |
| 保存模型结果后关闭重开 | 10/10；这部分是正常关闭重开，不是进程崩溃实验 |

每份报告内引用先去重，再跨报告求和；不是全数据库全局唯一 evidence_id 数。
10 条不适用引用全部是旧合成 logs/service.jsonl：有 timestamp/request_id/message/status，但没有实际 service/source。
它们分别出现在 service_unavailable-missing、error_rate-missing、database-missing、dependency-full、resource-missing、combined-missing，
及 hard-other_service、hard-distractor、hard-partial_proof、hard-unknown_scope。它们支持展示/假设讨论，不能证明当前事件根因。
存在和 hash 可追溯不代表身份/因果适用，不能从查询请求补 service/source 来提高比例。
原始逐引用判断、报告原文及分子分母在 MECHANISM_RESULTS.json 和 validation/installed-mechanism-results.json。
真实模型、人工和普通 LLM 对照成绩未测；接口和格式见 EXTERNAL_ACCEPTANCE.md，费用保持 null。

## 8. 本轮测试与实际命令

下面耗时为命令外层实测 wall seconds。记录包含 stdout/stderr 与 timeout；失败/超时没有算通过。
外层验证脚本清空继承环境；源码测试显式设置 tests 目录的 PYTHONPATH，安装验收完全没有 PYTHONPATH/user site。
973 次主回归执行 = 产品 142 + 控制 430 + 边界 379 + Runtime 恢复 22，全部 0 失败/错误；存在合理重叠，不能称 973 个独立测试。
另有最终静态安装器 20 项和机制/入口验收。所有命令、超时、返回码和耗时完整保存在 TEST_RESULTS.json 与 validation/*.json/log。

| 记录名 | 项数 | 退出码 | 秒 | 实际命令 |
|---|---:|---:|---:|---|
| product-final-complete | 142 | 0 | 41.748 | `/home/whn/AgentTaskPlatform/.venv/bin/python -B -m unittest discover -s tests/product -v` |
| control-final | 430 | 0 | 276.514 | `/home/whn/AgentTaskPlatform/.venv/bin/python -B -m unittest test_foundations test_models test_runtime_decisions test_runtime_persistence test_tools_contracts test_investigation_contracts test_investigation_recovery test_evidence_context test_final_report_gate test_migrated_entries -v` |
| boundary-final | 379 | 0 | 258.572 | `/home/whn/AgentTaskPlatform/.venv/bin/python -B -m unittest discover -s tests/isolation -v` |
| runtime-recovery-final | 22 | 0 | 67.795 | `/home/whn/AgentTaskPlatform/.venv/bin/python -B -m unittest test_runtime_recovery test_runtime_loop_recovery test_runtime_loop_transactions test_runtime_loop_integrity -v` |
| installer-final-pins | 20 | 0 | 3.172 | `/home/whn/AgentTaskPlatform/.venv/bin/python -B -m unittest test_installation -v` |
| mechanism-final | 入口/流程 | 0 | 41.248 | `/home/whn/AgentTaskPlatform/.venv/bin/python -B -m agent_task_platform.evaluation.run --output /tmp/atp_final_delivery/work/mechanism-results.json` |
| installed-evaluate | 入口/流程 | 0 | 55.089 | `/tmp/atp_final_delivery/work/clean-venv/bin/atp evaluate --output /tmp/atp_final_delivery/work/installed-mechanism-results.json` |
| source-install-corrected | 入口/流程 | 0 | 0.816 | `/tmp/atp_final_delivery/work/source-venv/bin/python -m pip install --no-index --no-cache-dir --force-reinstall --no-deps --no-build-isolation /tmp/atp_final_delivery/work/source` |
| wheel-install-corrected | 入口/流程 | 0 | 0.465 | `/tmp/atp_final_delivery/work/clean-venv/bin/python -m pip install --no-index --no-cache-dir --force-reinstall --no-deps /tmp/atp_final_delivery/work/wheels-corrected/agent_task_platform-1.0.0-py3-none-any.whl` |
| pip-check-initial | 入口/流程 | 0 | 0.264 | `/tmp/atp_final_delivery/work/clean-venv/bin/python -m pip check` |
| installed-init | 入口/流程 | 0 | 0.114 | `/tmp/atp_final_delivery/work/clean-venv/bin/atp init-config --output /tmp/atp_final_delivery/work/installed-config` |
| installed-validate | 入口/流程 | 0 | 0.115 | `/usr/bin/env ATP_API_TOKEN=synthetic-local-configuration-only /tmp/atp_final_delivery/work/clean-venv/bin/atp validate-config --config /tmp/atp_final_delivery/work/installed-config/product.example.json` |
| installed-cases | 入口/流程 | 0 | 0.115 | `/tmp/atp_final_delivery/work/clean-venv/bin/atp cases --output /tmp/atp_final_delivery/work/installed-cases` |
| installed-extra-cli-corrected | 入口/流程 | 0 | 0.917 | `/tmp/atp_final_delivery/work/clean-venv/bin/python -B /tmp/atp_final_delivery/work/installed_cli.py` |
| installed-http-corrected | 入口/流程 | 0 | 3.173 | `/tmp/atp_final_delivery/work/clean-venv/bin/atp local-check --output /tmp/atp_final_delivery/work/installed-http-corrected` |
| static-final | 入口/流程 | 0 | 0.826 | `/usr/bin/python3 -c import ast,pathlib; files=[p for root in ("agent_task_platform","tests","scripts","app") for p in pathlib.Path(root).rglob("*.py") if "__pycache__" not in p.parts]; [(ast.parse(p.read_bytes(),filename=str(p)),compile(p.read_bytes(),str(p),"exec",dont_inherit=True)) for p in files]; print("AST and compile passed:",len(files),"Python files")` |
| diff-final | 入口/流程 | 0 | 0.071 | `/usr/bin/git diff --check` |

补充边界：全 isolation 379 项在最后 HTTP/CLI 修复前完成；HTTP/CLI 改动后重跑产品 142 项、安装器 20 项、真实 CLI 及完整 HTTP 闭环。
未无差别运行会触发真实工具信号/后代/内核实验的旧 recovery/process 模块；它们需要独立实验环境，入口见 EXTERNAL_ACCEPTANCE.md。
本轮仅选择自有临时资源故障注入；不因此删除/skip 原测试或声称所有 Linux 实验通过。

## 9. 失败命令、原因和修复记录

| 失败记录 | 实际结果/原因 | 处理与实际重验 |
|---|---|---|
| product-baseline | timeout 180s，退出 124；沙箱 loopback/socket 受限，HTTP 用例报错后不能继续 | 按沙箱策略获准本地执行，product-unrestricted-baseline 131 项/33.525s/退出 0；最终 142 项/退出 0 |
| boundary-baseline | timeout 480s，退出 124；沙箱本地 socket 通信等待 | 获准执行后完整运行；未知等待未伪报通过 |
| boundary-unrestricted-baseline | 379 tests，25 个 failure 记录（静态清单失败及摘要 subtests），退出 1，222.023s | 修正候选固定清单/pins，未降低安全门禁；boundary-final 379 项/258.572s/0；最终 installer-final-pins 20 项/3.172s/0 |
| build 依赖暂存辅助脚本 | 系统 wheel 元数据 files=None，辅助脚本 TypeError/退出 1；无产品数据变更 | 改从明确 OS wheel 包文件重新封装并标记本地来源；build-dependency-staging/install 0，source-install 0 |
| installed-extra-cli | 退出 1，0.672s；标准库 HTTP 替身返回 HTTP/1.0 被拒绝，同时 CLI 泄出 traceback | 修复 HTTP/1.0 有界响应及错误类别；installed-extra-cli-corrected 四项断言/0.917s/0；142 产品回归及完整 HTTP 重验通过 |

完整失败日志保留，未覆盖为绿色记录；本轮没有删除测试、放宽断言、修改标准答案或迁移 checksum。

## 10. wheel、依赖和干净安装

pyproject 声明 fastapi>=0.110,<1、uvicorn>=0.27,<1、httpx>=0.27,<1；constraints 冻结 17 个实际运行传递依赖。
DEPENDENCIES.json 逐文件记录版本来源、大小和 SHA256；wheelhouse 是已有本地安装分发重新封装，**不证明上游真实性或供应链审计**。
本轮无外部下载、无调用模型/生产数据源。build-only setuptools 来自本机 OS wheel，wheel 从 OS 已安装文件重封装，也不宣称上游验证。
实际独立源码 pip install（预先离线安装构建依赖、--no-build-isolation）与 clean venv wheel install 均成功。
运行环境 include-system-site-packages=false、无 PYTHONPATH、PYTHONNOUSERSITE=1；仓库外导入/资源/SQL/share 文档逐字节一致性见 INSTALL_ACCEPTANCE.json。
最终 wheel 在报告封版后实际重建，并再次安装、pip check 和逐文件核对；运行模块与完整 HTTP 验收所测版本一致。
源码 ZIP 与 wheel 内报告一致，源码包包含必要测试/合成标准答案，排除私有配置、用户数据、凭据及构建缓存。
最终包的精确字节大小/hash/成员核验见 ARTIFACTS.json、SHA256SUMS、PACKAGE_AUDIT.json。

## 11. 仓库外实际 HTTP 验收

HTTP_ACCEPTANCE.json 来自安装后的 atp local-check，使用真实 loopback API/Provider/五类来源 HTTP、SQLite、线程及服务生命周期。
模型是 ReferencePolicy，数据是合成数据，工具 OS 进程边界为模拟；real_model/data_sources/Linux flags 均 false。
实际 3 次模型决策、3 次工具、3 份证据，完成报告；幂等重复同 task；缺证明 insufficient_evidence；等待 Provider 时取消得到 cancelled 无报告。
历史 3 项；关闭重开和备份恢复重开均 report hash 不变、Provider 新调用 0；备份恢复均返回 fsync_completed。
JSON/Markdown 同事实与引用；无另一次模型渲染。取消远端执行/费用未知不会变成免费或已停止。
CLI 的 init-config、validate-config、cases、evaluate、collect、backup、restore 都有仓库外实际记录；serve_host 由 local-check 直接走实际生命周期。
真实 serve 已配置 Provider 启动、生产服务和授权外部系统不在本轮执行范围。

## 12. 已完成与明确延期

已完成：安装/配置/启动入口/认证/健康、持久接纳/幂等/排队、证据驱动后续动作、多轮调查、只读工具、范围/来源门禁、假设/反证/验证/不足、
报告/历史、取消/deadline/预算/有限重试、关闭/恢复、备份/恢复、迁移验证、离线评测、独立安装与交付证据。

未实现但不属于当前承诺：跨任务 Memory、RAG、MCP、动态插件、任意代码/网络工具、多租户鉴权、前端 UI、自动生产修复、在线 schema 降级。
相关执行接口白名单/能力门禁拒绝；计划本体冻结，模型可用已取得证据选择后续动作，不宣称无限自主重规划。

## 13. 外部真实环境验收状态与已知风险

| 条件 | 当前状态 | 影响/处理决定 |
|---|---|---|
| 真实模型/留出集/价格/tokenizer | 未提供授权和凭据，未调用 | 不给准确率/成本成绩；保留 comparison-v1 接口；外部受控验收必需 |
| 五类真实数据源 | 仅 loopback 协议替身 | 版本/标签/分页/鉴权/脱敏与时间边界需真实只读授权；不能称已连接生产 |
| Linux 内核隔离/后代/pidfd/FD/信号 | 模拟边界+少量自有临时进程测试，未完成独立内核验收 | 在独立获授权实验机执行原始套件；不启动生产 Supervisor，不冒充真实隔离通过 |
| 部署/管理员审计 | 未授权、未执行 | 候选静态 pins 不是管理员认可；旧 Phase612 升级器只支持其历史链，1.0 用离线 wheel/备份流程 |
| 上游依赖供应链 | 本地重封装清单与哈希，未验证上游签名 | 目标使用批准源或经审计离线依赖；禁止把本地缓存当供应链证明 |
| 硬件掉电/文件系统诚实 fsync | 未做物理实验 | 本地故障注入验证协议，不证明硬件；网络盘/特殊文件系统需另验 |
| pre-loop Thread.start/DNS 与第三方 coroutine | 外部监督仍必需 | Python 原语无绝对有界保证；工具/Provider 有本地限制，无法确认时保留责任，不自动清 UNKNOWN |
| 数据保留 | 无自动 TTL/清理 | 操作者监控磁盘；正常关闭后备份归档；不得删活锁/槽/证据掩盖资源责任 |
| 计划冻结/有限额度 | 非阻断 P2 产品范围 | 保持拒绝不支持的重写；长上下文明确失败，不截断伪装成功 |

外部条件不阻断本地工程收尾，但阻断对真实环境/生产质量的认证。可执行命令和所需记录见 docs/EXTERNAL_ACCEPTANCE.md。

## 14. 必要操作

所有命令在批准的独立目录执行，示例路径不是本轮已执行的生产部署。前台服务用正常 SIGINT 请求关闭，超时不能记作通过。

```bash
timeout 60s python3.12 -m venv /workspace/atp-venv
timeout 120s /workspace/atp-venv/bin/python -m pip install --no-index --find-links /path/to/delivery/wheelhouse /path/to/delivery/agent_task_platform-1.0.0-py3-none-any.whl
timeout 30s /workspace/atp-venv/bin/python -m pip check
timeout 30s /workspace/atp-venv/bin/atp init-config --output /workspace/new-config
timeout 120s /workspace/atp-venv/bin/atp local-check --output /workspace/new-check
timeout 180s /workspace/atp-venv/bin/atp evaluate --output /workspace/new-evaluation.json
```

编辑导出的 product.example.json：独立私有 data_dir、审阅后的 source_root/files/project/alias、Provider HTTPS/model、明确环境变量名、可选价格与降低后的预算。
密钥通过批准的 secret 机制显式设置 ATP_API_TOKEN / 配置的模型变量，不写 JSON/命令行/日志。

```bash
timeout 30s atp validate-config --config /private/product.json
# 仅外部授权及独立隔离验收后前台启动；单 worker，不 reload
atp serve --config /private/product.json --port 8000
# 来源采集是操作者入口，Agent 不可调用
timeout 45s atp collect --config /private/sources.json --output /workspace/new-reviewed-collection
```

所有 HTTP 请求带 Authorization: Bearer（在私有客户端注入，禁止记录凭据）。
GET /health、/snapshots；POST /events 的 JSON 包含 project_id、snapshot、incident（<=512 UTF8 字节）、idempotency_key、time_window，及 incident_scope。
示例事件：`{"project_id":"local","snapshot":"incident","incident":"调查错误与反证，不执行修复","idempotency_key":"incident-001","time_window":[1800000000000000,1800000060000000],"incident_scope":{"service":"sample"}}`。
GET /tasks?project_id=local；GET /tasks/ID?project_id=local；GET /tasks/ID/report?project_id=local；POST /tasks/ID/cancel?project_id=local。
先调查 error_code、attempt dispatch/result、budget unknown_reserved、slot/cleanup；cancel 请求成功不等于远端已停止。

正常停止并确认无未知本地责任后：

```bash
timeout 60s atp backup --data-dir /workspace/runtime --output /private/new-backup.zip
# 仅空的原路径、明确归属；不覆盖现有数据
timeout 60s atp restore --data-dir /workspace/runtime --input /private/new-backup.zip
```

重启使用同配置/源目录，查询既有任务/报告 hash，不能因重启重派未知请求。
升级为停止→备份→新 venv 安装→静态校验→受控启动；回滚代码或完整备份恢复到空原路径，不在线降级/改 checksum。
安装失败只处理本轮新建且确认未运行的 venv，保留业务目录；关闭未知不得删锁/删槽强行恢复。
完整操作手册另交付 PRODUCT_DELIVERY.md、QUICKSTART.md、README.md 和 EXTERNAL_ACCEPTANCE.md。

## 15. 交付目录与精确校验

交付根：`/tmp/atp_final_delivery/`。

| 文件/目录 | 内容与核对 |
|---|---|
| AgentTaskPlatform-1.0.0.zip | 216 个明示源码/测试/合成 fixture/文档成员；ZIP 实际打开、CRC、路径/成员/hash 核验 |
| agent_task_platform-1.0.0-py3-none-any.whl | 实际构建的运行包、8 SQL、模板/约束/QUICKSTART/share 操作文档 |
| FINAL_QUALITY.md | 与仓库及 source ZIP/wheel 内报告相同 |
| DEPENDENCIES.json；wheelhouse/ | 17 份运行依赖版本、来源、大小、SHA256；不含上游审计声明 |
| TEST_RESULTS.json；validation/ | 全部命令、超时、耗时、失败/成功日志、基线与变更清单 |
| INSTALL_ACCEPTANCE.json | 安装导入路径、无系统/user site/仓库依赖、资源逐字节核验 |
| HTTP_ACCEPTANCE.json；HTTP_REPORT.md | 实际安装后 HTTP、取消、重启、备份恢复验收 |
| MECHANISM_RESULTS.json | 原 28 案例逐引用/范围/因果/UNKNOWN/恢复证据 |
| docs/ | 所有必要操作/外部验收手册 |
| PACKAGE_AUDIT.json；ARTIFACTS.json；SHA256SUMS | 实际成员审计及每个交付文件的字节大小/SHA256 |

报告自身同时嵌入 wheel 和 source ZIP；把包最终 hash 再写回本报告会形成自引用。
因此包和报告的**最终精确大小与 SHA256 以外置 ARTIFACTS.json/SHA256SUMS 为准**，本报告不虚构自包含摘要。
可执行 `sha256sum -c SHA256SUMS`，逐项核对；最终交付回复也给出核心文件的准确值。
源码不含 .git/.venv/venv/__pycache__/.pyc/.pytest_cache/构建缓存/临时日志/.aws/.codex/用户配置/用户快照/密钥或私钥。
只保留明确合成的 tests/fixtures 标准答案，未删改案例。交付 wheelhouse 的公开 CA bundle 属依赖，不是用户证书或私钥。
开发临时 venv/DB/构建记录原始工作树在封包后移到交付目录之外，不作为交付文件。

## 16. 最终停止条件

所有本轮已发现且可在本地修复的阻断问题已处理；主回归/实际安装/仓库外 HTTP/打包审计均有可核验记录。
剩余范围限制和外部条件逐项列明，没有把未完成能力说成完成。用户已有修改保留，无真实部署目录操作，无 commit/push。
**最终结论：本地候选产品工程收尾完成，可进入受控真实环境验收。**
