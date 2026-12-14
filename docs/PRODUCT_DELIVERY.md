# AgentTaskPlatform 第一版交付说明

最终状态与实际验收记录以仓库根 `FINAL_QUALITY.md` 为准；本文件为操作手册。

当前交付是本机单操作者、只读快照调查产品候选版本。Runtime 与新增产品层等待独立源码审查；真实 Linux、真实模型、真实数据源和真实安装尚未验收。本文命令是后续操作者流程，本轮没有启动服务或访问生产系统。

## 实际架构与边界

`atp serve` 在事件循环之前解析配置、解析固定模型地址、创建 TLS 上下文、打开 Database writer、导入已审阅快照、预启动固定 RepositoryIO 和 Runner creator。全部完成后才允许 READY。Python Thread.start 和 DNS 初始化没有公开的有界返回保证；外部进程监督只能使启动失败可见，不能中断已阻塞的 Python 调用。

链路：本机认证 API → TaskRepository 持久接纳/幂等/容量 → ProductHost 扫描 → RuntimeEngine → ModelGateway 预占/单次许可 → OpenAIAdapter → 严格 decision-v1 → ToolService → 固定 Runner/worker → 父进程来源重算 → Evidence/检查点 → 事务内报告门禁 → JSON/Markdown 查询。

数据库是事实源，产品层没有第二套任务状态机、内存队列或临时成功标记。queued/running/completed/failed/cancelled/timed_out 沿用领域状态；UNKNOWN 是执行/所有权状态，不能直接回退为 ready/free。进程中断后持久结果复用；已派发但无结果的模型调用保留未知成本并拒绝重复派发。逻辑终态与 draining 资源槽相互独立。

Engine、RepositoryIO、Session 只支持单事件循环线程。Database writer 在事务开始责任领取前检查当前 Engine authority，命令租约防止归属切换。STOPPING 之前领取的单个事务可完成；之后的新业务命令、permit 消费、模型/工具 dispatch 被拒绝。UNKNOWN 同时拒绝业务与收尾 IO。外部控制只允许固定 TaskRepository 的项目登记、提交、领取、取消及 queued deadline 处理；最后两者不能创建 attempt。

模型、日志与快照都不可信。工具只读固定白名单文件；没有 shell、任意 URL、动态插件、应用代码执行或自动生产修复。工具可信实现仍依赖 Runner 的 Linux 回收保证，尚未获得本轮真实 Linux 验证。本地 API 令牌是单操作者访问控制，不是多租户权限系统。

`app/` 为旧参考原型，具有非持久后台任务与弱证据行为，**不属于本版产品启动链**。`atp` 入口只导入 `agent_task_platform.product`；不得将 `uvicorn app.main:app` 当作本版运行方式。

## 安装与配置

环境：Linux、Python 3.12+，单 worker。不得使用 reload 或多 worker。先完成独立审查与隔离验收，再在批准的工作目录执行：

```bash
python3.12 -m venv /path/to/atp-venv
/path/to/atp-venv/bin/pip install -c /path/to/AgentTaskPlatform/config/python312-linux.constraints.txt /path/to/AgentTaskPlatform
```

包包含 SQL 迁移，首次打开新库会校验并事务迁移。旧原型 `data/platform.db` 明确禁止作为业务库。依赖版本范围见 pyproject.toml，constraints 记录本轮实际测试版本；没有宣称供应链哈希验证或跨平台兼容，正式发布仍需在目标环境验收 wheel/依赖哈希。

复制 `config/product.example.json` 到仓库外的私有配置文件：

- data_dir：独立工作目录，权限 0700；不要放到源码树、共享目录或真实部署目录。
- snapshots：操作者预先指定 alias、project、source_root 和相对文件清单。请求只能选 alias，不能提供路径。reviewed=true 表示操作者确认合成或已脱敏；不是自动隐私证明。
- provider：HTTPS 地址、模型名和 api_key_env。仅 loopback 允许 HTTP。不跟随重定向、不使用环境代理，运行时不重新解析 DNS。地址改变应停止并重新准备宿主。
- API 令牌通过 ATP_API_TOKEN（至少 24 字符）读取；模型密钥通过 ATP_MODEL_API_KEY 或配置的环境变量读取。不要写入配置、命令行、报告或日志。
- prices 可省略，此时费用为 unknown，不能说免费。可指定 version、uncached_input_per_million、cached_input_per_million、output_per_million，单位为 nano-USD/百万 token。价格由操作者提供并冻结，不冒充供应商价目表。
- 请求输入预占使用 UTF-8 字节上界（包括封装余量），不是精确 tokenizer。单次输入硬上限为 6144，始终与 profile/窗口较小者取最小值；更大的 profile soft limit 不构成提额。System Prompt、所有历史消息、工具定义和全部证据内容均计入。部署必须确认所选 provider 的分词不超过该上界；真实 usage 决定观测结算，缺失 usage 保留未知额度。未提供可信价格/usage 时不能宣称精确成本。

配置校验只做静态检查，不打开 Database、不解析 DNS、不访问模型：

```bash
atp validate-config --config /private/atp.json
atp serve --config /private/atp.json --port 8000
```

仅监听 127.0.0.1。默认无公网、无共享租户、无跨主机控制端口。前台宿主的常规停止会触发 ASGI lifespan，先停止接纳、等待共享关闭责任、收束 Runtime 与 IO，再关闭 writer 和 FD。若关闭失败，不得用删锁文件、清槽或清 UNKNOWN 强行恢复。

## 使用

所有 API 请求携带 `Authorization: Bearer <本地令牌>`。下面只描述接口，令牌不得保存到版本库：

| 接口 | 用途 |
|---|---|
| GET /health | READY、Runtime 状态、只读模式、费用来源；不宣称 provider 已验通 |
| GET /snapshots | 已授权 alias、project、snapshot_id |
| POST /events | 提交 incident、project_id、snapshot、idempotency_key、可选 time_window |
| GET /tasks?project_id=... | 最近历史记录，limit 1～100 |
| GET /tasks/{id}?project_id=... | 状态、错误码、模型尝试、工具记录、证据、预算、报告 |
| POST /tasks/{id}/cancel?project_id=... | 持久取消意图；已开始请求可能仍有未知外部结果 |
| GET /tasks/{id}/report?project_id=... | 不重新调用模型的 Markdown 报告 |

事件 JSON 示例：

```json
{"project_id":"example","snapshot":"incident-snapshot","idempotency_key":"incident-001","incident":"部署后错误率升高，请调查证据与反证，不执行修复。","time_window":[1800000000000000,1800000060000000]}
```

新事件与 Runtime/report scope 统一最多 512 UTF-8 字节（原文计数，不截断）；API body 最多 8192 字节。超长事件在事务与槽领取前返回 400/INCIDENT_SCOPE_TOO_LARGE。相同 project+幂等键+输入返回同一任务；不同输入返回冲突。最多两个 active/draining 槽和 20 个等待位置。客户端断开不会撤销持久调查。

## 数据源与工具

诊断工具包括 query_logs、query_metrics、query_traces、query_deployments、service_info、verify_hypothesis；继续提供原 read_file/read_config。新能力显式开启 diagnostic-replay-v1/CP-v4，不改变 CP-v1/v2/v3 的根因禁令。

metrics/traces/deployments/service/verification 使用 `observations/*.jsonl`，每条记录必须具有 kind、timestamp_us、service、source。日志使用 logs/*.jsonl，具有 timestamp_us/request_id/message。工具输入固定 path/start_line/end_line 或日志时间窗与过滤参数；每次调用独立 attempt_id、超时、结果分类、来源 hash、范围和 acquired_at 入库。失败不可视为空结果。

真实系统接入是**操作者显式采集 → 人工脱敏审阅 → 导入快照**，Agent 无权调用采集器或任意网络：

```bash
atp collect --config /private/sources.json --output /workspace/new-collection
```

配置样例 `config/sources.example.json`：Loki query_range、Prometheus query_range、Tempo search；部署和服务信息使用固定 GET /deployments、GET /services/{service} 规范化 JSON。查询和地址由操作者配置，非模型参数。时间窗不超过一天；单响应 1 MiB，最多 1000 条标准化记录。响应 hash、采集时间、来源保留；采集失败不发布可导入快照，空成功单独标注，需审阅 collection.json。真实服务鉴权、分页/截断和具体版本兼容性必须使用获授权环境验证，本轮只做模拟响应测试。

## 报告与因果边界

事实文本必须是已取得、已进入当前上下文的精确来源摘录，不能把模型文字升级为事实。假设包含 support_refs、counter_refs、missing。建议始终 not_executed。

root_cause_supported 仅表示**来源中的成对受控重放支持**：匹配 cause_id、唯一实验标识、明确改变变量、其他条件一致，至少 10 次，baseline/control 失败率≥80%，干预失败数为 0。验证引用必须出现在支持证据中，已取得的显式反证不可遗漏。验证器检查来源和实验结构，不证明数据生产者诚实，也不证明真实生产因果。普通字段相等和相关性不能跨越该门禁；缺少重放证据输出 insufficient_evidence/UNKNOWN。

## 案例与评测

```bash
atp cases --output /workspace/new-cases
timeout --signal=TERM --kill-after=5s 180s atp evaluate --output /workspace/results.json
```

10 种机制：监听不可用、schema 错配、deadline/处理耗时、数据库池耗尽、缓存代次、上游故障、内存限额、部署路由回归、顺序 fanout、cache miss 与连接池组合。每个案例生成完整证据和缺失因果验证两种版本；公开快照与 scoring.json 物理分离，标准答案不传入模型。

内置评测是 deterministic ReferencePolicy + simulated OS boundary；实际执行本地机制、快照导入、模型决策协议、工具 JSON、来源复核、预算与 Database 事务。不是 LLM 能力成绩，也不是 Linux 进程实验。指标含根因/UNKNOWN 正确率、错误根因、引用可追溯率、证据充分性、耗时、模型/工具调用、合成 token 单位、未知费用和关闭重开恢复。人工与普通 LLM 对照尚无数据，必须保持 null。

## 运维、备份与恢复

保持配置与密钥在私有目录，数据权限 0700，业务库/归档 0600。历史证据和快照不原地修改。异常日志只记录结构化类别，不保存原始 Provider 错误体或密钥。任务失败查看 error_code、attempt dispatch/completion、预算 unknown_reserved 和槽状态；不要以 completed 推断远端费用已结清。

维护工具不会停止服务。停止产品并确认无未知本地责任后，备份会获取同一 inode 的排他锁；活实例存在则拒绝：

```bash
atp backup --data-dir /workspace/runtime --output /private/backups/new.zip
atp restore --data-dir /workspace/runtime --input /private/backups/new.zip
```

备份仅包含一致 SQLite 副本和明确注册的来源快照，不包含密钥/配置。恢复要求原路径为空；校验文件清单/hash/路径/压缩大小/DB 完整性后原子发布整个目录。拒绝非空目标、路径逃逸和符号链接。生命周期锁、外部进程和供应商未知费用不在归档中；不能通过恢复备份消除这些责任。存在未确认进程时必须等待获授权的 Linux 清理验证，禁止把备份当作清槽手段。

升级：停止接纳并关闭 → 排他备份 → 在新 venv 安装候选版本 → 静态配置检查 → 独立授权的启动验收。迁移 checksum 不匹配立即停止；不得重写已执行 SQL。回滚优先换回旧代码；若发生不可逆 schema 变化，使用匹配旧版本的完整备份恢复到空的原路径，禁止在线降级覆盖数据库。安装失败只删除本轮新建且确认未运行的 venv/临时文件；初始化 UNKNOWN 时保留资源归属与诊断，不删除业务目录。

## 验收尚需外部条件

1. 独立审查 Runtime 两处修复以及 CP-v4、Provider、产品宿主、采集/备份代码。
2. 独立授权的 Linux pidfd/waitid/PDEATHSIG/WNOWAIT/PGID/后代回收/FD/pipe/崩溃恢复验证；本轮禁止执行。
3. 可用 Provider 地址/模型/凭据、分词上界确认、价格和数据出站授权，完成真实模型与格式成功率评测。
4. 脱敏数据与只读数据源凭据，验证 Loki/Prometheus/Tempo/部署/资产接口实际兼容性。
5. 人工基线、普通 LLM 对照与生产验收操作者；没有这些结果不发布质量提升声明。

在以上条件补齐前，产品是源码与离线验证完成的候选交付，不能宣称已生产验收或已批准真实隔离实验。

## 候选审查修订：故障范围、关闭与验证边界

事件可增加 `incident_scope`，只接受 `service`、`environment`、`instance`、`revision`。
`time_window` 仍是事件顶层字段。project、snapshot、来源集合由宿主从授权快照绑定，
模型不能提供或修改。为了兼容旧调用，未提供 service 时仅在已审阅快照具有唯一实际
service 时推导；多服务或身份未知时不推导。时间窗缺失时不能给出受支持根因。
例如：`"incident_scope":{"service":"checkout","environment":"staging","revision":"r17"}`。

任务输入冻结上述结构，CP-v4 配置记录范围 hash。证据保留原始记录及来源 hash，
适用范围从这些字节提取；未知/不匹配记录标记 background_or_unknown，仍可展示和讨论。
所有根因支持引用须匹配原始 project/snapshot、实际 service、来源及事件时间窗；
事件提供环境/实例/版本时也须匹配。显式回放 applicability 只能缩小范围。
报告提交及 CP-v4 恢复再次验证原始范围；旧 CP-v4 缺少范围证明的根因不被自动追认。
CP-v1/v2/v3 的能力门禁不变。来源身份仍依赖操作者审阅，不代表已验证生产事实。

前端请求在首次 await 前登记独立责任。关闭冻结前端接纳，等待全部已登记请求，
关闭并确认前端 IO，然后收束 Engine、释放 Database 归属，最后经预先准备的专用
维护 IO 关闭 Database 并关闭维护 IO。请求或关闭等待者取消不丢弃底层责任；
前端提交 UNKNOWN 会阻止进入 Engine 释放阶段，不通过清除 UNKNOWN 恢复。

指标 schema_version=2 保留原始 labels、稳定 series_id、响应摘要、requested_service、
实际 service 及 identity_status。缺失或互相冲突的服务标签产生未知身份，不复制请求服务。
日志/调用链同样保留响应实际身份；旧格式的有效记录继续可读。

Provider 自动重试矩阵：完整 HTTP 429 是 RETURNED/retryable，交给持久 continuation，
同一步最多三次，受总预算、deadline 和取消约束；401/403 是 RETURNED/不可重试；
5xx、传输错误、发送后超时均为 UNKNOWN/不可自动重试。完整 503 也不证明供应商
未执行推理，不能为可用性而改成安全重试。adapter 本地取消/deadline 拒绝不会发送
HTTP，但已有 dispatch intent 的未知成本仍保守保留。attempt、begin_retry、
continuation_refused 和任务 error_code 记录次数及停止原因。

评测新增八类困难样本：错服务、错时间、干扰、冲突、假设错配、部分证明、范围未知、
不能确定唯一根因。独立判分读取实际来源字节、hash、范围及私有预期，分别给出引用存在、
来源可追溯、范围适用、结论支持和反证处理；错误根因率覆盖全部样本。
证据充分性还要求实际采集覆盖及适用验证，不能由是否输出根因替代。
ReferencePolicy 仍是读取公开 cause_id 的协议/规则机制回归，不测量自主模型推理。
100% 来源可追溯不代表 100% 证据正确。新结果单独保存，不覆盖历史实验记录。

备份先写同目录私有临时归档，关闭 ZIP、flush/fsync 文件，经不覆盖的硬链接发布后
fsync 父目录。恢复先验证、写入暂存文件，fsync 全部文件和从内到外的目录，再 rename，
最后 fsync 父目录。返回值分别标明 validated、published 和 fsync_completed；任一步
失败均抛错。发布后屏障失败保留完整目标并拒绝覆盖，须由操作者检查，不能自动重放覆盖。
文件系统/磁盘若不诚实实现 fsync，或涉及网络文件系统/掉电硬件缓存，本地测试不能证明
持久性；本轮没有进行断电、真实部署或 Linux 隔离实验。

Markdown 报告确定性展示事实、假设、支持/反证、验证引用、未知项、建议、来源及原文，
转义模型/用户 Markdown 和 HTML，并显示平台的生产因果未认证限制；不再次调用模型。


## 最终质量收尾补充

最终 A—I 核对与修复记录见 `docs/FINAL_QUALITY.md`。历史验证文件保留，不作为当前源码的重新验证。

`diagnostic-excerpt-v1` 模型上下文保留所有取得的原文、完整证据 ID、路径、行号、类型及适用性，
只省略重复的数据库身份元数据；工具的重复参数定义通过共享 Schema 表达。
写事务重新从原始证据及冻结 incident scope 构造相同投影，再绑定原始 view_hash。
不截断原文、不删除证据、不放宽 6144。CP-v1/v2/v3 和历史完整摘录包继续使用原契约。
任意实际上下文超过额度都会在 reserve/dispatch 前以 CONTEXT_BUDGET_EXCEEDED 拒绝，
不能保证任意长度的调查都在有界额度内完成。Adapter 的 HTTP 入口独立执行同一硬上限。

若供应商观测 token 超过预占上界，保存实际 usage/费用，标记预算 breach，停止后续业务调用。
attempt 记录 MODEL_INPUT_LIMIT；任务沿既有预算优先规则记录 BUDGET_EXCEEDED，不把已执行调用当作未发送。
usage 缺失继续保留 UNKNOWN，429 重试使用新 attempt 并受原 deadline 和总额度限制。

前端关闭对同一共享 drain 最多等待 10 秒；超时返回 FRONTEND_CLEANUP_UNCONFIRMED，
底层请求不取消、资源归属不释放，后续 close 继续观察原责任。等待者取消不改变该协议。

新标准化指标不能由顶层 service 覆盖原始 labels 身份；工具读取时核对 series_id、labels 和复制字段。
空/冲突标签仍是 UNKNOWN，保留原始内容及来源摘要。

目录创建重试会重新确认已有目录及父目录的 fsync，不把 exists 当作持久化凭据。
恢复发布前还核对数据库登记的 snapshot manifest/hash、root_ref 与归档成员完整集合，
即使归档自身摘要一致，也不能恢复与数据库快照登记不一致的数据。

Markdown 将换行、回车、制表符显示为 ⏎/␍/⇥，转义 HTML 实体和 Markdown 控制符，
避免来源文本伪装成报告标题；JSON 查询保留原始内容。


## 安装包独立操作入口

wheel 包含SQL、全部运行模块、资源模板及 share/agent-task-platform 下的文档。
`atp init-config --output /workspace/new-config` 从安装包导出模板/约束/QUICKSTART，不读密钥、不建数据库。
模板不会覆盖已有目录。配置支持可选 task_budget，只能降低产品既有限额；未知或非法预算在启动资源前拒绝。
API token要求至少24个可打印ASCII字符。validate-config静态拒绝非法Schema、重复JSON字段、路径和预算，不做DNS/HTTP。

`atp local-check --output /tmp/new-check` 是安装后的完整本地验收入口。它仅监听127.0.0.1临时端口，
使用真正的serve_host/ASGI生命周期、OpenAI兼容HTTP请求和5类数据源HTTP；
模型策略、数据和工具OS进程边界明确模拟。产物为acceptance.json和report.md，覆盖
幂等、3工具多轮调查、UNKNOWN、取消、历史、关闭重开、离线备份恢复和恢复后查询。
它不启动真实Supervisor、工具子进程、不访问外部地址或生产密钥。

网络地址在启动前固定，不跟随重定向/代理；禁止link-local/cloud metadata、multicast和unspecified地址，
包括IPv4-mapped IPv6。连接失败只在尚未发送请求前尝试下一个已解析地址；发送后不重放。
HTTP支持有界chunk扩展/非framing重复header；重复Content-Length/Transfer-Encoding拒绝。

数据保留默认无限期，保留DB、快照、证据、预算与审计，不做自动删除。操作者监控磁盘容量，
在完整关闭后备份归档，再按批准的保留策略管理旧归档；不能删除活跃槽、锁或UNKNOWN来腾空间。
当前没有跨任务Memory、RAG、动态插件、自动修复，也没有多租户鉴权。计划本身冻结，模型可按新证据
选择后续动作，显式重写已有计划会安全拒绝；不能把它宣传为无限自主重规划。

运行真实模型的本机探针与 `atp local-check` 是两条不同的验收路径。前者需已经运行且授权的回环模型端点，使用实际产品入口和一个生成案例，单独保存结果；后者不依赖模型文件并明确使用模拟。见[升级复验](RELEASE_VALIDATION.md)。
