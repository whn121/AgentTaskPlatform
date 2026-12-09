# AgentTaskPlatform 1.0 外部验收（本轮）

本轮真实隔离、真实数据源、真实模型、独立测试部署均为 **BLOCKED**。
现有历史报告不是本轮凭据。只读检查证据：`docs/validation/final-1.0/environment.json`。
当前 Ubuntu 24.04.4 / WSL2 Linux 6.6.114.1 / x86_64 / Python 3.12.3；可见 cgroup v2
cpu/memory/pids 等控制器，不代表获得委派权限或已验证隔离。未访问或修改生产部署路径。

## 阶段 2：真实 Linux 隔离 — BLOCKED

缺少专用 VM/测试机地址、授权记录、管理员及 cgroup 委派。当前主机未获实验授权。
需要：可销毁 Linux VM、Python 3.12+、cgroup v2 cpu/memory/pids、pidfd_open/waitid、独立 UID、
管理员审计与 root 安装授权、重启/杀进程授权、快照恢复渠道和保存证据的目录。
实际隔离机制尚未使用；预期机制为项目已有 broker + UID 权限 + cgroup + pidfd + 进程组。

仅在管理员明确授权的独立实验 VM 中，先审查 `docs/PHASE5_ISOLATION.md`、
`scripts/install_isolation.py`、`scripts/verify_isolation_host.py` 与源码，并由管理员完成实验部署。
现有安装器使用固定系统路径，因此**本轮未运行**，不能把普通主机作为替代。
可执行验收入口（仅在上述 VM 的管理员会话）：

```bash
timeout --kill-after=10s 300s /usr/bin/python3 -B scripts/verify_isolation_host.py > /private/lab-isolation.log 2>&1
```

保留真实命令退出码（timeout 的 124/137 不算通过）、`uname -a`、`/etc/os-release`、
`/proc/self/cgroup`、控制器及挂载权限、部署 hash 和实验前后进程/cgroup/FD 计数。

| 实验 | 操作/预期 | 当前实际/退出码 |
|---|---|---|
| 权限及 IPC | 现有 verify 01/04/09–11；越权读和伪造权限必须拒绝 | BLOCKED / null |
| 生命周期及取消 | verify 02/03；终态必须与空 cgroup 一致 | BLOCKED / null |
| 父进程、管理进程崩溃 | verify 05/06；重启前排空遗留组，不重复调查 | BLOCKED / null |
| 后代逃逸 | verify 07/08/12；setsid 后代仍归组，清理失败阻断评估 | BLOCKED / null |
| timeout/启动失败/异常退出 | 审阅 tests/control/test_tools_processes.py 后在 VM 运行该模块 | BLOCKED / null |
| pidfd/waitid | VM 中记录 pidfd、waitid、重复回收和 PID 复用压力结果 | BLOCKED / null |
| FD/管道泄漏、并发 | VM 中反复运行并比较 /proc/PID/fd、cgroup、资源基线 | BLOCKED / null |
| VM 重启恢复 | 保存运行中任务后重启 VM；核对 DB 终态、所有后代和费用预占 | BLOCKED / null |

现有入口不覆盖所有内核/硬件行为；FD 长期压力、PID 复用、并发越权、VM 重启必须补充独立实验记录。
没有失败修复记录，因为未执行真实实验。普通单元测试和 local-check 不计此阶段成绩。

## 阶段 3：五类真实只读源 — BLOCKED（0/5）

已有 Collector：Loki query_range、Prometheus query_range、Tempo search、规范化 deployments/service JSON。
复用 `config/sources.example.json`；`.invalid` 是模板，不进行猜址或探测。
每类必须由服务管理员提供实际 HTTPS base_url、产品版本、只读身份及权限说明、已批准查询范围、
故障服务/environment/instance/revision、微秒 UTC 窗口和实际来源名称。

| 类别 | 缺少配置 / 环境变量 | 所需权限 | 连接状态 / 只读权限 / 身份验证 / 时间验证 / 来源验证 / 错误处理 / 结论 |
|---|---|---|---|
| Logs | sources[kind=logs].base_url/query/token_env；ATP_LOGS_TOKEN | Loki 目标租户查询 | BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED |
| Metrics | sources[kind=metrics].base_url/query/token_env；ATP_METRICS_TOKEN | Prometheus 目标项目查询 | BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED |
| Traces | sources[kind=traces].base_url/query/token_env；ATP_TRACES_TOKEN | Tempo 目标租户 search | BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED |
| Deployments | sources[kind=deployments].base_url/token_env；ATP_CHANGES_TOKEN | GET /deployments 目标项目 | BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED |
| Service Info | sources[kind=service].base_url/token_env；ATP_INVENTORY_TOKEN | GET /services/{service} | BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED / BLOCKED |

```bash
timeout --kill-after=5s 45s atp collect --config /private/sources.json --output /workspace/new-collection
```

从安全配置注入 token，不在 shell 参数或日志中显示。采集器只发 GET，不能据此证明账号没有写权限；
必须附服务方只读角色/ACL 证据，禁止通过尝试生产写入验证。
每类单独配置运行，避免一个源失败阻断其他源；保留 collection.json、响应 hash、结果字节及退出码。
管理员在专用测试端点提供 401/403、超时、服务不可用、空集、截断/不完整响应和错误服务/环境/时间数据，
逐项验证失败不会生成可信调查证据。不能对真实业务服务注入故障。

采集产物需人工脱敏审查，再通过产品配置导入不可变快照；项目/snapshot 在导入时绑定。
请求 service 不等于返回身份。没有环境/revision/instance 的响应保持未知，不能声称这些字段通过验证。
响应 hash 仅证明字节关联，不能认证服务方事件真实性。当前无真实连接、ACL、时间或来源验收记录。

## 阶段 4：真实模型与留出评测 — BLOCKED

缺少 `provider.base_url/model/api_key_env`、`ATP_MODEL_API_KEY`、`ATP_API_TOKEN`，及私有独立留出案例。
`ATP_MODEL_BASE_URL/ATP_MODEL_NAME` 是 ProviderConfig.from_env 的替代接口；产品 CLI 使用 JSON provider 配置。
真实执行还需要已授权出站端点、数据出站许可、精确模型版本、token 上界适用性、价格和独立评审者。
现有 Adapter：temperature=0、stream=false、json_object、单次 <=30s，调用受任务 deadline 和预算约束；
只有明确完整 429 可按有限策略重试，5xx/传输未知不自动重放；取消走真实模型任务取消机制。

新增入口（调用 ProductHost 配置的真实 Provider，不注入 ReferencePolicy 或 SimulatedTools）：

```bash
timeout --signal=INT --kill-after=30s 2400s python -B -m agent_task_platform.evaluation.heldout --config /private/product.json --manifest /private/heldout.json --output /workspace/new-heldout-run
```

manifest 是 heldout-v1 JSON：version、provenance（独立评审来源）、tuning_case_ids、cases。
cases 每项为 id、scenario、snapshot（配置 alias）、incident、time_window、incident_scope、scope_sources、answer。
answer 的结构见 `docs/EXTERNAL_ACCEPTANCE.md` 原有 comparison 接口：cause_id、expected_outcome、valid_experiments、counter_experiments、可选 reason。
scenario 必须覆盖 single_cause、similar_candidates、conflict、missing_evidence、cross_service、wrong_window、source_failure、unknown。
参考答案/manifest 放在所有公开快照目录之外；文件字节不得列入导入清单。训练/调试 ID 不得与评测 ID 重叠。
程序检查路径和 ID；内容未被泄露、训练污染、独立性仍须评审者证明，不能由程序自证。

每例保留原始 view（调查输出、引用、事件时间、错误、provider usage、预算）；独立 source judge 评判，模型不自行评分。
汇总准确率、引用来源正确率、充分性、错误结论、UNKNOWN 错误确定率、漏报/误报、完成率、平均/P95 耗时、
平均 token/成本、失败率及额外尝试。引用语义是否恰当须独立人工复核；来源可追溯率不等于语义准确率。
缺失 usage、价格、精确 provider 版本保持 null；成本按操作者价格估算，不替代账单。
真实模型自身能力与平台独立能力均未测；运行器只测组合能力，需普通 LLM/人工对照补足归因。
样本量少时不能形成稳定统计结论。当前样本数 0、所有真实模型指标 null。

## 阶段 5：独立测试部署 — BLOCKED

阶段 1 回归已通过，阶段 2–4 状态已明确；无独立部署机器/授权，因此仅审查 wheel/配置/维护入口。
不得在当前主机系统目录试装。全新 venv/本地 HTTP/SQLite 检查只作包及本地功能验证。
独立测试机需：可回滚 VM 快照、专用用户/空数据目录、批准依赖源、源码与安装包 hash、完整运行凭据及隔离授权。

1. 保存安装前 OS、依赖、路径、权限、进程/FD、磁盘、DB/schema 与 VM 快照；新 venv 安装交付 wheel，运行 pip check。
2. `atp init-config --output /workspace/new-config`，按 UI_GUIDE 配置只读源、模型、安全 token、预算，`atp validate-config --config ...`。
3. 前台 `atp serve --config ...`；验证鉴权、健康、提交、取消、超时、历史、报告、审计与正常关闭。
4. 核对数据目录 0700、用户/资源边界、schema 初始化；服务异常退出后重启，比较任务终态、来源 hash、attempt 和预算。
5. 停止并确认所有 owner/FD 已回收，`atp backup --data-dir ... --output /private/new.zip`；
   仅在原路径为空且离线时 `atp restore --data-dir ... --input ...`，比较报告 hash 与历史。
6. 在 VM 快照中测试升级、升级失败回滚及重复运行。旧 phase612 升级器不是 1.0 通用升级器；无支持的迁移链时该项 BLOCKED。
7. 重启恢复、运行中 cancel/deadline、错误配置、日志脱敏逐项留痕。卸载仅卸载专用 venv 中包，保留数据目录和备份，禁止自动删用户数据。

每项附命令、时间、预期、实际、退出码、前后状态及恢复证据；本轮全为 BLOCKED / null。
