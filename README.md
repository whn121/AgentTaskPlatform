# AgentTaskPlatform

面向开发与运维工程师的本机只读故障调查平台：持久事件接纳 → 有预算的多步调查 → 来源校验工具 → 可追溯证据 → 假设/反证 → 结构化 JSON 与 Markdown 报告。

当前为**待独立审查和真实环境验收的产品候选版本**。不自动修改生产环境，不执行修复命令。本机 Qwen3.5-4B 在受控 HTTP 503、连接拒绝和响应超时场景完成调查；生产数据源、服务级隔离和部署尚未验收。离线参考策略成绩不能代表真实 LLM 能力。

**本机模型验证：** [三类故障回放、缺证据、反例及跨项目取消联调](docs/LOCAL_REPLAY.md)。结构化模式默认关闭，样例检查结论与引用，不评估生产准确率。

**后端验收入口：** [并发幂等、项目范围、SQLite 重开](docs/TASK_INTAKE_CONTRACT.md)。本项目管调查任务的状态、恢复和证据；模型 API 网关的路由、配额和流式传输不在此项目重建。

**故障恢复验收：** [真实 SIGKILL 的四个恢复窗口，以及与 ModelGate 的本地 HTTP 联调](docs/DURABLE_DISPATCH.md)。

- 产品入口：`python -m agent_task_platform.product` / 安装后的 `atp`。
- 接口：事件提交、任务历史/状态、模型/工具记录、证据链、报告、取消、健康状态。
- 模型：配置化 OpenAI 兼容 Provider，密钥仅从指定环境变量读取。
- 数据：已审阅不可变快照；日志、指标、调用链、部署、服务信息与受控重放记录。
- Runtime：SQLite 检查点、幂等、容量、取消、deadline、有限重试、恢复和 UNKNOWN 保守门禁。
- 离线评测：10 种可执行本地故障机制，各有完整/缺证据版本，明确模拟模型与 OS 边界。

2026-12-14 复验及未通过项见 **[升级复验](docs/RELEASE_VALIDATION.md)**；历史交付见 [FINAL_QUALITY.md](FINAL_QUALITY.md)。

完整安装、配置、使用、数据源、升级、回滚、备份恢复和验收限制见 **[产品交付说明](docs/PRODUCT_DELIVERY.md)**。

```bash
# 使用已有开发环境做离线验证，不启动服务或真实工具子进程
 timeout --signal=TERM --kill-after=5s 180s \
   .venv/bin/python -B -m agent_task_platform.evaluation.run \
   --output /tmp/atp-evaluation.json
```

安装包内含配置模板、约束清单和操作指南，可在仓库外执行：

```bash
atp init-config --output /workspace/new-atp-config
atp local-check --output /tmp/new-atp-local-check
```

`local-check` 使用真实本地 API/Provider/数据源 HTTP 与 SQLite；模型策略、观测数据和工具
进程边界为显式模拟。不启动 Supervisor，不访问外部服务，不等同真实 Linux 隔离验收。
输出包含调查、证据、Markdown、取消、历史、关闭重开与备份恢复记录。

真实启动必须先完成独立源码审查及获授权的 Linux 验证：

```bash
atp validate-config --config /private/atp.json
# 后续获准启动时：atp serve --config /private/atp.json --port 8000
```

配置模板：[产品](config/product.example.json)、[只读采集器](config/sources.example.json)。
密钥只通过指定环境变量传递。默认单操作者、本机监听、只读调查，自动生产修复不在能力范围。

`app/` 是早期非持久参考原型，已退出产品启动链。历史 PRD 与首案包含未交付的 RAG、
Memory、留出评测和真实因果实验规划；本版不能据这些文档声称相应能力已经实现。

本轮新增浏览器工作台：启动产品后访问 `http://127.0.0.1:8000/ui`。
完整操作见 [UI_GUIDE.md](UI_GUIDE.md)，真实环境阻断及执行步骤见 [EXTERNAL_ACCEPTANCE.md](EXTERNAL_ACCEPTANCE.md)。
UI 通过现有认证 API 完成提交、调查、证据、根因、报告、历史和取消；真实能力验收状态保持独立。

## 本机真实模型试跑

可独立直连本机 llama.cpp，不需要 ModelGate。`python -m agent_task_platform.evaluation.local_model --endpoint http://127.0.0.1:8081/v1 --model <模型别名> --output /tmp/new-atp-model-run` 启动临时产品进程、提交明确标注的生成案例，并保留任务和失败证据。需要本机服务、Python 依赖与模型文件；生成案例不是生产数据，真实响应不等于完成调查。实际结果和复现参数见 [升级复验](docs/RELEASE_VALIDATION.md)。
