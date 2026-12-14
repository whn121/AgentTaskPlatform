# AgentTaskPlatform 1.0 UI 使用指南

本轮 UI 使用现有 FastAPI、原生 HTML/CSS/JavaScript，不需要 npm、前端框架或额外运行依赖。
UI 通过认证 API 访问调查业务；不连接数据库或直接查询数据源。
当前是本机单操作者候选版本；真实隔离、数据源、模型与测试部署尚被外部条件阻断，见 EXTERNAL_ACCEPTANCE.md。

## 安装与启动

Linux + Python 3.12+，在获授权的测试工作目录安装交付 wheel，使用专用虚拟环境。
生产启动前需先完成独立审查和真实隔离验收。不要使用旧 `app/` 原型入口。

```bash
python3.12 -m venv /workspace/atp-venv
/workspace/atp-venv/bin/pip install /path/to/agent_task_platform-1.0.0-py3-none-any.whl
/workspace/atp-venv/bin/atp init-config --output /workspace/new-config
```

编辑生成的 product.example.json：provider.base_url 为批准的 OpenAI 兼容 HTTPS 地址，model 为精确模型名；
api_key_env 指向安全注入的模型密钥变量（默认 ATP_MODEL_API_KEY）。api_token_env 默认 ATP_API_TOKEN，
从安全配置设置至少 24 个可打印 ASCII 字符的访问令牌；不要写入命令行、报告或配置文件。
配置 data_dir 为仓库外、归当前操作者所有、权限 0700 的专用目录；显式列出已审阅快照文件。
数据采集/导入及价格配置详见 docs/PRODUCT_DELIVERY.md、EXTERNAL_ACCEPTANCE.md。

```bash
/workspace/atp-venv/bin/atp validate-config --config /private/product.json
/workspace/atp-venv/bin/atp serve --config /private/product.json --port 8000
```

打开 `http://127.0.0.1:8000/ui`，输入 API 访问令牌，点击连接。仅监听 loopback，单 worker、不使用 reload。
公开 UI 外壳没有业务数据；业务 API 始终要求 Bearer token。令牌只保留当前页面内存，不写浏览器存储；
刷新页面后需重新连接。配置页只读显示安全字段，不能修改运行参数。
远程访问需管理员另行安排获授权的安全访问通道，本交付不开放公网监听。

## 完整调查流程

1. **总览**：检查服务就绪状态、运行模式、近期调查和活动任务数。快照已导入不等于真实源在线；
   数据源连接、只读身份与模型能力显示未验证，不能把运行 READY 当作外部验收通过。
2. **提交故障**：选择项目及已审阅快照，填写实际服务、可选环境、UTC 开始/结束时间和故障描述。
   时间必须有效且开始早于结束。环境未知时留空；后端根据实际来源校验身份与窗口。
   失败重试复用幂等标识，变更输入会生成新标识。
3. **调查任务**：查看 queued/running 等真实状态、事件、当前记录、模型/工具尝试、错误码与耗时。
   没有百分比估算。活动任务每 4 秒刷新一次，可手动刷新。
   点击取消调用真实 POST cancel；请求送达后仍需等待后端 cancelled 终态。
4. **证据**：按日志、指标、调用链、部署、服务信息或回放筛选。每条显示 evidence ID、项目、snapshot、
   来源路径/hash、实际来源身份与时间范围、范围适用性、取得时间和原文。未知字段保持未知。
   背景或范围不符证据不能据界面存在就推断可支持根因。
5. **根因分析**：查看候选根因、支持引用、反证引用、验证引用、缺失证据和平台限制。
   `insufficient_evidence` 明确显示 UNKNOWN；尚无报告显示未知，不冒充成功。
   合法冲突回放阻断确定根因；来源回放支持不等于生产因果认证。
6. **调查报告**：显示 API 生成的完整 Markdown、来源链及 UNKNOWN。可复制或导出 Markdown；
   剪贴板权限不足时可手动选择文本或导出。原始来源与模型文本以纯文本展示，不执行 HTML。
7. **历史记录**：显示当前项目最近 100 条任务，点击查看详情。详情 URL 保存 task/project；刷新后重新连接可恢复选择。
8. **配置与健康**：查看后端运行状态、模型配置名、各类未验证连接状态以及已导入快照身份，不显示密钥。

加载、无任务、无证据、无报告、401、403、404、409、429、503 与请求超时均有明确提示。
网络错误或请求超时后先刷新核对状态，再决定重试。没有已接纳报告时导出只包含“尚无报告”状态，不能当作根因报告。

## 本地验证与边界

`atp local-check --output /tmp/new-local-check` 验证本地 HTTP/SQLite/取消/恢复，明确使用合成模型和数据及模拟 OS 边界。
浏览器联调入口：

```bash
python -B scripts/ui_acceptance.py --output /tmp/new-ui-check
```

可选浏览器验证工具需由验证者在临时环境提供 playwright + Chromium；不属于产品运行依赖。
本轮记录及截图见 docs/validation/final-1.0，具体成功/失败次数见 TEST_RESULTS.json。
浏览器联调有真实页面、API HTTP、SQLite 与取消请求，但模型/数据及 OS 工具边界是显式模拟，不能算阶段 2–4 真验收。
停止前台服务用 Ctrl-C，等待有序关闭。备份、恢复和异常关闭限制见 EXTERNAL_ACCEPTANCE.md；不要删除数据或清理 UNKNOWN 状态强制启动。

调查进度显示实际持久化的模型/工具尝试、派发及完成状态、已记录耗时和预算余额。`unknown` 表示不能确认外部操作到底是否执行，不是可以安全重试的信号。展开审计事件可查看后端顺序；无已通过后端门禁的报告时不显示虚构结论。
