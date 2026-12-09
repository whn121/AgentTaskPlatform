# 本轮交付记录

本轮完成可独立实施的产品候选代码、离线验证和交付文档；没有启动服务、真实 supervisor/工具子进程，没有访问生产数据源、密钥或真实部署目录，没有信号实验、commit/push。Runtime 与新增产品能力仍等待独立源码审查，本文不授予 Linux 验证准入。

## 现状与阶段

| 阶段 | 状态 | 实际范围 |
|---|---|---|
| Runtime 两处安全收尾 | 已实现且验证 | Task 绑定单次 exchange 票据；Writer NOT_ACCEPTED/ACCEPTED/UNKNOWN 证据与 Database 命令租约；纯模拟进程边界 |
| 事件到报告主链 | 已实现且验证 | 认证 API、持久任务、规划、有限工具、来源校验、假设/反证、源重放根因或 UNKNOWN；本地数据和模拟模型 |
| 真实模型 Provider | 已实现但未验证 | OpenAI 兼容请求、异步有界 HTTP、pre-loop DNS/TLS、错误/usage/取消、有限 Runtime 重试；真实请求尚未发送 |
| 本地诊断工具 | 已实现且验证 | 日志、指标、调用链、部署、服务信息、因果重放记录，共用 ToolService/Runner/Evidence |
| 真实数据源采集 | 已实现但未验证 | Loki、Prometheus、Tempo 与规范化部署/服务 GET；仅模拟响应，未连接真实环境 |
| 取消与恢复 | 已实现且验证 | 实际 SQLite 关闭重开、已存响应复用、dispatch UNKNOWN 不重放、活动调用取消；真实进程崩溃另行验收 |
| 十类案例 | 已实现且验证 | 10 种不同离散机制，完整/缺证据共 20 变体，公开输入与评分文件分离 |
| 离线评测 | 已实现且验证 | 20 次调查和 10 次持久结果后关闭重开；结果文件明确标记参考策略及 OS 模拟 |
| 人工/普通 LLM 对照 | 被外部条件阻塞 | 无人工分析记录或真实模型调用结果，保持 null |
| 安装与运维准备 | 已实现且验证 | wheel、本地临时目录安装、8 项 SQL 迁移、备份恢复、配置/使用/升级回滚文档；未在真实宿主安装 |
| 产品 API | 已实现且验证 | 进程内 ASGI 请求验证；实际端口监听和生产运行未执行 |
| 真实 Linux/部署验收 | 被外部条件阻塞 | 必须先独立源码审查，再取得明确实验与环境授权 |

旧 `app/` 原型保留只读，产品启动已切换到 `agent_task_platform.product`。没有将其非持久队列包装成持久能力。

## 本轮文件与目的

以下列出本轮直接改动，工作区原有的其余修改和未跟踪文件均保留。

| 文件 | 目的 |
|---|---|
| persistence/writer.py、database.py | 绑定 command/lease 的 Writer 提交证据；明确未接纳才回收租约；非法 deadline 在任何工作前拒绝 |
| runtime/io.py、isolation/session.py | exchange 票据绑定实际 Task/Engine/Session/作用域/attempt/task/project，初始化与模型用途分离，失效和一次消费 |
| persistence/repositories.py | openai profile 接纳；固定外部 queued deadline 控制，不开放任意命令或状态 |
| runtime/engine.py、repository.py | 显式诊断 opt-in，来源清单、report 校验、真实 usage 未知结算和历史恢复 |
| runtime/decisions.py | 新诊断工具与受控重放报告 schema；旧能力保持原限制 |
| runtime/storage.py、tool_checkpoints.py、diagnostic_checkpoints.py | CP-v4 冻结 capability，恢复时重验报告证据；CP-v1/v2/v3 不放宽 |
| tools/contracts.py、context.py、observations.py | 诊断工具 schema、参数/来源类别、严格记录校验、模型上下文与来源清单 |
| models/contracts.py、gateway.py、openai.py、http.py | Provider family、usage 来源、未知用量保留、真实请求实现与无运行期 DNS 线程路径 |
| budget/pricing.py | 整数 TokenPrice 语义；SyntheticPrice 保留兼容别名和原算法 |
| diagnostics/{records,report,collect}.py、__init__.py | 标准化来源、成对重放证据门禁、操作者只读采集器 |
| product/{config,host,api,__main__,maintenance}.py、__init__.py | 配置、pre-loop 初始化、持久调度/关闭责任、认证 API/CLI、备份恢复 |
| evaluation/{cases,reference,simulation,run}.py、__init__.py | 可执行案例、明确离线策略、共用模拟 OS 边界、实际评测产物 |
| tests/isolation/test_delivery_runtime.py | 授权继承/退出/用途/身份交错与 Writer 接纳、队列、UNKNOWN 回归 |
| tests/product/test_product.py | 主链、API、取消、关闭共享责任、实际库重开、未知用量、安装维护边界 |
| tests/product/test_provider.py、test_diagnostics.py | Provider 错误/取消/HTTP framing、数据源规范化与失败、因果门禁 |
| tests/control/test_models.py | 原模型测试夹具迁移到既有 pre-loop Database 初始化契约；保留原断言 |
| tests/control/runtime_simulation.py | 兼容导出共用的明确模拟 OS 边界，没有替换真实生产 Runner |
| pyproject.toml、run.sh | wheel/CLI/SQL 资源打包，显式配置的新产品启动入口 |
| config/product.example.json、sources.example.json、python312-linux.constraints.txt | 不含密钥的配置模板与实际测试依赖版本 |
| README.md、PRODUCT_DELIVERY.md、本文件 | 当前架构、安装/操作/风险/剩余验收与验证记录 |
| validation/delivery-offline-evaluation.json | 实际运行的 20 个案例及 10 次关闭重开恢复结果 |

## 状态机与自审边界

- Writer：NOT_SUBMITTED → NOT_ACCEPTED，或先 UNKNOWN → ACCEPTED。队列实际 append 前已持有证据；普通异常不能推断 NOT_ACCEPTED。ACCEPTED 的工作由 Future 和执行 finally 证明终止；真实部分提交未知继续阻止 Database close/归属释放。
- exchange：票据 active/unused → 单次 consumed，或 scope 退出 expired。领取 Task 必须等于当前 Task，并仍在原 owner 登记中；普通 create_task 继承 ContextVar 不能领取。初始化票据只发 init，模型票据只发匹配身份与已 dispatch attempt 的 complete。
- 产品初始化：STARTING → READY 或 UNKNOWN；异常宿主保留 bootstrap owner，可能已启动的线程不丢弃。关闭停止接纳并发布共享 Task，等待者 shield，成功阶段不重复释放；失败保留 owner，重试只调用原幂等/未知保守接口。
- CP-v4：只有显式 diagnostic-replay-v1 配置可恢复。报告根因绑定当前可见、已取得的 source replay 证据；报告恢复再次校验。普通日志/指标相关性不自动成为根因。
- 网络：配置地址在 pre-loop 解析，实际请求不使用默认 Executor 或 DNS。取消关闭本地 socket，不声称远程推理已停止/费用已知；无自动网络重试。429 交给 Runtime 的持久重试策略，传输不明继续 UNKNOWN。

保留 F1/F3/M1/M4/N2/N3/R1/R2/R4：未重写固定执行器关闭凭据、Writer 唯一启动、Database FD 唯一领取、Runner record/FD lease/publication_finished、pidfd/waitid、WorkerLifecycle/WNOWAIT/PGID。回归使用模拟进程边界，不能证明内核行为。

仍需独立评审的新面积：CP-v4、来源重放 gate、网络 framing、Provider usage 结算、产品宿主/关闭、采集器和归档路径。没有声称自审等同独立审查。原受管 Session admission=None 拒绝与 owned_task 启动前清理继续保留。

## 实际验证命令

所有测试均实际执行；定向与完整集合互相包含，不相加为独立测试数。完整日志保存在 /tmp/atp-delivery-*.log。

| 最终验证 | 结果 | 退出码 | 耗时 |
|---|---|---|---|
| 产品/Provider/诊断/Runtime 收尾定向 | 38/38，失败 0 | 0 | unittest 12.128 秒；命令 12.39 秒 |
| 统一相关回归 | 599/599，失败 0 | 0 | unittest 199.744 秒；命令 210.09 秒 |
| 十类机制、完整/缺证据版本 | 20/20；来源可追溯率 100%，错误根因 0 | 0 | 含恢复评测共 36.66 秒 |
| 已保存结果后关闭重开 | 10/10；各例总模型 attempt=4，工具 attempt=6 | 同上 | 同上 |
| 最终 wheel 构建 | 成功，含 SQL 包资源 | 0 | 0.76 秒 |
| /tmp 安装 wheel | 成功；安装包导入、8 项 SQL 和 Database 关闭验证通过 | 0 | 安装 0.44 秒；资源检查约 0.02 秒 |
| CLI help | 成功；没有服务启动副作用 | 0 | 小于 1 秒 |
| git diff --check | 通过 | 0 | 小于 1 秒 |

最终 wheel：`/tmp/atp-delivery-wheels-final/agent_task_platform-1.0.0-py3-none-any.whl`，SHA256 `768f6163ac64cafedc32b8b254581f4f740f49e57d1ec5283fcd57e1411d7771`。构建与安装不等于真实部署验证。

```bash
timeout --signal=TERM --kill-after=5s 120s /usr/bin/time -f 'ELAPSED=%e EXIT=%x' \
 env PYTHONPATH=tests/product:tests/isolation:tests/control .venv/bin/python -B -m unittest \
 test_product test_provider test_diagnostics test_delivery_runtime -v

timeout --signal=TERM --kill-after=5s 420s /usr/bin/time -f 'ELAPSED=%e EXIT=%x' \
 env PYTHONPATH=tests/product:tests/isolation:tests/control .venv/bin/python -B -m unittest \
 test_product test_provider test_diagnostics test_delivery_runtime test_runtime_boundary \
 test_runtime_permissions test_runtime_m_fixes test_runtime_fixes test_runtime test_session \
 test_migrated_entries test_runtime_persistence test_models test_tools_contracts \
 test_runtime_decisions test_investigation_contracts \
 test_foundations.TransactionFaultTests.test_bounded_writer_queue_retains_control_capacity \
 test_foundations.TransactionFaultTests.test_expired_queued_command_does_not_run -v

timeout --signal=TERM --kill-after=5s 180s /usr/bin/time -f 'ELAPSED=%e EXIT=%x' \
 .venv/bin/python -B -m agent_task_platform.evaluation.run \
 --output docs/validation/delivery-offline-evaluation.json

timeout --signal=TERM --kill-after=5s 60s /usr/bin/time -f 'ELAPSED=%e EXIT=%x' \
 env PYTHONPATH=/usr/lib/python3/dist-packages .venv/bin/python -B -m pip wheel \
 --no-deps --no-build-isolation --wheel-dir /tmp/atp-delivery-wheels-final .

timeout --signal=TERM --kill-after=5s 60s /usr/bin/time -f 'ELAPSED=%e EXIT=%x' \
 .venv/bin/python -B -m pip install --no-deps --target /tmp/atp-delivery-installed-final \
 /tmp/atp-delivery-wheels-final/agent_task_platform-1.0.0-py3-none-any.whl

git diff --check
```

首次扩大模型回归时 39 项失败均发生在旧 asyncSetUp 内启动 Database writer，尚未进入测试正文；已迁移到现有 preloop 夹具，未改断言。初次 wheel 构建缺少 venv setuptools；临时依赖下载遇 DNS 不可用，随后使用系统现有构建依赖完成 wheel。未读取或打印现有密钥。

## 真实性与剩余任务

| 层级 | 本轮证据 |
|---|---|
| Mock | Provider/数据源响应、HTTP stream、OS 进程/信号/pidfd/broker 边界；明确标记 |
| 本地可复现 | 实际运行十类机制、真实文件/hash/快照、SQLite 事务、认证 ASGI、备份恢复与关闭重开 |
| 真实模型 | 未请求；需要获准端点、模型/凭据、分词边界与费用配置 |
| 真实数据源 | 未连接；需要只读凭据、脱敏授权及实际版本兼容验证 |
| 真实 Linux | 未实验；需要独立审查后明确授权，尤其是子孙回收、FD/pipe、进程崩溃 |
| 真实部署 | 未操作；仅 /tmp wheel 安装验证，未触碰真实部署目录 |

剩余必须外部完成：独立源码审查、批准的 Linux 环境及实验授权、Provider/数据源凭据与数据出站许可、人工/普通 LLM 对照、目标部署环境验收。当前结果不得当作生产就绪证明。
