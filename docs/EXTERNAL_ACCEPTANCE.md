> 本轮最终验收状态与完整操作表以仓库根 [EXTERNAL_ACCEPTANCE.md](../EXTERNAL_ACCEPTANCE.md) 为准。下文保留既有接口说明。

# 受控真实环境验收入口

本清单是待执行入口，不是完成凭据。使用独立授权的临时工作目录和已审阅脱敏数据。
当前交付没有真实模型、第三方数据源、Linux 隔离或生产部署成绩。

| 项目 | 前置条件 | 可执行入口与应保存记录 |
|---|---|---|
| 安装 | Linux、Python 3.12+、批准的依赖源 | `timeout 120s python3.12 -m venv /workspace/atp-venv`；安装 wheel；`timeout 30s /workspace/atp-venv/bin/pip check`；保存 wheel/依赖 SHA256、发行版和 Python 版本 |
| 本地协议 | 允许 loopback 监听 | `timeout --kill-after=5s 120s atp local-check --output /workspace/new-check`；acceptance.json 明确模型、数据和 OS 进程边界为合成 |
| 真实模型 | 批准的 HTTPS 地址、模型、显式提供的凭据、出站/脱敏授权、分词上界和价格 | `timeout 30s atp init-config --output /workspace/new-config`；编辑模板，通过批准的密钥机制设置环境变量；`timeout 30s atp validate-config --config ...`；前台 `timeout --signal=INT --kill-after=30s 600s atp serve --config ...`；提交留出事件，导出 GET /tasks/ID 的完整 JSON、请求 ID、usage 和 UNKNOWN，不在命令行写密钥 |
| 真实数据源 | 五类只读账号、版本/接口约定、时间窗、脱敏授权 | `timeout --kill-after=5s 45s atp collect --config /private/sources.json --output /workspace/new-collection`；检查 collection.json、响应 hash、实际身份、空集/失败/截断及权限；人工审阅后导入。不得将请求 service 当实际身份 |
| Linux 工具隔离 | 独立实验机、管理员源码审计、资源上限、pidfd/waitid/cgroup 能力及明确进程实验授权 | 先审阅 docs/PHASE5_ISOLATION.md、scripts/verify_isolation_host.py 与 tests/control/test_tools_processes.py；在批准环境执行 `timeout --kill-after=10s 300s python -B -m unittest discover -s tests/control -p test_tools_processes.py -v`。这会创建子进程和发送信号，不能在未授权宿主机执行。安装器必须独立审查并复制到可信位置；本清单不授权执行真实部署安装器 |
| 关闭/重启/恢复 | 已确认全部本地进程/FD 归属，可离线维护 | 正常停止；`timeout 60s atp backup --data-dir ... --output /private/new.zip`；保存返回 durability；只在空的原路径恢复 `timeout 60s atp restore --data-dir ... --input ...`；重启查询报告 hash、attempt 数、UNKNOWN 和费用预占。失败不得清锁/清槽/覆盖旧数据 |
| 生产部署 | 管理员、部署窗口、隐私/保留策略、独立审查 | 另立授权记录。当前候选不包含生产启动或修复许可，也不包含掉电硬件持久性证明 |

`timeout` 触发时不得记为通过；强制结束后的归属必须调查，不能把终止命令等同于资源释放。
旧的 Phase 6.1.2 升级器只支持它声明的旧版本链，不是当前 1.0 wheel 的通用升级器。

## 统一真实模型、人工和普通 LLM 对照接口

`agent_task_platform.evaluation.comparison.score_record(record, view, case)` 对所有策略使用同一独立 judge。
view 是实际 `GET /tasks/ID` 保存的结构；人工/普通 LLM 对照也必须给出相同报告结构与引用，并关联实际来源字节。
case 是独立评审者的私有描述，包含 public（已审阅来源目录）、files、time_window、incident_scope、scope_sources、answer。
answer 至少包括 cause_id、expected_outcome、valid_experiments、counter_experiments；不得将它传给被测模型。
真实故障不具备可核验受控回放时，应输出不足/UNKNOWN；本判分规则不证明生产因果。

输入为 `{"record": ..., "view": ..., "case": ...}`，record 必须提供：

```json
{"strategy":"product_model","run_id":"heldout-run-001","case_id":"incident-001","model_or_operator":"explicit-model-version","holdout":true,"elapsed_ms":null,"usage":{"input_tokens":null,"output_tokens":null},"cost_nano_usd":null,"provenance":"independent signed run record location"}
```

strategy 仅接受 reference_mechanism、product_model、human、ordinary_llm。未知 usage/费用保持 null；
holdout 和 provenance 由评审者提供，程序不伪造独立性认证，输出 provenance_verified=false。

```bash
timeout 30s python -B -m agent_task_platform.evaluation.comparison --input /private/comparison-input.json --output /private/new-comparison-result.json
```

输出 schema_version=comparison-v1，记录引用存在、来源可追溯、范围适用、因果支持、反证处理和正确性。
没有真实模型凭据、留出集或人工记录时，仅提供接口和格式，成绩为未测，不填造数值。
