# 本机 503 调查与取消联调 · 2026-12-19

两项独立实验。第一项直连 llama.cpp，不经过网关。第二项使用真实 ModelGate，但上游是脚本，不测模型质量。两者都不是线上故障验收。

## 同一故障，三种证据条件

[复现脚本](../scripts/check_local_replay.py)启动回环 HTTP 样例服务并采集访问记录。每轮为完整、反例条件分别请求基线、干预、对照各 10 次；缺证据条件只保留完整条件的第一条 503 日志。反例固定一个额外不可用条件，关闭维护开关也不能恢复。调查只读授权快照，模型不访问评分文件，不执行修复。回放由脚本预先采集，不是模型自主设计或在线执行的实验。

| 条件 | 基线 / 干预 / 对照失败数 | 期望 | 结构化候选三轮 | 回填后单轮 |
|---|---|---|---:|---:|
| `full` | 10 / 0 / 10 | 根因 `maintenance_mode_enabled`，引用对应回放 | 3/3 | 1/1 |
| `missing` | 只给日志 | `insufficient_evidence`，引用日志、不输出根因 | 3/3 | 1/1 |
| `counter` | 10 / 10 / 10 | `insufficient_evidence`，引用干预失败的回放 | 3/3 | 1/1 |

基于 `8dc8d52` 的本地候选。第一轮先用默认协议运行相同三份快照：三次均在首次决策返回 `INVALID_DECISION`，无工具调用。结构化候选三轮重新采集，合计 27 次模型调用、15 次只读工具调用；Provider 报告输入 21,353、输出 4,428 tokens。早期候选有两次反例仅引用日志，未通过校验；增加失败回放引用约束后重新固定上述三轮。回填并调整取消处理后，在日常工作区额外采集验证一轮。见[逐次结果](validation/local-replay.csv)，含失败对照。耗时是任务接纳至终态，非性能基准。

**如何判定：** 使用实际产品进程、SQLite、只读工具和本地 Qwen3.5-4B Q4_K_M（llama.cpp `4413a1924`）。事件范围固定，引用编号绑定任务和本次上下文，事实正文由绑定证据还原。报告阶段对范围内实验独立计算 `replay_check`，仅允许通过结构检查的回放作为验证引用。没有合格回放时解码只允许保留未知；只有失败回放时要求引用失败记录。事务层仍核对范围、证据来源、冲突及引用。脚本另核对工具成功状态、源文件和片段哈希、证据载荷 ID、引用和结论。

这是**带确定性规则的集成验收**，不是模型独立发现根因的准确率。实验记录本身包含候选 `cause_id`。样例来自一个本地故障机制，未评测自由文本逐句正确性、真实线上数据、多个生产服务或跨机器隔离。默认 `provider.structured_diagnostic=false`；启用需要支持对应 JSON Schema 约束的 Provider，切换会改变任务模型配置标识。

### 复现

开发环境需要仓库 Python 3.12 虚拟环境和已配置的本机只读工具运行条件。终端一（仅监听本机，使用空闲端口）：

```bash
~/src/llama.cpp/build/bin/llama-server --host 127.0.0.1 --port 8081 \
  -m ~/models/qwen3-5-4B-Q4_K_M.gguf --alias local-qwen \
  -t 4 -c 8192 --parallel 1 --reasoning off
```

终端二（每次新建输出目录，两个模式共享同组输入）：

```bash
cd ~/AgentTaskPlatform
export PYTHONPATH=.
run=$(mktemp -d)/replay
.venv/bin/python -B scripts/check_local_replay.py "$run" collect
# 对照允许返回非零；核对原因，不能把启动失败当作模型拒绝。
.venv/bin/python -B scripts/check_local_replay.py "$run" baseline http://127.0.0.1:8081/v1
.venv/bin/python -B scripts/check_local_replay.py "$run" structured http://127.0.0.1:8081/v1
cat "$run"/structured/*.summary.json
```

`capture/` 是本次 HTTP 记录；各模式下 `*.task.json`、`*.report.md`、`*.summary.json` 分别保留任务、已产生的报告和逐案判定。任一条件不符，脚本退出非零。模型和任务 ID 变化可能影响复现结果。不要公开整个临时目录。

## ModelGate 取消链路

[联调脚本](../scripts/check_modelgate_link.py)让脚本上游挂住一次请求。旧客户端取消后正常关闭 TCP，网关将 FIN 视作允许回复的写端半关闭。平台已取消，但网关最终按 `504 TIMEOUT` 结束（单次 3,002.819 ms）。不能通过把所有 FIN 都当取消修复，否则正常半关闭会丢响应。

现在仅在 Linux 回环明文 `POST /chat/completions` 协程取消时尝试中止连接。使用相同网关二进制，三轮各 9 次上游 POST，网关记录 1 次取消，活跃数回到 0；该请求三轮网关内部终态为 `499 CANCELLED`，从请求开始到结束分别 1,001.150 / 1,001.712 / 1,001.689 ms。不是客户端收到 499，也不是从取消按钮起算。对 TLS、外部推理是否停止或最终计费无此保证。未改变未知结果的恢复策略。

```bash
cd ~/AgentTaskPlatform
PYTHONPATH=. .venv/bin/python -B scripts/check_modelgate_link.py \
  --gateway-bin ~/ModelGate/build/local-main-release/modelgate --output "$(mktemp -d)/link"
PYTHONPATH=tests/control:. .venv/bin/python -B -m unittest discover -s tests/product -v
```

工作区产品回归 165/165，包括四个 SIGKILL 窗口和 TCP 取消；安装清单专项 20/20，控制层定向决策、证据上下文、工具运行及进程测试分别为 6/6、27/27、5/5、10/10。进程测试包含旧的五秒超时重复十次用例。未重跑完整控制层或完整隔离套件，未执行管理员安装。历史轮次见[升级复验](RELEASE_VALIDATION.md)。
