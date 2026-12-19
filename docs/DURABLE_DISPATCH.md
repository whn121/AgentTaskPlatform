# 持久事件：提交后唤醒与异常退出恢复

更新：[2026-12-19 取消联调与复现](LOCAL_REPLAY.md)记录了写端半关闭与显式取消的区别。下文保留原轮次结果。

平台管一项调查的状态；ModelGate 管一次模型请求。这里没有引入另一个模型路由器，也没有把一个进程的通知机制说成分布式消息系统。

## 改动和发现

`ProductHost._front_call` 在后台数据库操作成功返还后发出调度提示，HTTP 等待者取消不吞提交提示。`ProductHost._dispatch` 在扫描前清提示，可以合并多个事件；并定期对账，数据库仍是唯一任务事实源。启动仍先恢复再开放接纳，关闭会唤醒等待中的调度器。任务终态释放容量、持久取消也会触发扫描。提示延迟不等于任务的端到端 SLA。

真正的进程崩溃试验发现：`TaskRepository.submit` 能在提交时把任务认领到 slot，而子进程可能死在 `RuntimeRepository.attach` 之前。旧宿主 epoch 留在 slot，新宿主没有运行时检查点可走 `recover_owner`，首次 attach 被 `RUNTIME_OWNER_RECOVERY_REQUIRED` 拒绝。修复在首次 attach **同一事务**中、验证运行资格、slot 归属和 `claimed` 检查点，并确认还没有模型尝试后转移 epoch 和更新 slot 版本；已 attach 的任务仍遵循原恢复流程。依赖 SQLite DB inode 独占锁，不能复制到多宿主共享数据库作为集群接管方案。

| 终止位置 | 重新打开同一个临时数据库后的观察 |
|---|---|
| 数据库已提交，FastAPI 202 未发出 | 原事件重投返回同一 ID，记录一次 `runtime_claim_recovered`，新进程完成任务。 |
| 模型调用意图已落库，尚未调用模拟模型 | 调用数 0 → 0；结果 `MODEL_RESULT_UNKNOWN`，不根据猜测重放。 |
| 模拟模型已执行，返回结果还没落库 | 调用数 1 → 1；结果 `MODEL_RESULT_UNKNOWN`，不再调用。 |
| 模型返回已经落库 | 原第一条尝试没有重复发起；调用数 1 → 4，为任务剩余三步，产生报告。 |

`tests/product/test_process_crash_recovery.py` 验证子进程退出码确为 `SIGKILL` 和边界标记可见；模拟上游单独记录尝试 ID。`tests/product/test_dispatch_notification.py` 覆盖提交与扫描竞态、HTTP 等待取消和没有通知时的对账。**这是进程级验证，不是物理掉电、第三方扣费幂等或集群故障转移验证。**

## 两仓库独立可复验的连接点

使用完整 HTTP 链：真实 FastAPI `/events` → SQLite → 正常 OpenAI 兼容 adapter → C++ ModelGate → 本地脚本模型。`scripts/check_modelgate_link.py` 用一个有证据、一个缺证据和一个中途取消的调查，验证重复事件返回同一任务、缺证据时不强行下结论、取消不会产出成功报告，且网关活跃请求回落到 0。实验中 mock peer 实收 **9 次** POST，网关上游请求计数也是 **9**；取消计数为 **1**。这不是网关告警自动触发调查，也未声称逐请求分布式追踪已经贯通。

```bash
PYTHONPATH=tests/control:. .venv/bin/python -B -m unittest discover -s tests/product -p 'test_*notification.py' -v
PYTHONPATH=tests/control:. .venv/bin/python -B -m unittest discover -s tests/product -p test_process_crash_recovery.py -v
PYTHONPATH=. .venv/bin/python -B scripts/check_modelgate_link.py --gateway-bin /path/to/trusted/modelgate --output /tmp/new-atp-modelgate-link
```

联调产物：[本机验收](validation/durable-dispatch/acceptance.json) · [网关指标](validation/durable-dispatch/gateway-metrics.txt)。实验只有本地 HTTP、临时 SQLite、合成模型和证据、模拟工具进程。没有真实模型收益、外部数据源上线、Linux 隔离、PostgreSQL 或多 worker 验收，不要写进简历当作已完成。

本次候选工作区：`unittest discover -s tests/product` **161/161**；另单独完成上面的跨项目本机 HTTP 验收。该历史轮次未执行全量控制面测试或真实工具隔离验收；本次发布的回归和兼容性见[升级复验](RELEASE_VALIDATION.md)。
