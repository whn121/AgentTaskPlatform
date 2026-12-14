# 持久任务后端：接纳契约与恢复验收

AgentTaskPlatform 管理一项**有状态的调查任务**，不是模型流量网关。交付边界是：用一个凭证提交事件，在获准的项目和快照范围内运行调查，保存模型/工具记录，给出可追溯报告；证据不足时不宣称根因已确定。

## 接纳路径

`POST /events` → `ProductHost.submit` → SQLite `submit_task` 事务 → `ProductHost._dispatch` → `RuntimeEngine` → 证据校验与报告门禁。

| 情况 | API 合同 |
|---|---|
| 同项目、同幂等键、同规范化请求 | 返回原任务 ID，`duplicate=true`。适用于客户端没收到首次回执后重试。 |
| 同项目、同幂等键、请求内容不同 | HTTP `409`，不覆盖既有任务。 |
| 不同项目使用相同键 | 独立接纳；查询、报告和取消按指定项目匹配任务。这里是数据范围校验，不是多租户身份隔离：当前 API 使用单操作员凭证。 |
| 任务已经完成，关闭后重新打开同一数据库 | 原任务、报告哈希和历史保持；不重复执行已完成的任务。 |
| 外部调用处于已记录意图但无可靠结果的窗口 | 不把它当作可安全重试。见 `tests/product/test_product.py` 的 `test_model_intent_without_result_is_not_replayed_on_reopen`。 |

## 复现

使用已安装项目依赖的 Python 3.12 环境，在仓库根执行：

```bash
PYTHONPATH=tests/control python -B -m unittest discover \
  -s tests/product -p test_task_intake_contract.py -v
```

`tests/product/test_task_intake_contract.py` 把 12 个并发提交分到两个项目，每个项目 6 次相同请求，只创建 1 个任务；验证错项目的详情、报告、取消均返回 `404`。关闭并重新打开 SQLite 后，再提交相同事件仍取回原 ID，改内容返回 `409`，报告哈希不变，参考模型没有重复调用。它覆盖实际 FastAPI 路由、调度和 SQLite；仅使用临时目录、模拟模型和工具，不访问网络服务。

这个结果只证明**本地任务接纳与已完成任务重开合同**。不证明物理掉电恢复、真实模型准确率、真实数据源或 Linux 工具隔离。真实验收仍按 [外部验收清单](EXTERNAL_ACCEPTANCE.md) 进行。
