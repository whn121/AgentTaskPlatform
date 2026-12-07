# AgentTaskPlatform

任务型 Agent 执行平台（M1）：任务提交 → 模型决策 → 受限工具调用 → 带证据的结论 + 完整 trace。

## 现在的范围（M1）

- 执行器：自己写的状态循环（最多 8 步），模型每步输出 JSON 决策
- 工具：`query_logs` / `read_config` / `search_code`，只读、路径白名单、超时
- 存储：SQLite（tasks + steps，含每步 token 与耗时）
- 接口：`POST /tasks`、`GET /tasks/{id}`、`GET /health`

## 跑起来

```bash
# 1) 模型后端（本项目默认指向本机 AgentInferKV 的 OpenAI 兼容接口）
cd ~/AgentInferKV2
./build_real/agentinferkv_serving ~/models/qwen2.5-0.5b-instruct-q4_k_m.gguf 18081 \
    --blocks=128 --ctx=2048 --max-new=512 &

# 2) 平台
cd ~/AgentTaskPlatform
./run.sh

# 3) 提交任务
curl -s -X POST http://127.0.0.1:8000/tasks \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"分析服务最近的请求失败原因，指出配置和代码里的问题，给出修复建议"}'

# 4) 查结果（含 steps trace）
curl -s http://127.0.0.1:8000/tasks/<task_id> | python3 -m json.tool
```

没有模型后端也能看结构，但任务会失败并记录原因。

## 目录

```
app/config.py    环境变量
app/llm.py       OpenAI 兼容客户端
app/tools.py     3 个只读工具 + 沙箱
app/executor.py  状态机执行器
app/store.py     SQLite
data/sandbox/    工具能访问的示例数据（日志/配置/代码）
```

## 边界（M1，未做）

- 没有检索（BM25/向量），工具是精确匹配
- 没有 Memory 复用、没有评测集
- 单进程内存队列，重启丢任务
- 模型输出解析失败会重试一次，仍失败则任务失败（不静默编答案）
