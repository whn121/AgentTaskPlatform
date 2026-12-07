"""执行器：自己的任务状态机（不依赖 LangGraph）。

循环：
  构造 prompt -> 让模型输出 JSON 决策 -> 调工具 / 给答案 -> 记录每一步
终止条件：给出 answer、步数用尽、模型输出无法解析（重试一次）。
"""
import json
import re
import time

from . import config, llm, store, tools

SYSTEM = """你是一个故障排查助手。你只能通过工具获取信息，不能编造。

可用工具（参数必须是合法的 JSON 对象）：
{tools}

每一步你必须只输出一个 JSON 对象，二选一：
1) 调工具：{{"action":"tool","tool":"工具名","args":{{...}}}}
2) 给结论：{{"action":"answer","answer":"结论文本","evidence":["文件:行号", ...]}}

规则：
- 先查日志找错误，再读相关配置，必要时搜代码；
- evidence 只能写工具返回过的 source，不能编造行号；
- 最多 {max_steps} 步。
只输出 JSON，不要解释，不要 markdown 代码块。

示例1：
用户：服务为什么失败？
输出：{{"action":"tool","tool":"query_logs","args":{{"keyword":"ERROR","limit":10}}}}
示例2：
用户：（已看到结果）
输出：{{"action":"answer","answer":"上游超时，因为超时配置 300ms 太短","evidence":["logs/app.log:3","config/service.yaml:5"]}}
"""


def _tool_spec() -> str:
    return "\n".join(
        f"- {name}: {spec['desc']}  args={spec['args']}" for name, spec in tools.TOOLS.items()
    )


def _parse(text: str) -> dict | None:
    t = text.strip()
    t = re.sub(r"^```(?:json)?\s*|\s*```$", "", t, flags=re.S).strip()
    # 取第一个平衡的 {...}
    start = t.find("{")
    if start == -1:
        return None
    depth = 0
    for i in range(start, len(t)):
        if t[i] == "{":
            depth += 1
        elif t[i] == "}":
            depth -= 1
            if depth == 0:
                try:
                    return json.loads(t[start:i + 1])
                except json.JSONDecodeError:
                    return None
    return None


async def run(task_id: str, prompt: str):
    store.set_status(task_id, "running")
    history: list[str] = []
    tokens_total = 0
    max_steps = config.MAX_STEPS

    for idx in range(1, max_steps + 1):
        if history:
            user = f"任务：{prompt}\n\n已执行：\n" + "\n".join(history)
        else:
            user = f"任务：{prompt}"

        messages = [
            {"role": "system", "content": SYSTEM.format(
                tools=_tool_spec(), max_steps=max_steps)},
            {"role": "user", "content": user},
        ]

        try:
            text, tokens = await llm.chat(messages, max_tokens=400)
        except llm.LLMError as e:
            store.add_step(task_id, idx, "error", result={"error": str(e)})
            store.finish(task_id, "", [], error=f"模型调用失败: {e}")
            return

        tokens_total += tokens
        store.add_step(task_id, idx, "llm", result={"raw": text[:500]}, tokens=tokens)

        decision = _parse(text)
        if decision is None:
            # 重试一次：明确要求只输出 JSON
            messages.append({"role": "assistant", "content": text})
            messages.append({"role": "user", "content": "上面的输出不是合法 JSON。只输出一个 JSON 对象。"})
            try:
                text2, tokens2 = await llm.chat(messages, max_tokens=400)
                tokens_total += tokens2
                store.add_step(task_id, idx, "llm_retry",
                               result={"raw": text2[:500]}, tokens=tokens2)
                decision = _parse(text2)
            except llm.LLMError as e:
                store.add_step(task_id, idx, "error", result={"error": str(e)})
                store.finish(task_id, "", [], error=f"模型调用失败: {e}")
                return
        if decision is None:
            store.finish(task_id, "", [], error="模型输出无法解析为 JSON")
            return

        action = decision.get("action")

        if action == "tool":
            name = decision.get("tool", "")
            args = decision.get("args") or {}
            if not isinstance(args, dict):
                args = {}
            res = await tools.run_tool(name, args)
            store.add_step(task_id, idx + 0.5, "tool", tool=name, args=args,
                           result=res.get("data") if res["ok"] else {"error": res["error"]},
                           elapsed_ms=res["elapsed_ms"])
            if res["ok"]:
                obs = json.dumps(res["data"], ensure_ascii=False)[:1500]
                history.append(f"- {name}({json.dumps(args, ensure_ascii=False)}) -> {obs}")
            else:
                history.append(f"- {name}({json.dumps(args, ensure_ascii=False)}) -> 失败: {res['error']}")
            continue

        if action == "answer":
            answer = str(decision.get("answer", "")).strip()
            evidence = decision.get("evidence") or []
            if not isinstance(evidence, list):
                evidence = []
            evidence = [str(e) for e in evidence][:10]
            store.finish(task_id, answer, evidence)
            return

        store.finish(task_id, "", [], error=f"未知 action: {action}")
        return

    store.finish(task_id, "", [], error=f"超过最大步数 {max_steps}")
