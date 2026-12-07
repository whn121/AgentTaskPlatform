"""OpenAI 兼容的模型客户端（可指向本机 AgentInferKV 或任意中转站）。"""
import httpx

from . import config


class LLMError(RuntimeError):
    pass


async def chat(messages: list[dict], *, max_tokens: int = 512, temperature: float = 0.0):
    """返回 (文本, token 数)。失败抛 LLMError。"""
    url = config.MODEL_BASE_URL.rstrip("/") + "/chat/completions"
    payload = {
        "model": config.MODEL_NAME,
        "messages": messages,
        "max_tokens": max_tokens,
        "temperature": temperature,
        "stop": ["\n\n\n"],
    }
    headers = {"Content-Type": "application/json"}
    if config.MODEL_API_KEY and config.MODEL_API_KEY != "none":
        headers["Authorization"] = f"Bearer {config.MODEL_API_KEY}"

    try:
        async with httpx.AsyncClient(timeout=config.MODEL_TIMEOUT_S) as client:
            r = await client.post(url, json=payload, headers=headers)
            if r.status_code != 200:
                raise LLMError(f"HTTP {r.status_code}: {r.text[:200]}")
            data = r.json()
    except httpx.HTTPError as e:
        raise LLMError(f"{e.__class__.__name__}: {e}") from e

    try:
        text = data["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError) as e:
        raise LLMError(f"响应格式不对: {data}") from e

    tokens = int((data.get("usage") or {}).get("total_tokens") or 0)
    return text, tokens
