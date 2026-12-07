"""三个只读工具：查日志、读配置、搜代码。

安全边界：
- 所有路径必须落在 SANDBOX_DIR 内（realpath 校验，防 .. 和符号链接逃逸）；
- 只有读，没有任何写/执行能力；
- 每个工具都有超时（在外层用 asyncio.wait_for 包）。
"""
import asyncio
import re
import time
from pathlib import Path

from . import config

TOOLS = {
    "query_logs": {
        "desc": "在日志里按关键字查最近的行，返回 文件:行号 和内容",
        "args": {"keyword": "str, 必填", "limit": "int, 可选，默认 20"},
    },
    "read_config": {
        "desc": "读取一个配置文件的内容（相对 sandbox 的路径）",
        "args": {"path": "str, 必填，例如 config/service.yaml"},
    },
    "search_code": {
        "desc": "在代码目录里按正则搜索，返回 文件:行号: 内容",
        "args": {"pattern": "str, 必填（正则）", "limit": "int, 可选，默认 20"},
    },
}


def _safe_path(rel: str) -> Path:
    root = config.SANDBOX_DIR
    p = (root / rel).resolve()
    if not str(p).startswith(str(root) + "/") and p != root:
        raise ValueError(f"路径越界: {rel}")
    return p


def _iter_files(sub: str, exts: tuple[str, ...]):
    base = _safe_path(sub)
    if not base.exists():
        return
    for p in sorted(base.rglob("*")):
        if p.is_file() and p.suffix in exts:
            yield p


def query_logs(keyword: str, limit: int = 20) -> dict:
    limit = max(1, min(int(limit), 100))
    kw = keyword.strip()
    if not kw:
        raise ValueError("keyword 不能为空")
    hits = []
    for p in _iter_files("logs", (".log", ".txt")):
        rel = p.relative_to(config.SANDBOX_DIR)
        with p.open("r", encoding="utf-8", errors="replace") as f:
            for i, line in enumerate(f, 1):
                if kw.lower() in line.lower():
                    hits.append({"source": f"{rel}:{i}", "line": line.rstrip()[:400]})
                    if len(hits) >= limit:
                        return {"matches": hits, "truncated": True}
    return {"matches": hits, "truncated": False}


def read_config(path: str) -> dict:
    p = _safe_path(path)
    if not p.is_file():
        raise FileNotFoundError(f"文件不存在: {path}")
    text = p.read_text(encoding="utf-8", errors="replace")
    if len(text) > 8000:
        text = text[:8000] + "\n...(截断)"
    return {"path": path, "content": text}


def search_code(pattern: str, limit: int = 20) -> dict:
    limit = max(1, min(int(limit), 100))
    try:
        rx = re.compile(pattern)
    except re.error as e:
        raise ValueError(f"正则不合法: {e}") from e
    hits = []
    for p in _iter_files("code", (".py", ".cpp", ".h", ".hpp", ".yaml", ".yml", ".md")):
        rel = p.relative_to(config.SANDBOX_DIR)
        with p.open("r", encoding="utf-8", errors="replace") as f:
            for i, line in enumerate(f, 1):
                if rx.search(line):
                    hits.append({"source": f"{rel}:{i}", "line": line.rstrip()[:400]})
                    if len(hits) >= limit:
                        return {"matches": hits, "truncated": True}
    return {"matches": hits, "truncated": False}


HANDLERS = {
    "query_logs": query_logs,
    "read_config": read_config,
    "search_code": search_code,
}


async def run_tool(name: str, args: dict) -> dict:
    """执行工具，返回 {ok, data|error, elapsed_ms}。超时/异常都不往外抛。"""
    started = time.monotonic()
    if name not in HANDLERS:
        return {"ok": False, "error": f"未知工具: {name}", "elapsed_ms": 0}
    try:
        fn = HANDLERS[name]
        out = await asyncio.wait_for(
            asyncio.to_thread(fn, **args), timeout=config.TOOL_TIMEOUT_S
        )
        return {"ok": True, "data": out, "elapsed_ms": int((time.monotonic() - started) * 1000)}
    except asyncio.TimeoutError:
        return {"ok": False, "error": "工具超时", "elapsed_ms": int((time.monotonic() - started) * 1000)}
    except TypeError as e:
        return {"ok": False, "error": f"参数不对: {e}", "elapsed_ms": int((time.monotonic() - started) * 1000)}
    except Exception as e:  # noqa: BLE001 - 工具失败要降级成观测结果
        return {"ok": False, "error": f"{e.__class__.__name__}: {e}", "elapsed_ms": int((time.monotonic() - started) * 1000)}
