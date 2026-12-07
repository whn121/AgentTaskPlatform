"""运行配置：全部来自环境变量，方便切换模型后端。"""
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent


def _p(name: str, default: str) -> str:
    return os.environ.get(name, default)


# 模型后端：默认指向本机 AgentInferKV 的 OpenAI 兼容接口
MODEL_BASE_URL = _p("MODEL_BASE_URL", "http://127.0.0.1:18081/v1")
MODEL_NAME = _p("MODEL_NAME", "qwen2.5-0.5b-instruct")
MODEL_API_KEY = _p("MODEL_API_KEY", "none")
MODEL_TIMEOUT_S = float(_p("MODEL_TIMEOUT_S", "120"))

# 工具沙箱：所有文件访问都必须落在这个目录内
SANDBOX_DIR = Path(_p("SANDBOX_DIR", str(BASE_DIR / "data" / "sandbox"))).resolve()
TOOL_TIMEOUT_S = float(_p("TOOL_TIMEOUT_S", "5"))

# 执行器
MAX_STEPS = int(_p("MAX_STEPS", "8"))
DB_PATH = _p("DB_PATH", str(BASE_DIR / "data" / "platform.db"))
