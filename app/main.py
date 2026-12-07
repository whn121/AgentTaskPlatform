"""FastAPI 入口：提交任务、查询任务+trace。"""
import asyncio
import uuid

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from . import config, executor, store

app = FastAPI(title="AgentTaskPlatform", version="0.1.0")


class TaskIn(BaseModel):
    prompt: str


@app.on_event("startup")
def _startup():
    store.init()


@app.get("/health")
def health():
    return {
        "ok": True,
        "model": f"{config.MODEL_BASE_URL} / {config.MODEL_NAME}",
        "sandbox": str(config.SANDBOX_DIR),
        "max_steps": config.MAX_STEPS,
    }


@app.post("/tasks")
async def create_task(body: TaskIn):
    prompt = body.prompt.strip()
    if not prompt:
        raise HTTPException(400, "prompt 不能为空")
    task_id = uuid.uuid4().hex[:12]
    store.create_task(task_id, prompt)
    asyncio.create_task(executor.run(task_id, prompt))
    return {"task_id": task_id}


@app.get("/tasks/{task_id}")
def get_task(task_id: str):
    t = store.get_task(task_id)
    if not t:
        raise HTTPException(404, "任务不存在")
    return t
