"""SQLite 存储：任务与步骤（trace）。"""
import json
import sqlite3
import time
from pathlib import Path

from . import config

SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    prompt TEXT NOT NULL,
    status TEXT NOT NULL,          -- queued / running / succeeded / failed
    answer TEXT,
    evidence TEXT,                 -- JSON 数组
    error TEXT,
    created_at REAL NOT NULL,
    finished_at REAL
);
CREATE TABLE IF NOT EXISTS steps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    idx INTEGER NOT NULL,
    kind TEXT NOT NULL,            -- llm / tool / answer / error
    tool TEXT,
    args TEXT,
    result TEXT,
    elapsed_ms INTEGER,
    tokens INTEGER,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_steps_task ON steps(task_id, idx);
"""


def _conn():
    Path(config.DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(config.DB_PATH)
    c.row_factory = sqlite3.Row
    return c


def init():
    with _conn() as c:
        c.executescript(SCHEMA)


def create_task(task_id: str, prompt: str):
    with _conn() as c:
        c.execute(
            "INSERT INTO tasks(id, prompt, status, created_at) VALUES(?,?,?,?)",
            (task_id, prompt, "queued", time.time()),
        )


def set_status(task_id: str, status: str, **fields):
    cols = ", ".join(f"{k}=?" for k in fields)
    sql = f"UPDATE tasks SET status=?{', ' + cols if cols else ''} WHERE id=?"
    with _conn() as c:
        c.execute(sql, (status, *fields.values(), task_id))


def finish(task_id: str, answer: str, evidence: list, error: str | None = None):
    with _conn() as c:
        c.execute(
            "UPDATE tasks SET status=?, answer=?, evidence=?, error=?, finished_at=? WHERE id=?",
            ("succeeded" if error is None else "failed", answer,
             json.dumps(evidence, ensure_ascii=False), error, time.time(), task_id),
        )


def add_step(task_id: str, idx: int, kind: str, *, tool=None, args=None,
             result=None, elapsed_ms=None, tokens=None):
    with _conn() as c:
        c.execute(
            "INSERT INTO steps(task_id, idx, kind, tool, args, result, elapsed_ms, tokens, created_at)"
            " VALUES(?,?,?,?,?,?,?,?,?)",
            (task_id, idx, kind, tool,
             json.dumps(args, ensure_ascii=False) if args is not None else None,
             json.dumps(result, ensure_ascii=False) if result is not None else None,
             elapsed_ms, tokens, time.time()),
        )


def get_task(task_id: str):
    with _conn() as c:
        row = c.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if not row:
            return None
        steps = c.execute(
            "SELECT * FROM steps WHERE task_id=? ORDER BY idx", (task_id,)
        ).fetchall()
    t = dict(row)
    if t.get("evidence"):
        t["evidence"] = json.loads(t["evidence"])
    t["steps"] = [dict(s) for s in steps]
    for s in t["steps"]:
        for k in ("args", "result"):
            if s.get(k):
                try:
                    s[k] = json.loads(s[k])
                except json.JSONDecodeError:
                    pass
    return t
