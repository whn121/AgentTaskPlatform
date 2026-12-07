#!/usr/bin/env bash
# 启动平台（默认监听 8000）
set -uo pipefail
cd "$(dirname "$0")"

export MODEL_BASE_URL="${MODEL_BASE_URL:-http://127.0.0.1:18081/v1}"
export MODEL_NAME="${MODEL_NAME:-qwen2.5-0.5b-instruct}"

exec .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port "${PORT:-8000}"
