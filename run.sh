#!/usr/bin/env bash
# Explicit pre-loop durable product host. Does not invoke the legacy app/ demo.
set -euo pipefail
cd "$(dirname "$0")"

: "${ATP_CONFIG:?Set ATP_CONFIG to an operator-reviewed configuration outside the repository}"
exec .venv/bin/python -B -m agent_task_platform.product serve --config "$ATP_CONFIG" --port "${PORT:-8000}"
