"""Fixed exec worker. Never executes snapshot code or imports from its paths."""
import os
from pathlib import Path
import resource
import sys

# -I isolates environment/cwd imports. Only this trusted implementation root.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from agent_task_platform.tools.process_identity import parent_death
from agent_task_platform.tools.contracts import ToolError
from agent_task_platform.tools.snapshots import read_raw
from agent_task_platform.tools.observations import read_observation, failure
from agent_task_platform.runtime.decisions import strict_json
from agent_task_platform.domain.types import canonical_json


def apply_limits():
    resource.setrlimit(resource.RLIMIT_CPU, (2, 2))
    resource.setrlimit(resource.RLIMIT_AS, (256 * 1024 * 1024, 256 * 1024 * 1024))
    resource.setrlimit(resource.RLIMIT_NOFILE, (32, 32))
    resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def main():
    parent_death(int(sys.argv[2]))
    apply_limits()
    request = strict_json(sys.stdin.buffer.readline(65537).decode(), max_bytes=65536)
    try:
        raw = read_raw(int(sys.argv[1]), request['path'], expected=request['entry'])
        result = read_observation(request['tool_name'], request['args'], raw, request['entry'])
    except ToolError as exc:
        result = failure(exc.code)
    sys.stdout.write(canonical_json(result))
    sys.stdout.flush()


if __name__ == '__main__':
    main()
