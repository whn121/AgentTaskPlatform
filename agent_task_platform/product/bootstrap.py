"""Extract packaged operator templates; never read credentials or start resources."""
from importlib.resources import files
from pathlib import Path
from ..domain.errors import InvalidInput
from .config import local_path


def init_config(directory):
    directory = local_path(directory)
    if directory.exists():
        raise InvalidInput('configuration output must be a new directory')
    directory.mkdir(parents=True, mode=0o700)
    resource = files('agent_task_platform.product') / 'resources'
    written = []
    for name in ('product.example.json', 'sources.example.json', 'python312-linux.constraints.txt', 'QUICKSTART.md'):
        path = directory / name
        with path.open('xb') as handle:
            handle.write((resource / name).read_bytes())
        path.chmod(0o600)
        written.append(name)
    return dict(directory=str(directory), files=written, contains_credentials=False, edit_required=True)
