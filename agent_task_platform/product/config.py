"""Explicit local configuration. No credentials are loaded at import time."""
from dataclasses import dataclass, field
import json
import os
from pathlib import Path

from ..domain.errors import InvalidInput
from ..domain.types import identifier, BudgetLimits
from ..models.openai import ProviderConfig


def local_path(value):
    path = Path(value).absolute()
    forbidden = (Path('/opt/atp'), Path('/var/lib/atp'), Path('/run/atp'))
    if '..' in path.parts or any(path == root or root in path.parents for root in forbidden):
        raise InvalidInput('live deployment paths are forbidden for this delivery')
    resolved = path.resolve()
    if any(resolved == root or root in resolved.parents for root in forbidden):
        raise InvalidInput('live deployment paths are forbidden for this delivery')
    return resolved


def read_config(path):
    """Bounded operator JSON; duplicate fields/nonfinite numbers are rejected.

    Unlike model decision JSON, configuration allows finite fractional seconds.
    Field validators still reject fractional budgets and prices.
    """
    path = local_path(path)
    if path.stat().st_size > 65536:
        raise InvalidInput('configuration too large')
    def pairs(items):
        value = {}
        for key, item in items:
            if key in value:
                raise InvalidInput('duplicate configuration field')
            value[key] = item
        return value
    def nonfinite(_):
        raise InvalidInput('nonfinite configuration value')
    try:
        obj = json.loads(path.read_text(), object_pairs_hook=pairs, parse_constant=nonfinite)
        stack, count = [(obj, 0)], 0
        while stack:
            value, depth = stack.pop()
            count += 1
            if depth > 12 or count > 8192:
                raise InvalidInput('configuration structure limit')
            if type(value) is dict:
                stack.extend((item, depth+1) for item in value.values())
            elif type(value) is list:
                stack.extend((item, depth+1) for item in value)
        return obj
    except (ValueError, RecursionError, UnicodeError):
        raise InvalidInput('invalid configuration JSON') from None


@dataclass(frozen=True)
class SnapshotConfig:
    alias: str
    project_id: str
    source_root: Path
    files: dict
    reviewed: bool


@dataclass(frozen=True)
class ProductConfig:
    data_dir: Path
    snapshots: tuple
    provider: ProviderConfig | None = field(default=None, repr=False)
    api_token: str = field(default='', repr=False)
    prices: dict | None = None
    task_budget: dict | None = None

    def budget(self):
        defaults = dict(cost_nano_usd=50_000_000 if self.prices else None,
                        input_tokens=98304, input_bytes=393216)
        if self.task_budget is not None:
            if type(self.task_budget) is not dict or set(self.task_budget) - set(BudgetLimits.__dataclass_fields__):
                raise InvalidInput('invalid task budget')
            defaults.update(self.task_budget)
        result = BudgetLimits(**defaults)
        if (result.duration_us > 180_000_000 or result.input_tokens > 98304 or
                result.input_bytes > 393216 or result.output_tokens > 8192 or result.output_bytes > 24576 or
                (result.cost_nano_usd is not None and (self.prices is None or result.cost_nano_usd > 50_000_000))):
            raise InvalidInput('budget exceeds product ceiling or requires prices')
        return result

    @classmethod
    def load(cls, path):
        try:
            return cls._load(path)
        except InvalidInput:
            raise
        except (ValueError, TypeError, KeyError, AttributeError, OSError):
            # Configuration text may contain credentials accidentally. Never
            # interpolate it or a low-level exception into CLI/log errors.
            raise InvalidInput('invalid product configuration') from None

    @classmethod
    def _load(cls, path):
        obj = read_config(path)
        if type(obj) is not dict or set(obj) - {'data_dir', 'snapshots', 'provider', 'api_token_env', 'prices', 'task_budget'}:
            raise InvalidInput('unknown configuration fields')
        sources, aliases = [], set()
        for item in obj['snapshots']:
            if type(item) is not dict or set(item) != {'alias', 'project_id', 'source_root', 'files', 'reviewed'}:
                raise InvalidInput('invalid snapshot configuration')
            for name in ('alias', 'project_id'):
                identifier(item[name], name)
            if item['alias'] in aliases or item['reviewed'] is not True:
                raise InvalidInput('duplicate or unreviewed source')
            from ..tools.contracts import safe_path
            if type(item['files']) is not dict or not 1 <= len(item['files']) <= 256:
                raise InvalidInput('explicit snapshot file list required')
            for name, kind in item['files'].items():
                safe_path(name)
                if kind not in ('code', 'config', 'log', 'release', 'experiment'):
                    raise InvalidInput('invalid source category')
            aliases.add(item['alias'])
            sources.append(SnapshotConfig(item['alias'], item['project_id'], local_path(item['source_root']), item['files'], True))
        if not 1 <= len(sources) <= 100:
            raise InvalidInput('configure 1 to 100 explicit snapshots')
        model = obj['provider']
        if type(model) is not dict or set(model) - {'base_url', 'model', 'api_key_env', 'timeout', 'structured_diagnostic'}:
            raise InvalidInput('provider credentials must use an environment variable')
        provider = ProviderConfig(model['base_url'], model['model'],
            os.environ.get(model.get('api_key_env', 'ATP_MODEL_API_KEY'), ''), model.get('timeout', 30),
            model.get('structured_diagnostic', False))
        token = os.environ.get(obj.get('api_token_env', 'ATP_API_TOKEN'), '')
        if len(token) < 24 or not token.isascii() or any(ord(c) < 33 or ord(c) > 126 for c in token):
            raise InvalidInput('configure a printable ASCII API token of at least 24 characters')
        data_dir = local_path(obj['data_dir'])
        repo = Path(__file__).resolve().parents[2]
        if data_dir == repo or repo in data_dir.parents:
            raise InvalidInput('product data must be outside the source repository')
        from ..models.http import PreparedHTTP
        PreparedHTTP(provider.base_url)
        if obj.get('prices') is not None:
            from ..budget.pricing import TokenPrice
            TokenPrice(**obj['prices'])
        result = cls(data_dir, tuple(sources), provider, token, obj.get('prices'), obj.get('task_budget'))
        result.budget()
        return result
