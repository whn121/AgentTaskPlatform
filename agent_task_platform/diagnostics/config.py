"""Validated operator collector configuration; no DNS or HTTP during parsing."""
import os
from ..domain.errors import InvalidInput
from ..domain.types import identifier
from ..models.http import PreparedHTTP
from ..product.config import read_config
from .collect import Source, Collector


def load_collectors(path):
    try:
        obj = read_config(path)
        if type(obj) is not dict or set(obj) != {'service', 'start_us', 'end_us', 'sources'}:
            raise InvalidInput('invalid collector configuration')
        identifier(obj['service'], 'service')
        if (type(obj['start_us']) is not int or type(obj['end_us']) is not int or
                not 0 <= obj['start_us'] < obj['end_us'] or obj['end_us']-obj['start_us'] > 86_400_000_000):
            raise InvalidInput('collector requires a window of at most one day')
        if type(obj['sources']) is not list or not 1 <= len(obj['sources']) <= 5:
            raise InvalidInput('configure one source per category')
        collectors, names, kinds = [], set(), set()
        for item in obj['sources']:
            if (type(item) is not dict or set(item) - {'name', 'kind', 'base_url', 'query', 'token_env'} or
                    not {'name', 'kind', 'base_url'} <= item.keys()):
                raise InvalidInput('invalid collector fields; secrets require environment variables')
            identifier(item['name'], 'source')
            if item['name'] in names or item['kind'] in kinds:
                raise InvalidInput('duplicate collector name/category')
            if item['kind'] in ('logs', 'metrics', 'traces') and (not isinstance(item.get('query'), str) or not item['query']):
                raise InvalidInput('explicit operator query required')
            source = Source(item['name'], item['kind'], item['base_url'], item.get('query', ''),
                            os.environ.get(item.get('token_env', 'ATP_SOURCE_TOKEN'), ''))
            if not source.token.isascii() or any(ord(char) < 32 for char in source.token):
                raise InvalidInput('invalid collector credential encoding')
            collectors.append(Collector(source))
            names.add(source.name); kinds.add(source.kind)
        return obj, collectors
    except InvalidInput:
        raise
    except (ValueError, KeyError, TypeError, OSError):
        raise InvalidInput('invalid collector configuration') from None
