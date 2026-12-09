"""One local scoring interface for persisted product/human/LLM observations.

No model execution, secret loading or network. Labels describe supplied data;
this scorer cannot attest the honesty or independence of an external run.
"""
import argparse
import json
from pathlib import Path

from .scoring import judge
from ..domain.errors import InvalidInput
from ..product.config import local_path

STRATEGIES = ('reference_mechanism', 'product_model', 'human', 'ordinary_llm')


def score_record(record, view, case):
    if (type(record) is not dict or set(record) != {
            'strategy', 'run_id', 'case_id', 'model_or_operator', 'holdout',
            'elapsed_ms', 'usage', 'cost_nano_usd', 'provenance'} or
            record['strategy'] not in STRATEGIES or type(record['holdout']) is not bool or
            any(not isinstance(record[key], str) or not 1 <= len(record[key]) <= 256
                for key in ('run_id', 'case_id', 'model_or_operator', 'provenance')) or
            any(record[key] is not None and (type(record[key]) is not int or record[key] < 0)
                for key in ('elapsed_ms', 'cost_nano_usd')) or
            type(record['usage']) is not dict or set(record['usage']) != {'input_tokens', 'output_tokens'} or
            any(value is not None and (type(value) is not int or value < 0) for value in record['usage'].values())):
        raise InvalidInput('invalid comparison record')
    return dict(schema_version='comparison-v1', **record, score=judge(view, case),
                provenance_verified=False,
                limitation='Shared source/scope/cause mechanism judge; external provenance and model quality require independent review.')


def _read(path):
    path = local_path(path)
    with path.open('rb') as stream:
        raw = stream.read(4_194_305)
    if len(raw) > 4_194_304:
        raise InvalidInput('comparison input limit')
    return json.loads(raw)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', required=True, help='JSON with record, persisted view, and private case specification')
    parser.add_argument('--output', required=True)
    args = parser.parse_args(argv)
    try:
        value = _read(args.input)
        if type(value) is not dict or set(value) != {'record', 'view', 'case'}:
            raise InvalidInput('invalid comparison envelope')
        value['case']['public'] = local_path(value['case']['public'])
        result = score_record(value['record'], value['view'], value['case'])
        with local_path(args.output).open('x') as stream:
            stream.write(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    except (InvalidInput, ValueError, TypeError, KeyError, OSError):
        raise SystemExit('comparison failed: invalid local input or destination') from None


if __name__ == '__main__':
    main()
