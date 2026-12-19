"""Optional decoding shapes for diagnostic decision-v1. The runtime validates every proposal."""


def record(**properties):
    return dict(type='object', properties=properties, required=list(properties), additionalProperties=False)


def items(schema, minimum=0, maximum=8):
    return dict(type='array', items=schema, minItems=minimum, maxItems=maximum)


TEXT = {'type': 'string'}
INTEGER = {'type': 'integer'}


def envelope(kind, body):
    return record(schema_version={'const': 1}, type={'const': kind}, body=body)


PLAN = envelope(
    'plan',
    record(
        goal=TEXT,
        steps=items(
            record(
                label={'type': 'string', 'pattern': '^[A-Za-z0-9_-]{1,32}$'},
                objective=TEXT,
                depends_on=items(TEXT, maximum=7),
                proposed_tools=items(TEXT, maximum=3),
                done_when=TEXT,
            ),
            minimum=1,
        ),
    ),
)


def report_schema(ref=TEXT, *, numbered=False, scope=None, verified=(), failed=()):
    refs = items(ref)
    fact = (
        record(claim_id=TEXT, evidence_refs=items(ref, minimum=1, maximum=1))
        if numbered
        else record(claim_id=TEXT, text=TEXT, evidence_refs=items(ref, minimum=1))
    )
    report = envelope(
        'report',
        record(
            scope={'const': scope} if scope is not None else TEXT,
            observed_facts=items(fact),
            hypotheses=items(
                record(text=TEXT, support_refs=refs, counter_refs=refs, missing=items(TEXT, minimum=1))
            ),
            supported_root_causes=items(
                record(
                    cause_id=TEXT,
                    support_refs=items(ref, minimum=1),
                    counter_refs=refs,
                    verification_refs=items(ref, minimum=1),
                    confidence={'const': 'supported_by_source_replay'},
                )
            ),
            outcome={'enum': ['insufficient_evidence', 'root_cause_supported']},
            missing_evidence=items(TEXT, minimum=1),
            recommendations=items(
                record(
                    change=TEXT, validation=TEXT, rollback=TEXT, execution_status={'const': 'not_executed'}
                )
            ),
            limitations=items(TEXT, minimum=1),
        ),
    )
    if numbered:
        # A supported claim requires a verified excerpt. Abstention is always
        # allowed, and the transaction remains authoritative for all claims.
        body = report['properties']['body']['properties']
        # No speculative cause or proposed fix on the abstention path.
        no = record(
            **{
                **body,
                'supported_root_causes': {'const': []},
                'hypotheses': {'const': []},
                'recommendations': {'const': []},
                'outcome': {'const': 'insufficient_evidence'},
            }
        )
        if not verified:
            # When all replays failed, cite the failed experiment itself, not
            # just a symptom. The evidence appendix still includes all logs.
            if failed:
                replay = record(claim_id=TEXT, evidence_refs=items({'enum': list(failed)}, 1, 1))
                no['properties']['observed_facts'] = items(replay, minimum=1)
            report['properties']['body'] = no
        else:
            roots = body['supported_root_causes']
            roots['items']['properties']['verification_refs'] = items({'enum': list(verified)}, minimum=1)
            yes = record(
                **{
                    **body,
                    'supported_root_causes': dict(roots, minItems=1),
                    'outcome': {'const': 'root_cause_supported'},
                }
            )
            report['properties']['body'] = {'oneOf': [yes, no]}
    return report


def paths_for(sources, allowed_kinds, *, observations=False):
    paths = [
        path
        for path, kind in sources.items()
        if kind in allowed_kinds and (not observations or path.startswith('observations/'))
    ]
    if len(paths) > 24 or sum(len(path.encode()) for path in paths) > 2048:
        return TEXT
    return {'enum': paths} if paths else None


def action_shapes(sources):
    actions = []
    logs = paths_for(sources, ('log',))
    if logs:
        common = dict(source=logs, time_start=INTEGER, time_end=INTEGER, limit=INTEGER)
        for key in ('keyword', 'request_id'):
            args = record(**common, **{key: TEXT})
            args['properties'].update(keyword=TEXT, request_id=TEXT, start_line=INTEGER, start_byte=INTEGER)
            actions.append(record(tool_name={'const': 'query_logs'}, args=args))
    for names, kinds, observations in (
        (('read_file',), ('code', 'config', 'release', 'experiment'), False),
        (('read_config',), ('config',), False),
        (
            ('query_metrics', 'query_traces', 'query_deployments', 'service_info', 'verify_hypothesis'),
            ('experiment',),
            True,
        ),
    ):
        paths = paths_for(sources, kinds, observations=observations)
        if paths:
            args = record(path=paths, start_line=INTEGER, end_line=INTEGER)
            args['properties']['start_byte'] = INTEGER
            actions.append(record(tool_name={'enum': names}, args=args))
    return actions


def response_format(name, sources, *, numbers=None, scope=None, verified=(), failed=()):
    if name == 'diagnostic-plan':
        schema = PLAN
    elif name == 'diagnostic-report' and numbers is not None:
        schema = report_schema(
            {'enum': numbers} if numbers else TEXT, numbered=True, scope=scope, verified=verified, failed=failed
        )
    else:
        schema = report_schema(scope=scope)
        if name == 'diagnostic-act-or-report' and (actions := action_shapes(sources)):
            act = envelope(
                'act',
                record(
                    plan_version=INTEGER,
                    step_label=TEXT,
                    actions=items({'anyOf': actions}, minimum=1, maximum=3),
                ),
            )
            schema = {'oneOf': [act, schema]}
    return {'type': 'json_schema', 'json_schema': {'name': name, 'schema': schema}}
