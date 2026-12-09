"""Explicit pre-loop product bootstrap. No import-time startup."""
import argparse
import asyncio
import json


def main():
    from ..models.http import HTTPFailure
    try:
        _main()
    except (ValueError, OSError, RuntimeError, HTTPFailure) as error:
        raise SystemExit("operation failed: " + type(error).__name__) from None
    except Exception as error:
        from ..domain.errors import PlatformError
        if isinstance(error, PlatformError):
            raise SystemExit("operation failed: " + type(error).__name__) from None
        raise


def _main():
    parser = argparse.ArgumentParser(description='Local read-only incident investigation platform')
    parser.add_argument('command', choices=('serve', 'validate-config', 'init-config', 'local-check', 'cases', 'evaluate', 'collect', 'backup', 'restore'))
    parser.add_argument('--config')
    parser.add_argument('--version', action='version', version='AgentTaskPlatform 1.0.0')
    parser.add_argument('--port', type=int, default=8000)
    parser.add_argument('--output')
    parser.add_argument('--input')
    parser.add_argument('--data-dir')
    args = parser.parse_args()
    from .config import local_path
    if args.command in ('init-config', 'local-check'):
        if not args.output:
            parser.error('--output required')
        if args.command == 'init-config':
            from .bootstrap import init_config
            print(json.dumps(init_config(args.output)))
        else:
            from ..evaluation.local_check import run
            print(json.dumps(run(args.output)))
        return
    if args.command == 'evaluate':
        if not args.output:
            parser.error('--output required')
        from ..evaluation.run import main as evaluate
        evaluate(['--output', args.output])
        return
    if args.command == 'cases':
        if not args.output:
            parser.error('--output required')
        from ..evaluation.cases import CASES, generate
        directory = local_path(args.output)
        if directory.exists():
            parser.error('case output directory must not exist')
        records = []
        for case in CASES:
            for missing in (False, True):
                name = case.name + ('-missing' if missing else '-full')
                record = generate(case, directory / name, missing=missing)
                records.append(dict(name=name, source_root=str(record['public']), files=record['files'],
                                    incident=record['incident'], time_window=record['time_window']))
        (directory / 'catalog.json').write_text(json.dumps(records, indent=2) + '\n')
        print(json.dumps(dict(cases=10, variants=20, origin='local_discrete_simulation')))
        return
    if args.command in ('backup', 'restore'):
        if not args.data_dir:
            parser.error('--data-dir required')
        from .maintenance import backup, restore
        if args.command == 'backup':
            if not args.output:
                parser.error('--output required')
            print(json.dumps(backup(args.data_dir, args.output)))
        else:
            if not args.input:
                parser.error('--input required')
            print(json.dumps(restore(args.input, args.data_dir)))
        return
    if args.command == 'collect':
        if not args.config or not args.output:
            parser.error('--config and --output required')
        from ..diagnostics.config import load_collectors
        from ..diagnostics.collect import save_snapshot
        spec, collectors = load_collectors(args.config)
        for collector in collectors:
            collector.prepare()
        async def collect():
            return [await collector.collect(spec['service'], spec['start_us'], spec['end_us']) for collector in collectors]
        files = save_snapshot(args.output, asyncio.run(collect()))
        print(json.dumps(dict(files=files, review_required=True)))
        return
    if not args.config:
        parser.error('--config required')
    from .config import ProductConfig
    config = ProductConfig.load(args.config)
    if args.command == 'validate-config':
        # No database, DNS, model call, subprocess or server startup.
        print(json.dumps(dict(valid=True, snapshots=len(config.snapshots), read_only=True)))
        return
    if not 1 <= args.port <= 65535:
        parser.error('--port must be 1 to 65535')
    import socket
    from .host import ProductHost
    from .server import serve_host
    # Bind before native workers: invalid/occupied ports cannot strand a host.
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(('127.0.0.1', args.port))
        listener.listen(128)
        host = ProductHost(config)
        asyncio.run(serve_host(host, port=args.port, sockets=[listener]))
    finally:
        listener.close()


if __name__ == '__main__':
    main()
