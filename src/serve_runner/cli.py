import argparse
import asyncio
from importlib.metadata import version
import json
import sys
from pathlib import Path

from .control import ControlClient, ControlError
from .listeners import listeners_from_systemd
from .operations import doctor, generate_nginx, generate_systemd, load_profile
from .runtime import run_profile


class Parser(argparse.ArgumentParser):
    def error(self, message):
        super().error('invalid command line or configuration; use --help')


def main() -> None:
    parser = Parser(description='Independent Python service runtime')
    parser.add_argument('--version', action='version', version=version('serve-runner'))
    sub = parser.add_subparsers(dest='command', required=True)
    for name in ('validate', 'start', 'status', 'inspect', 'scale', 'reload', 'logs', 'stop', 'doctor'):
        command = sub.add_parser(name)
        if name == 'scale':
            command.add_argument('size', type=int)
        command.add_argument('config', nargs='?', default='serve.toml')
        command.add_argument('--runtime-dir', default=argparse.SUPPRESS)
        command.add_argument('--token-file', default=argparse.SUPPRESS)
        if name == 'logs':
            command.add_argument('--limit', type=int, default=32)
    generate = sub.add_parser('generate', help='print reviewable configuration without installing it')
    generate.add_argument('profile', choices=('systemd', 'nginx'))
    generate.add_argument('config', nargs='?', default='serve.toml')
    generate.add_argument('--executable', default=str(Path(sys.executable).with_name('serve-runner')))
    generate.add_argument('--user', default='serve-runtime')
    generate.add_argument('--unit', default='serve-runtime')
    generate.add_argument('--host', default='127.0.0.1')
    generate.add_argument('--port', type=int, default=8000)
    generate.add_argument('--server-name', default='localhost')
    generate.add_argument('--listen-host', default='0.0.0.0')
    generate.add_argument('--listen-port', type=int, default=80)
    args = parser.parse_args()
    try:
        if args.command == 'generate' and args.profile == 'nginx':
            print(generate_nginx(host=args.host, port=args.port, server_name=args.server_name, listen_host=args.listen_host, listen_port=args.listen_port), end='')
            return
        overrides = {name: getattr(args, source) for name,source in (('directory', 'runtime_dir'), ('token_file', 'token_file')) if hasattr(args, source)}
        profile = load_profile(args.config, overrides=overrides)
        if args.command == 'validate':
            print('Valid startup order: ' + ', '.join(s.name for s in profile.manager.start_order))
        elif args.command == 'doctor':
            print(json.dumps(doctor(profile), sort_keys=True))
        elif args.command == 'generate':
            print(generate_systemd(profile, args.config, args.executable, user=args.user, unit=args.unit), end='')
        elif args.command == 'start':
            # Adopt activation before opening an event loop or spawning children.
            listeners = listeners_from_systemd()
            try:
                result = asyncio.run(run_profile(profile, listeners=listeners))
            finally:
                for listener in listeners:
                    listener.close()
            raise SystemExit(result)
        else:
            arguments = {'size': args.size} if args.command == 'scale' else {'limit': args.limit} if args.command == 'logs' else {}
            result = asyncio.run(ControlClient(profile.runtime).request(args.command, **arguments))
            print(json.dumps(result, sort_keys=True))
    except ControlError:
        parser.exit(1, "Local control request failed; check authorization and runtime status\n")
    except (OSError, ValueError, TypeError, KeyError):
        parser.error('invalid deployment profile')
    except Exception:
        parser.exit(1, 'Runtime operation failed; inspect sanitized status and operational logs\n')
