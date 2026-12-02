import argparse
from importlib.metadata import version

from .config import load_config
from .supervisor import ReadinessError, Supervisor


def main() -> None:
    parser = argparse.ArgumentParser(description="Independent Python service runtime")
    parser.add_argument("--version", action="version", version=version("serve-runner"))
    sub = parser.add_subparsers(dest="command", required=True)
    validate = sub.add_parser("validate", help="validate a service topology")
    validate.add_argument("config", nargs="?", default="serve.toml")
    start = sub.add_parser("start", help="supervise a service topology")
    start.add_argument("config", nargs="?", default="serve.toml")
    args = parser.parse_args()
    try:
        manager = load_config(args.config)
    except (OSError, ValueError, TypeError) as exc:
        parser.error(str(exc))
    if args.command == "validate":
        print("Valid startup order: " + ", ".join(s.name for s in manager.start_order))
    else:
        try:
            raise SystemExit(Supervisor(manager).run_sync())
        except ReadinessError as exc:
            parser.exit(1, f"Service readiness failed: {exc}\n")
        except ValueError as exc:
            parser.error(str(exc))
        except OSError as exc:
            parser.exit(1, f"Unable to start service: {type(exc).__name__}\n")
