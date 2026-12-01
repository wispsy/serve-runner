import argparse
from importlib.metadata import version

from .config import load_config


def main() -> None:
    parser = argparse.ArgumentParser(description="Independent Python service runtime")
    parser.add_argument("--version", action="version", version=version("serve-runner"))
    sub = parser.add_subparsers(dest="command", required=True)
    validate = sub.add_parser("validate", help="validate a service topology")
    validate.add_argument("config", nargs="?", default="serve.toml")
    args = parser.parse_args()
    try:
        manager = load_config(args.config)
    except (OSError, ValueError, TypeError) as exc:
        parser.error(str(exc))
    print("Valid startup order: " + ", ".join(s.name for s in manager.start_order))
