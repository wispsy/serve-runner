"""Dedicated child bootstrap: resource ceilings followed by literal exec."""

import json
import os
import sys

from .resources import ResourcePolicy


def main():
    try:
        policy, command = json.loads(sys.argv[1]), sys.argv[2:]
        if not isinstance(policy, dict) or not command:
            raise ValueError("invalid child setup")
        ResourcePolicy(**policy).apply()
        os.execvpe(command[0], command, os.environ)
    except Exception as error:
        # Commands and exception messages can contain secrets; never print either.
        print("Resource-limited command setup failed (" + type(error).__name__ + ")", file=sys.stderr)
        return 126


if __name__ == "__main__":
    raise SystemExit(main())
