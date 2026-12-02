"""Read bounded protected file references without exposing values or paths."""

import os
from pathlib import Path
import stat


def private_directory(path, *, create=False):
    path = Path(path)
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError('runtime_directory_must_be_private_and_owned')
    return path


def read_secret(path, *, minimum=1, maximum=8192):
    try:
        parent = Path(path).parent.stat()
        if parent.st_uid != os.getuid() or parent.st_mode & 0o022:
            raise ValueError
        fd = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0))
        with os.fdopen(fd, 'rb') as source:
            info = os.fstat(source.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077 or info.st_size > maximum:
                raise ValueError
            value = source.read(maximum + 1)
        if not minimum <= len(value) <= maximum:
            raise ValueError
        return value
    except (OSError, ValueError):
        raise ValueError('secret_reference_must_be_private_owned_regular_and_bounded') from None


def secret_environment(service):
    result = {}
    for name, path in service.env_files.items():
        try:
            value = read_secret(path).decode('utf-8').removesuffix('\n')
            if '\x00' in value:
                raise ValueError
            result[name] = value
        except (ValueError, UnicodeError):
            raise ValueError('invalid_environment_secret_reference') from None
    return result
