"""Parent-owned listener sockets and explicit systemd activation adoption."""

import os
from pathlib import Path
import socket
import stat


class ListeningSocket:
    def __init__(self, sock, *, path=None, identity=None):
        if sock.family not in (socket.AF_INET, socket.AF_INET6, socket.AF_UNIX) or sock.type != socket.SOCK_STREAM:
            raise ValueError("listener must be a TCP or Unix stream socket")
        address = sock.getsockname()
        if not address or isinstance(address, tuple) and address[1] == 0:
            raise ValueError("listener must be bound")
        try:
            sock.getpeername()
        except OSError:
            pass
        else:
            raise ValueError("connected sockets cannot be listeners")
        sock.setblocking(False)
        sock.set_inheritable(False)
        self.socket, self.path, self._identity = sock, path, identity

    @property
    def address(self):
        return self.socket.getsockname()

    @classmethod
    def tcp(cls, host="127.0.0.1", port=0, *, backlog=128):
        if type(port) is not int or not 0 <= port <= 65535 or type(backlog) is not int or backlog <= 0:
            raise ValueError("invalid TCP port or backlog")
        sock = socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((host, port))
            sock.listen(backlog)
            return cls(sock)
        except BaseException:
            sock.close()
            raise

    @classmethod
    def unix(cls, path, *, mode=0o600, backlog=128):
        if not hasattr(socket, "AF_UNIX"):
            raise NotImplementedError("Unix listeners require POSIX sockets")
        if type(mode) is not int or not 0 <= mode <= 0o777 or type(backlog) is not int or backlog <= 0:
            raise ValueError("invalid Unix permissions or backlog")
        path = Path(path).absolute()
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        identity = None
        try:
            sock.bind(str(path))
            metadata = path.lstat()
            identity = (metadata.st_dev, metadata.st_ino)
            path.chmod(mode)
            sock.listen(backlog)
            return cls(sock, path=path, identity=identity)
        except BaseException:
            sock.close()
            cls._unlink(path, identity)
            raise

    @classmethod
    def duplicate(cls, sock):
        duplicate = sock.dup()
        try:
            return cls(duplicate)
        except BaseException:
            duplicate.close()
            raise

    @staticmethod
    def _unlink(path, identity):
        if path is not None and identity is not None:
            try:
                metadata = path.lstat()
                if stat.S_ISSOCK(metadata.st_mode) and (metadata.st_dev, metadata.st_ino) == identity:
                    path.unlink()
            except FileNotFoundError:
                pass

    def close(self):
        self.socket.close()
        self._unlink(self.path, self._identity)


def listeners_from_systemd(*, environment=None):
    """Adopt the matching process's fd 3..N; originals become caller-owned.

    Call early, before creating threads/event loops or spawning children.
    """
    env = os.environ if environment is None else environment
    values = {key: env.pop(key, None) for key in ("LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES", "LISTEN_PIDFDID")}
    if values["LISTEN_PID"] != str(os.getpid()):
        return ()
    if values["LISTEN_PIDFDID"] is not None:
        if not hasattr(os, "pidfd_open"):
            return ()
        descriptor = os.pidfd_open(os.getpid())
        try:
            if values["LISTEN_PIDFDID"] != str(os.fstat(descriptor).st_ino):
                return ()
        finally:
            os.close(descriptor)
    raw = values["LISTEN_FDS"]
    if raw is None or not raw.isascii() or not raw.isdecimal() or len(raw) > 3 or not 0 <= int(raw) <= 128:
        raise ValueError("LISTEN_FDS must describe at most 128 sockets")
    listeners = []
    try:
        for descriptor in range(3, 3 + int(raw)):
            sock = socket.socket(fileno=descriptor)
            try:
                listeners.append(ListeningSocket(sock))
            except BaseException:
                sock.close()
                raise
        return tuple(listeners)
    except BaseException:
        for listener in listeners:
            listener.close()
        raise
