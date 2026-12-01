"""Small real-socket client used by tests and the live experiment.

Each :class:`TagClient` owns one TCP connection (IPv4 or IPv6), reads the
server's WELCOME banner, and speaks the tagged line protocol.  It is intended
for one thread per client; run many of them concurrently to exercise both
address families at once.
"""

from __future__ import annotations

import socket

from .protocol import Welcome, parse_welcome


class TagClient:
    def __init__(
        self,
        family: str = "ipv4",
        host: str = "127.0.0.1",
        port: int = 0,
        timeout: float = 5.0,
        read_welcome: bool = True,
    ) -> None:
        if family not in ("ipv4", "ipv6"):
            raise ValueError(f"family must be 'ipv4' or 'ipv6', got {family!r}")
        self.family_name = family
        self.host = host
        self.port = port
        self._sock = socket.socket(
            socket.AF_INET if family == "ipv4" else socket.AF_INET6,
            socket.SOCK_STREAM,
        )
        self._sock.settimeout(timeout)
        if family == "ipv6":
            self._sock.connect((host, port, 0, 0))
        else:
            self._sock.connect((host, port))
        self._reader = self._sock.makefile("r", encoding="utf-8", newline="\n")
        self.welcome: Welcome | None = None
        if read_welcome:
            line = self._reader.readline()
            if not line:
                raise ConnectionError("server closed connection before WELCOME")
            self.welcome = parse_welcome(line)
            # The configured host/family should agree with the normalized
            # client family reported by a dual-stack listener.
            if self.welcome.family != family:
                # A dual-stack listener reports the *real* family; for an
                # explicit AF_INET client to 127.0.0.1 it is always ipv4.
                raise AssertionError(
                    f"family mismatch: client={family} banner={self.welcome.family} "
                    f"peer={self.welcome.peer}"
                )

    @property
    def sock(self) -> socket.socket:
        return self._sock

    def _request(self, command: str, timeout: float | None = None) -> str:
        if timeout is not None:
            self._sock.settimeout(timeout)
        if not command.endswith("\n"):
            command = command + "\n"
        self._sock.sendall(command.encode("utf-8"))
        line = self._reader.readline()
        if line == "":
            raise ConnectionError("server closed the connection")
        return line.strip()

    def ping(self, seq: str | int | None = None, timeout: float | None = None) -> str:
        if seq is None:
            return self._request("PING", timeout=timeout)
        return self._request(f"PING {seq}", timeout=timeout)

    def echo(self, text: str, timeout: float | None = None) -> str:
        return self._request(f"ECHO {text}", timeout=timeout)

    def quit(self) -> None:
        try:
            self._request("QUIT", timeout=2.0)
        except OSError:
            pass
        self.close()

    def close(self) -> None:
        try:
            self._reader.close()
        except OSError:
            pass
        try:
            self._sock.close()
        except OSError:
            pass

    def __enter__(self) -> "TagClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


def connect_pair(port: int, timeout: float = 5.0) -> tuple[TagClient, TagClient]:
    """Open one IPv4 and one IPv6 client against the same port."""
    v4 = TagClient("ipv4", "127.0.0.1", port, timeout=timeout)
    v6 = TagClient("ipv6", "::1", port, timeout=timeout)
    return v4, v6
