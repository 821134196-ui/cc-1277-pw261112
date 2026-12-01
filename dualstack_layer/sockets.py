"""Real socket construction with all-or-nothing binding.

:func:`build_listener_set` creates every socket required by a
:class:`~dualstack_layer.config.ListenConfig`, applies the standard options,
binds and listens.  Binding is sequential and **atomic from the caller's point
of view**: if any spec fails (e.g. ``EADDRINUSE`` because a legacy
configuration still holds one address), every socket already created for this
attempt is closed and a :class:`BindSetError` is raised.  A partially bound set
is therefore never returned and can never be published as "available".
"""

from __future__ import annotations

import errno
import socket
from dataclasses import dataclass

from .config import ListenConfig, ListenerSpec


class BindSetError(OSError):
    """A listener set could not be brought up completely.

    All sockets created before the failure have already been closed; no
    partially bound listener survives from the failed attempt.
    """

    def __init__(
        self,
        message: str,
        *,
        config: ListenConfig,
        failed_spec: ListenerSpec,
        os_error: OSError,
        bound_count: int,
    ) -> None:
        super().__init__(message)
        self.config = config
        self.failed_spec = failed_spec
        self.os_error = os_error
        self.errno: int | None = os_error.errno
        self.bound_count = bound_count

    def __str__(self) -> str:  # pragma: no cover - trivial
        return (
            f"listener set bind failed for {self.config.describe()}: "
            f"spec {self.failed_spec.endpoint()} ({self.failed_spec.label or self.failed_spec.family_name}) "
            f"-> {self.os_error!r}; {self.bound_count} sibling socket(s) rolled back"
        )


@dataclass
class ListenerSet:
    """The concrete, live sockets owned by one configuration generation."""

    config: ListenConfig
    generation: int
    sockets: list[socket.socket]
    specs: list[ListenerSpec]
    endpoints: list[str]

    @property
    def count(self) -> int:
        """Number of listening sockets in this set."""
        return len(self.sockets)

    def socket_for(self, spec: ListenerSpec) -> socket.socket:
        for s, sp in zip(self.sockets, self.specs):
            if sp is spec or sp == spec:
                return s
        raise KeyError(spec)

    def close(self) -> None:
        """Close every listener socket.  Established connections are untouched
        (they belong to handler threads / generations, not to the set)."""
        for sock in self.sockets:
            try:
                sock.close()
            except OSError:
                pass

    def __enter__(self) -> "ListenerSet":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


def _apply_options(sock: socket.socket, config: ListenConfig, spec: ListenerSpec) -> None:
    if config.reuseaddr:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if config.reuseport and hasattr(socket, "SO_REUSEPORT"):
        # Required for gapless replacement of our own generations on the same
        # addr:port.  When a colliding peer (legacy holder) did NOT set
        # SO_REUSEPORT, bind() still fails with EADDRINUSE — the desired
        # partial-occupancy signal.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    if spec.family == socket.AF_INET6 and spec.v6only is not None and hasattr(
        socket, "IPV6_V6ONLY"
    ):
        sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1 if spec.v6only else 0)


def build_listener_set(config: ListenConfig, generation: int = 0) -> ListenerSet:
    """Bind and listen on every spec of ``config`` or raise :class:`BindSetError`.

    On failure all sockets created during the attempt are closed before the
    exception propagates.
    """
    specs = config.specs()
    sockets: list[socket.socket] = []
    current: ListenerSpec | None = None
    try:
        for spec in specs:
            current = spec
            sock = socket.socket(spec.family, socket.SOCK_STREAM)
            try:
                _apply_options(sock, config, spec)
                sock.bind(spec.bind_address())
                sock.listen(config.backlog)
                # Non-blocking accept loop drains pending connections with
                # accept() until BlockingIOError.
                sock.setblocking(False)
            except BaseException:
                sock.close()
                raise
            sockets.append(sock)
    except OSError as exc:
        failed = current if current is not None else specs[0]
        # Roll back every socket this attempt successfully created.
        for sock in sockets:
            try:
                sock.close()
            except OSError:
                pass
        raise BindSetError(
            f"bind failed on {failed.endpoint()}",
            config=config,
            failed_spec=failed,
            os_error=exc,
            bound_count=len(sockets),
        ) from exc

    endpoints = [spec.endpoint() for spec in specs]
    return ListenerSet(
        config=config,
        generation=generation,
        sockets=sockets,
        specs=specs,
        endpoints=endpoints,
    )


def is_address_in_use(exc: OSError) -> bool:
    return exc.errno in (errno.EADDRINUSE, errno.EACCES)
