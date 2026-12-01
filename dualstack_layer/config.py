"""Configuration models for the listening layer.

A :class:`ListenConfig` describes exactly which real sockets a generation must
own.  There are two supported shapes:

* ``dualstack`` — a single ``AF_INET6`` wildcard socket with
  ``IPV6_V6ONLY=0``.  On Linux (``net.ipv6.bindv6only=0`` by default and we
  force the option explicitly) it accepts native IPv6 connections and IPv4
  connections as ``::ffff:a.b.c.d`` mapped addresses.  **1 listener socket.**
* ``split`` — two independent sockets: an ``AF_INET`` listener and an
  ``AF_INET6`` listener with ``IPV6_V6ONLY=1``.  The lab defaults bind the
  loopback addresses ``127.0.0.1`` and ``::1``; set the hosts to
  ``0.0.0.0`` / ``::`` for all interfaces.  **2 listener sockets.**

``custom_specs`` exists for experiments that need a subset (e.g. an IPv6-only
old generation) or unusual address pairs.
"""

from __future__ import annotations

import socket
from dataclasses import dataclass, field
from enum import Enum
from typing import Sequence


class Mode(str, Enum):
    """Listener topology selected by a configuration generation."""

    DUALSTACK = "dualstack"
    SPLIT = "split"

    @classmethod
    def coerce(cls, value: "Mode | str") -> "Mode":
        return value if isinstance(value, Mode) else cls(str(value))


#: Number of real listening sockets each topology requires.
MODE_LISTENER_COUNT: dict[Mode, int] = {
    Mode.DUALSTACK: 1,
    Mode.SPLIT: 2,
}


@dataclass(frozen=True)
class ListenerSpec:
    """One socket that must be bound and listening for a generation."""

    family: int  # socket.AF_INET or socket.AF_INET6
    host: str
    port: int
    #: For AF_INET6: value of IPV6_V6ONLY.  ``None`` means "do not set".
    v6only: bool | None = None
    #: Human-readable label used in errors and reports.
    label: str = ""

    @property
    def family_name(self) -> str:
        return "ipv6" if self.family == socket.AF_INET6 else "ipv4"

    def endpoint(self) -> str:
        """Canonical ``host:port`` / ``[host]:port`` rendering."""
        if self.family == socket.AF_INET6:
            return f"[{self.host}]:{self.port}"
        return f"{self.host}:{self.port}"

    def bind_address(self) -> tuple:
        """Address tuple accepted by ``socket.bind``."""
        if self.family == socket.AF_INET6:
            return (self.host, self.port, 0, 0)
        return (self.host, self.port)


@dataclass(frozen=True)
class ListenConfig:
    """Full desired listener configuration for one generation."""

    port: int
    mode: Mode | str = Mode.SPLIT
    #: Split-mode IPv4 bind address (loopback by default for local experiments).
    ipv4_host: str = "127.0.0.1"
    #: Split-mode IPv6 bind address.
    ipv6_host: str = "::1"
    #: Dual-stack bind address (wildcard; v6only is forced to 0).
    dual_host: str = "::"
    backlog: int = 128
    #: Set SO_REUSEADDR on every listener (standard for reloadable services).
    reuseaddr: bool = True
    #: Set SO_REUSEPORT on every listener.  This is what lets the *next*
    #: generation bind the same port while the *previous* generation still
    #: holds it, giving a gapless switch with measurable coexistence.  It also
    #: means an unrelated legacy holder that did not set SO_REUSEPORT still
    #: causes a hard EADDRINUSE — the partial-occupancy case we test.
    reuseport: bool = True
    name: str = ""
    #: Optional explicit spec list (overrides ``mode``-derived specs).
    custom_specs: tuple[ListenerSpec, ...] | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.mode, Mode):
            object.__setattr__(self, "mode", Mode.coerce(self.mode))
        if not isinstance(self.port, int) or not (0 <= self.port <= 65535):
            raise ValueError(f"port must be an integer in [0, 65535], got {self.port!r}")
        if self.custom_specs is not None:
            object.__setattr__(self, "custom_specs", tuple(self.custom_specs))

    def specs(self) -> list[ListenerSpec]:
        """The complete, ordered set of sockets this config needs."""
        if self.custom_specs is not None:
            return list(self.custom_specs)
        if self.mode is Mode.DUALSTACK:
            return [
                ListenerSpec(
                    socket.AF_INET6,
                    self.dual_host,
                    self.port,
                    v6only=False,  # dual-stack: accept IPv4-mapped too
                    label="dualstack-v6",
                )
            ]
        return [
            ListenerSpec(
                socket.AF_INET,
                self.ipv4_host,
                self.port,
                label="split-ipv4",
            ),
            ListenerSpec(
                socket.AF_INET6,
                self.ipv6_host,
                self.port,
                v6only=True,  # strict IPv6-only so the two sets are independent
                label="split-ipv6",
            ),
        ]

    def listener_count(self) -> int:
        """Number of sockets a successful activation of this config owns."""
        return len(self.specs())

    def describe(self) -> str:
        kind = self.name or self.mode.value
        eps = ", ".join(s.endpoint() for s in self.specs())
        return f"{kind}(port={self.port}, listeners={self.listener_count()}, [{eps}])"


def free_tcp_port(host: str = "127.0.0.1") -> int:
    """Ask the kernel for a free TCP port (race-prone under heavy parallelism;
    intended for local lab tests that use ports sequentially)."""
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.bind((host, 0))
        return int(probe.getsockname()[1])
    finally:
        probe.close()
