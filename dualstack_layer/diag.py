"""Kernel-level diagnostics and the listener-resource coexistence ledger.

``/proc/net/tcp`` and ``/proc/net/tcp6`` expose one ``LISTEN`` row per real
listening socket (``st == 0A``).  Because every listener socket — including
``SO_REUSEPORT`` duplicates — gets its own row/inode, counting rows on a port
is an independent way to verify how many listener resources actually coexist
during a switch (as opposed to the layer's own bookkeeping).
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass

from .config import MODE_LISTENER_COUNT, Mode


@dataclass(frozen=True)
class ListenRow:
    family: str  # "ipv4" (from /proc/net/tcp) or "ipv6" (/proc/net/tcp6)
    local_address_hex: str
    port: int
    inode: str

    def is_loopback(self) -> bool:
        upper = self.local_address_hex.upper()
        if self.family == "ipv4":
            # 127.0.0.1 is stored little-endian in /proc/net/tcp -> 0100007F.
            return upper == "0100007F"
        # ::1 is the 32-hex-char IPv6 address ending in ...00000001.
        return upper == "00000000000000000000000001000000"


def _parse_listen_rows(path: str, family: str, port: int) -> list[ListenRow]:
    rows: list[ListenRow] = []
    try:
        with open(path, "r", encoding="ascii") as fh:
            for lineno, line in enumerate(fh):
                if lineno == 0:
                    continue  # header
                fields = line.split()
                if len(fields) < 10:
                    continue
                local = fields[1]
                state = fields[3]
                if state != "0A":  # TCP_LISTEN
                    continue
                addr_hex, _, port_hex = local.rpartition(":")
                try:
                    row_port = int(port_hex, 16)
                except ValueError:
                    continue
                if row_port != port:
                    continue
                rows.append(ListenRow(family=family, local_address_hex=addr_hex,
                                      port=row_port, inode=fields[9]))
    except FileNotFoundError:
        pass
    return rows


def count_listen_rows(port: int) -> list[ListenRow]:
    """Return all kernel ``LISTEN`` rows for ``port`` across v4 and v6."""
    return (_parse_listen_rows("/proc/net/tcp", "ipv4", port)
            + _parse_listen_rows("/proc/net/tcp6", "ipv6", port))


def count_listening_sockets(port: int) -> int:
    """Number of real listening sockets currently held on ``port``."""
    return len(count_listen_rows(port))


@dataclass(frozen=True)
class SwitchResource:
    """Peak listener-socket count for one configuration transition."""

    old_mode: str
    new_mode: str
    old_listeners: int
    new_listeners: int
    #: Listener resources that must be open simultaneously at the peak:
    #: the old generation is still serving while every new socket has bound.
    peak_coexisting: int
    after_switch: int

    def as_dict(self) -> dict:
        return dataclasses.asdict(self)


def required_coexisting_listeners(old_mode: Mode | str, new_mode: Mode | str) -> int:
    """Peak number of listening sockets that must coexist for one switch."""
    old = Mode.coerce(old_mode)
    new = Mode.coerce(new_mode)
    return MODE_LISTENER_COUNT[old] + MODE_LISTENER_COUNT[new]


def switch_resource_matrix() -> list[SwitchResource]:
    """Full coexistence matrix for every topology transition."""
    out: list[SwitchResource] = []
    for old in Mode:
        for new in Mode:
            old_n = MODE_LISTENER_COUNT[old]
            new_n = MODE_LISTENER_COUNT[new]
            out.append(SwitchResource(
                old_mode=old.value,
                new_mode=new.value,
                old_listeners=old_n,
                new_listeners=new_n,
                peak_coexisting=old_n + new_n,
                after_switch=new_n,
            ))
    return out


def format_matrix() -> str:
    corner = "old\\new"
    header = f"  {corner:<14}{'dualstack(1)':>16}{'split(2)':>16}"
    lines = [
        "一次配置切换期间需要并存的监听套接字数（旧代未关闭 + 新代全部绑定）:",
        header,
    ]
    for old in Mode:
        cells = []
        for new in Mode:
            peak = MODE_LISTENER_COUNT[old] + MODE_LISTENER_COUNT[new]
            cells.append(f"{peak:>16}")
        label = f"{old.value}({MODE_LISTENER_COUNT[old]})"
        lines.append(f"  {label:<14}" + "".join(cells))
    lines.append("")
    lines.append("  典型 dualstack <-> split 切换峰值 = 1 + 2 = 3 个监听套接字;")
    lines.append("  split -> split 同端口重建峰值 = 2 + 2 = 4; dual -> dual = 1 + 1 = 2。")
    return "\n".join(lines)
