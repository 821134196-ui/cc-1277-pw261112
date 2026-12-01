"""A small line-based experiment protocol that makes handler affinity visible.

On connect the server sends one welcome line::

    WELCOME gen=<generation> handler=<handler-id> family=<ipv4|ipv6> peer=<addr>

Then the client sends newline-terminated commands:

* ``PING [seq]`` -> ``PONG gen=.. handler=.. family=.. seq=..``
* ``ECHO <text>`` -> ``ECHO <text> gen=.. handler=..``
* ``QUIT`` -> ``BYE gen=.. handler=..`` and the handler returns.

Because every reply echoes the *pinned* generation/handler, a test can prove
that a connection accepted before a reload is still served by the old handler
after the switch.
"""

from __future__ import annotations

from dataclasses import dataclass

from .generation import Connection


@dataclass
class TaggedEcho:
    """Handler factory/callable with a stable, observable identity."""

    handler_id: str = "echo"
    send_banner: bool = True

    def __call__(self, conn: Connection) -> None:
        reader = conn.sock.makefile("r", encoding="utf-8", newline="\n")
        try:
            if self.send_banner:
                conn.sendall(
                    f"WELCOME gen={conn.generation} handler={conn.handler_id} "
                    f"family={conn.client_family} peer={conn.peer_host}\n"
                )
            seq = 0
            while True:
                line = reader.readline()
                if line == "":  # peer closed (EOF)
                    return
                line = line.strip()
                if not line:
                    continue
                parts = line.split(maxsplit=1)
                command = parts[0].upper()
                arg = parts[1] if len(parts) > 1 else ""
                tag = f"gen={conn.generation} handler={conn.handler_id} family={conn.client_family}"
                if command == "PING":
                    seq += 1
                    req_seq = arg.strip() if arg.strip() else str(seq)
                    conn.sendall(f"PONG {tag} seq={req_seq}\n")
                elif command == "ECHO":
                    conn.sendall(f"ECHO {arg} {tag}\n")
                elif command == "QUIT":
                    conn.sendall(f"BYE {tag}\n")
                    return
                else:
                    # Tolerant default: echo the raw command with the tag.
                    conn.sendall(f"ECHO {line} {tag}\n")
        except (OSError, ConnectionError):
            return
        finally:
            try:
                reader.close()
            except OSError:
                pass


@dataclass(frozen=True)
class Welcome:
    generation: int
    handler_id: str
    family: str
    peer: str
    raw: str

    def affinity_tag(self) -> str:
        """The tag every later reply on this connection must carry."""
        return f"gen={self.generation} handler={self.handler_id} family={self.family}"


def parse_welcome(line: str) -> Welcome:
    line = line.strip()
    if not line.startswith("WELCOME "):
        raise ValueError(f"expected WELCOME line, got {line!r}")
    fields: dict[str, str] = {}
    for token in line.split()[1:]:
        if "=" in token:
            key, value = token.split("=", 1)
            fields[key] = value
    try:
        return Welcome(
            generation=int(fields["gen"]),
            handler_id=fields["handler"],
            family=fields["family"],
            peer=fields.get("peer", ""),
            raw=line,
        )
    except KeyError as exc:  # pragma: no cover - defensive
        raise ValueError(f"malformed WELCOME line {line!r}") from exc
