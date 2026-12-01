"""A configuration generation: one listener set + one pinned handler.

Every accepted connection is wrapped in a :class:`Connection` that records the
generation and handler id of the listener that accepted it, and is dispatched
to that generation's handler thread.  When a reload retires a generation we
stop its accept loop and close its *listener* sockets only; the already
accepted connection sockets and their handler threads keep running until the
peer closes or the handler returns.  That is the "accepted connections stay
with their original handler" guarantee.
"""

from __future__ import annotations

import selectors
import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Callable

from .sockets import ListenerSet

#: Handler callable: receives the pinned :class:`Connection`.
Handler = Callable[["Connection"], None]


def normalize_peer(peer: tuple, accepted_family: int) -> tuple[str, int, str]:
    """Return ``(client_family, normalized_host, port)``.

    A dual-stack AF_INET6 socket reports IPv4 clients as
    ``::ffff:127.0.0.1``; normalize that to ``ipv4`` / ``127.0.0.1`` so
    experiments can count real IPv4 and IPv6 clients correctly.
    """
    host = peer[0]
    port = int(peer[1])
    mapped_prefix = "::ffff:"
    if host.lower().startswith(mapped_prefix):
        return "ipv4", host[len(mapped_prefix):], port
    if accepted_family == socket.AF_INET or ":" not in host:
        return "ipv4", host, port
    return "ipv6", host, port


@dataclass(eq=False)
class Connection:
    """One accepted TCP connection, pinned to the generation that accepted it.

    ``eq=False`` keeps object-identity hashing so connections can live in a
    ``set`` of active sessions (dataclasses otherwise generate ``__eq__`` and
    disable ``__hash__``).
    """

    sock: socket.socket
    peer_host: str
    peer_port: int
    client_family: str  # "ipv4" | "ipv6" — the real client family
    listener_endpoint: str
    generation: int
    handler_id: str
    accepted_at: float = field(default_factory=time.monotonic)
    _close_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    closed: bool = False

    def sendall(self, data: bytes | str) -> None:
        if isinstance(data, str):
            data = data.encode("utf-8")
        self.sock.sendall(data)

    def close(self) -> None:
        with self._close_lock:
            if self.closed:
                return
            self.closed = True
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return (
            f"Connection(gen={self.generation} handler={self.handler_id!r} "
            f"family={self.client_family} peer={self.peer_host}:{self.peer_port} "
            f"via={self.listener_endpoint})"
        )


class Generation:
    """One live listener set plus its accept loop and connection sessions."""

    def __init__(
        self,
        generation_id: int,
        listener_set: ListenerSet,
        handler: Handler,
        handler_id: str,
    ) -> None:
        self.gid = generation_id
        self.set = listener_set
        self.handler = handler
        self.handler_id = handler_id

        self.stop_event = threading.Event()
        self._selector = selectors.DefaultSelector()
        self._accept_thread: threading.Thread | None = None

        self._sessions_lock = threading.Lock()
        self.sessions: set[Connection] = set()

        self._stats_lock = threading.Lock()
        self.accepted_total = 0
        self.handler_errors = 0
        self.accept_loop_errors = 0

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> None:
        """Register all listener sockets and start the accept thread."""
        for sock, spec in zip(self.set.sockets, self.set.specs):
            self._selector.register(sock, selectors.EVENT_READ, data=spec)
        self._accept_thread = threading.Thread(
            target=self._accept_loop,
            name=f"listener-gen{self.gid}-accept",
            daemon=True,
        )
        self._accept_thread.start()

    def retire(self, join_timeout: float = 2.0) -> None:
        """Stop accepting new connections and close this generation's listeners.

        Established sessions and their handler threads are deliberately left
        alone.
        """
        self.stop_event.set()
        if self._accept_thread is not None:
            self._accept_thread.join(timeout=join_timeout)
        self.set.close()

    def close_all_sessions(self) -> None:
        """Close every connection still owned by this generation (final shutdown)."""
        with self._sessions_lock:
            sessions = list(self.sessions)
        for conn in sessions:
            conn.close()

    def wait_sessions_drained(self, timeout: float = 5.0) -> bool:
        """Block until all handler threads for this generation have exited."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._sessions_lock:
                if not self.sessions:
                    return True
            time.sleep(0.01)
        with self._sessions_lock:
            return not self.sessions

    # ------------------------------------------------------------------ stats
    def active_session_count(self) -> int:
        with self._sessions_lock:
            return len(self.sessions)

    def listener_count(self) -> int:
        return self.set.count

    def snapshot_dict(self) -> dict:
        with self._stats_lock:
            accepted = self.accepted_total
            errors = self.handler_errors
        return {
            "generation": self.gid,
            "handler_id": self.handler_id,
            "mode": self.set.config.mode.value,
            "endpoints": list(self.set.endpoints),
            "listener_count": self.set.count,
            "accepted_total": accepted,
            "active_connections": self.active_session_count(),
            "handler_errors": errors,
        }

    # ------------------------------------------------------------------ internals
    def _accept_loop(self) -> None:
        try:
            while not self.stop_event.is_set():
                try:
                    events = self._selector.select(timeout=0.1)
                except OSError:
                    break
                for key, _mask in events:
                    try:
                        self._accept_pending(key.fileobj, key.data)
                    except Exception:  # noqa: BLE001 - one bad accept must not kill the loop
                        with self._stats_lock:
                            self.accept_loop_errors += 1
        finally:
            try:
                self._selector.close()
            except OSError:
                pass

    def _accept_pending(self, listen_sock: socket.socket, spec) -> None:
        while not self.stop_event.is_set():
            try:
                conn_sock, peer = listen_sock.accept()
            except BlockingIOError:
                return  # drained all pending connections
            except OSError:
                return  # listener closed / retired
            self._on_accepted(conn_sock, peer, spec)

    def _on_accepted(self, conn_sock: socket.socket, peer: tuple, spec) -> None:
        client_family, peer_host, peer_port = normalize_peer(peer, conn_sock.family)
        conn = Connection(
            sock=conn_sock,
            peer_host=peer_host,
            peer_port=peer_port,
            client_family=client_family,
            listener_endpoint=spec.endpoint(),
            generation=self.gid,
            handler_id=self.handler_id,
        )
        with self._stats_lock:
            self.accepted_total += 1
        with self._sessions_lock:
            self.sessions.add(conn)
        thread = threading.Thread(
            target=self._run_handler,
            args=(conn,),
            name=f"gen{self.gid}-conn-{peer_host}:{peer_port}",
            daemon=True,
        )
        thread.start()

    def _run_handler(self, conn: Connection) -> None:
        try:
            self.handler(conn)
        except Exception:  # noqa: BLE001 - a handler failure must not kill the layer
            with self._stats_lock:
                self.handler_errors += 1
        finally:
            with self._sessions_lock:
                self.sessions.discard(conn)
            conn.close()
