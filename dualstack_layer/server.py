"""Reloadable server: atomic, generation-pinned configuration updates.

Invariants enforced here
------------------------

1. **All-or-nothing activation.**  A new configuration's complete listener
   set is bound and listened via :func:`build_listener_set` *before* the new
   generation is published.  If any socket fails, the candidate set is rolled
   back and :class:`ReloadResult.ok` is ``False``; the previous generation
   keeps serving.  Nothing ever reports a half-bound configuration as ready.

2. **Connection/handler affinity.**  Connections accepted by a generation are
   dispatched to that generation's handler and are never migrated.  Retiring a
   generation stops its accept loop and closes its listener sockets only;
   established connections and their handler threads run to completion.

3. **Measurable coexistence.**  The new set is brought up while the old set is
   still open (our listeners set ``SO_REUSEPORT`` so same-port replacement is
   possible).  The peak number of listener sockets is
   ``old.listener_count + new.listener_count`` and is recorded in every
   :class:`ReloadResult` and in :attr:`ReloadableServer.peak_coexisting_listeners`.

The optional ``on_coexist(old, new)`` callback runs inside the deterministic
window where both listener sets are live, before the old generation is
retired; tests and the experiment use it to sample ``/proc/net`` and open
connections during the switch.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable

from .config import ListenConfig
from .generation import Generation, Handler
from .sockets import BindSetError, build_listener_set

CoexistHook = Callable[[Generation, Generation], None]


@dataclass
class ReloadResult:
    """Outcome of one :meth:`ReloadableServer.start` / :meth:`ReloadableServer.reload`."""

    ok: bool
    phase: str  # "start" | "reload"
    old_generation: int | None = None
    new_generation: int | None = None
    old_listeners: int = 0
    new_listeners: int = 0
    #: Peak listener sockets simultaneously open during this switch attempt.
    coexisting_listeners: int = 0
    #: Running maximum across the server's lifetime.
    peak_coexisting_listeners: int = 0
    elapsed_s: float = 0.0
    error: str | None = None
    failed_label: str | None = None
    failed_endpoint: str | None = None
    failed_errno: int | None = None
    #: Number of candidate sockets successfully bound before the failure (rolled back).
    rolled_back_sockets: int = 0
    hook_error: str | None = None

    def as_dict(self) -> dict:
        return {k: v for k, v in self.__dict__.items()}


@dataclass
class ServerSnapshot:
    status: str  # "idle" | "serving" | "failed" | "stopped"
    ready: bool
    active_generation: int | None
    active_handler_id: str | None
    mode: str | None
    port: int | None
    endpoints: list[str]
    listener_count: int
    generations_created: int
    accepted_connections_total: int
    active_connections: int
    peak_coexisting_listeners: int
    last_reload_ok: bool | None
    last_error: str | None

    def as_dict(self) -> dict:
        return {k: v for k, v in self.__dict__.items()}


class ReloadableServer:
    """Owns a sequence of listener generations and swaps them atomically."""

    def __init__(self, handler: Handler | None = None, *, name: str = "dualstack-service") -> None:
        self.name = name
        self._default_handler: Handler | None = handler
        self._default_handler_id = self._handler_id_of(handler)

        self._state_lock = threading.RLock()
        self._reload_lock = threading.Lock()

        self._active: Generation | None = None
        self._all_generations: list[Generation] = []
        self._next_gid = 1

        self._ready = threading.Event()
        self.status = "idle"
        self.last_error: str | None = None
        self.last_reload_ok: bool | None = None
        self.peak_coexisting_listeners = 0
        self.history: list[ReloadResult] = []

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _handler_id_of(handler: Handler | None) -> str:
        if handler is None:
            return "default-handler"
        return str(getattr(handler, "handler_id", getattr(handler, "id", handler.__class__.__name__)))

    @property
    def active_generation(self) -> Generation | None:
        with self._state_lock:
            return self._active

    @property
    def ready(self) -> bool:
        """True only while a fully bound generation is the active one."""
        return self._ready.is_set() and self._active is not None

    def wait_ready(self, timeout: float = 10.0) -> bool:
        return self._ready.wait(timeout) and self._active is not None

    def snapshot(self) -> ServerSnapshot:
        with self._state_lock:
            active = self._active
            gens = list(self._all_generations)
            accepted_total = sum(g.accepted_total for g in gens)
            active_conns = sum(g.active_session_count() for g in gens)
            last = self.history[-1] if self.history else None
            return ServerSnapshot(
                status=self.status,
                ready=self.ready,
                active_generation=active.gid if active else None,
                active_handler_id=active.handler_id if active else None,
                mode=active.set.config.mode.value if active else None,
                port=active.set.config.port if active else None,
                endpoints=list(active.set.endpoints) if active else [],
                listener_count=active.listener_count() if active else 0,
                generations_created=len(gens),
                accepted_connections_total=accepted_total,
                active_connections=active_conns,
                peak_coexisting_listeners=self.peak_coexisting_listeners,
                last_reload_ok=self.last_reload_ok,
                last_error=self.last_error,
            )

    # ------------------------------------------------------------------ public API
    def start(
        self,
        config: ListenConfig,
        handler: Handler | None = None,
        *,
        handler_id: str | None = None,
    ) -> ReloadResult:
        """Bring up the first generation.  Fails atomically on bind error."""
        with self._reload_lock:
            with self._state_lock:
                if self._active is not None:
                    raise RuntimeError("server already started; call reload() to update configuration")
            return self._activate(
                config,
                handler or self._default_handler,
                handler_id or (self._default_handler_id if handler is None else self._handler_id_of(handler)),
                old=None,
                phase="start",
                on_coexist=None,
            )

    def reload(
        self,
        config: ListenConfig,
        handler: Handler | None = None,
        *,
        handler_id: str | None = None,
        on_coexist: CoexistHook | None = None,
    ) -> ReloadResult:
        """Atomically switch to ``config`` (and optionally a new handler).

        If no generation is active yet, this behaves like :meth:`start`.
        On bind failure the current generation keeps serving and the returned
        result has ``ok=False``.
        """
        with self._reload_lock:
            with self._state_lock:
                old = self._active
            effective_handler = handler or self._default_handler
            if effective_handler is None:
                raise ValueError("reload() needs a handler (pass one to ReloadableServer or reload)")
            if handler_id is not None:
                hid = handler_id
            elif handler is not None:
                hid = self._handler_id_of(handler)
            else:
                hid = self._default_handler_id
            return self._activate(
                config,
                effective_handler,
                hid,
                old=old,
                phase="reload" if old is not None else "start",
                on_coexist=on_coexist,
            )

    def stop(self, *, drain_timeout: float = 1.0, close_connections: bool = True) -> None:
        """Stop accepting, close all listeners, and optionally close sessions.

        Handler threads are daemons; with ``close_connections=False`` they are
        left to finish when peers disconnect (used by affinity tests that want
        to assert draining themselves).
        """
        with self._reload_lock:
            with self._state_lock:
                gens = list(self._all_generations)
                self._active = None
                self.status = "stopped"
                self._ready.clear()
        for gen in reversed(gens):
            gen.retire(join_timeout=max(0.2, drain_timeout))
        if close_connections:
            deadline = time.monotonic() + drain_timeout
            for gen in gens:
                remaining = gen.active_session_count()
                if remaining:
                    gen.wait_sessions_drained(max(0.0, deadline - time.monotonic()))
                gen.close_all_sessions()

    # ------------------------------------------------------------------ core swap
    def _activate(
        self,
        config: ListenConfig,
        handler: Handler,
        handler_id: str,
        *,
        old: Generation | None,
        phase: str,
        on_coexist: CoexistHook | None,
    ) -> ReloadResult:
        started_at = time.monotonic()
        with self._state_lock:
            gid = self._next_gid
            self._next_gid += 1

        old_count = old.listener_count() if old is not None else 0
        intended_new_count = config.listener_count()

        # 1) Bind + listen the ENTIRE new set while the old generation keeps
        #    running.  build_listener_set rolls back partial attempts itself.
        try:
            listener_set = build_listener_set(config, generation=gid)
        except BindSetError as exc:
            elapsed = time.monotonic() - started_at
            self.last_error = str(exc)
            self.last_reload_ok = False
            if old is None:
                with self._state_lock:
                    self.status = "failed"
                    self._ready.clear()
            # With an old generation, status stays "serving" and the old
            # active pointer is untouched.
            result = ReloadResult(
                ok=False,
                phase=phase,
                old_generation=old.gid if old is not None else None,
                new_generation=gid,
                old_listeners=old_count,
                new_listeners=intended_new_count,
                coexisting_listeners=old_count + exc.bound_count,
                elapsed_s=elapsed,
                error=str(exc.os_error),
                failed_label=exc.failed_spec.label or exc.failed_spec.family_name,
                failed_endpoint=exc.failed_spec.endpoint(),
                failed_errno=exc.errno,
                rolled_back_sockets=exc.bound_count,
            )
            self.history.append(result)
            return result

        new_count = listener_set.count
        coexist_peak = old_count + new_count
        with self._state_lock:
            if coexist_peak > self.peak_coexisting_listeners:
                self.peak_coexisting_listeners = coexist_peak

        # 2) Start the new accept loop.  From this moment the new sockets are
        #    real and accepting; the old sockets are still open too.
        new_gen = Generation(gid, listener_set, handler, handler_id)
        new_gen.start()
        with self._state_lock:
            self._all_generations.append(new_gen)

        hook_error: str | None = None
        if on_coexist is not None:
            try:
                # Deterministic coexistence window: both listener sets live.
                on_coexist(old, new_gen) if old is not None else on_coexist(None, new_gen)
            except Exception as hook_exc:  # noqa: BLE001 - observation hook must not abort a valid switch
                hook_error = f"{type(hook_exc).__name__}: {hook_exc}"

        # 3) Atomic publish: only now does the new generation become the
        #    declared/active service.  Every socket was already listening.
        with self._state_lock:
            self._active = new_gen
            self.status = "serving"
            self.last_error = None
            self.last_reload_ok = True
            self._ready.set()

        # 4) Retire the old generation: stop its accept loop and close ITS
        #    listener sockets.  Accepted connections stay on old handlers.
        if old is not None:
            old.retire()

        result = ReloadResult(
            ok=True,
            phase=phase,
            old_generation=old.gid if old is not None else None,
            new_generation=gid,
            old_listeners=old_count,
            new_listeners=new_count,
            coexisting_listeners=coexist_peak,
            peak_coexisting_listeners=self.peak_coexisting_listeners,
            elapsed_s=time.monotonic() - started_at,
            hook_error=hook_error,
        )
        self.history.append(result)
        return result
