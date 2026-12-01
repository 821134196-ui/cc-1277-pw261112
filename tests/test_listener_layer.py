"""Real-socket tests for the generation-safe dual-stack listening layer.

Run:
    python3 -m unittest discover -s tests -v

All tests use loopback sockets on ephemeral-ish fixed ports and exercise the
real kernel stack (no mocks of bind/accept/connect).
"""

from __future__ import annotations

import sys as _sys
from pathlib import Path as _Path

_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import socket
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from dualstack_layer import (
    BindSetError,
    ListenConfig,
    ListenerSpec,
    Mode,
    ReloadableServer,
    TagClient,
    TaggedEcho,
    count_listen_rows,
    free_tcp_port,
    required_coexisting_listeners,
    switch_resource_matrix,
)
from dualstack_layer.config import MODE_LISTENER_COUNT


# --------------------------------------------------------------------------- helpers

class LegacyHolder:
    """A stand-in for an old/foreign configuration still holding an address.

    It is a real listening socket created WITHOUT SO_REUSEPORT, exactly like a
    legacy process / stale config the reload layer cannot coordinate with.
    """

    def __init__(self, family: int, host: str, port: int, *, v6only: bool | None = None,
                 reuseaddr: bool = True) -> None:
        self.family = family
        self.host = host
        self.port = port
        self.sock = socket.socket(family, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, int(reuseaddr))
        if family == socket.AF_INET6 and v6only is not None:
            self.sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, int(v6only))
        addr = (host, port, 0, 0) if family == socket.AF_INET6 else (host, port)
        self.sock.bind(addr)
        self.sock.listen(64)

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self) -> "LegacyHolder":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


def connect_expect_refused(family: str, host: str, port: int, timeout: float = 2.0) -> bool:
    """Return True if a connection is refused/unreachable; False if it connected."""
    sock = socket.socket(
        socket.AF_INET if family == "ipv4" else socket.AF_INET6, socket.SOCK_STREAM
    )
    sock.settimeout(timeout)
    try:
        try:
            if family == "ipv6":
                sock.connect((host, port, 0, 0))
            else:
                sock.connect((host, port))
        except OSError:
            return True
        return False
    finally:
        try:
            sock.close()
        except OSError:
            pass


def row_signature(port: int) -> set[tuple[str, str]]:
    return {(r.family, r.local_address_hex) for r in count_listen_rows(port)}


# --------------------------------------------------------------------------- config / matrix

class TestConfigAndMatrix(unittest.TestCase):
    def test_spec_counts_and_options(self):
        dual = ListenConfig(port=40001, mode=Mode.DUALSTACK).specs()
        self.assertEqual(len(dual), 1)
        self.assertEqual(dual[0].family, socket.AF_INET6)
        self.assertFalse(dual[0].v6only)  # dual-stack must accept IPv4-mapped

        split = ListenConfig(port=40002, mode="split").specs()
        self.assertEqual([s.family for s in split], [socket.AF_INET, socket.AF_INET6])
        self.assertEqual([s.host for s in split], ["127.0.0.1", "::1"])
        self.assertTrue(split[1].v6only)

    def test_invalid_port(self):
        with self.assertRaises(ValueError):
            ListenConfig(port=70000)

    def test_resource_matrix_values(self):
        self.assertEqual(MODE_LISTENER_COUNT[Mode.DUALSTACK], 1)
        self.assertEqual(MODE_LISTENER_COUNT[Mode.SPLIT], 2)
        self.assertEqual(required_coexisting_listeners("dualstack", "dualstack"), 2)
        self.assertEqual(required_coexisting_listeners("dualstack", "split"), 3)
        self.assertEqual(required_coexisting_listeners("split", "dualstack"), 3)
        self.assertEqual(required_coexisting_listeners("split", "split"), 4)

        matrix = {(r.old_mode, r.new_mode): r for r in switch_resource_matrix()}
        self.assertEqual(matrix[("dualstack", "split")].peak_coexisting, 3)
        self.assertEqual(matrix[("split", "split")].after_switch, 2)
        self.assertEqual(len(matrix), 4)


# --------------------------------------------------------------------------- bind atomicity

class TestBindSetAtomicity(unittest.TestCase):
    def test_dual_bind_appears_as_one_proc_row(self):
        port = free_tcp_port()
        from dualstack_layer.sockets import build_listener_set
        with build_listener_set(ListenConfig(port=port, mode=Mode.DUALSTACK), 1) as s:
            self.assertEqual(s.count, 1)
            rows = count_listen_rows(port)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0].family, "ipv6")
            self.assertEqual(rows[0].local_address_hex, "00000000000000000000000000000000")
        self.assertEqual(count_listen_rows(port), [])

    def test_split_bind_appears_as_two_proc_rows(self):
        port = free_tcp_port()
        from dualstack_layer.sockets import build_listener_set
        with build_listener_set(ListenConfig(port=port, mode=Mode.SPLIT), 1) as s:
            self.assertEqual(s.count, 2)
            sig = row_signature(port)
            self.assertIn(("ipv4", "0100007F"), sig)       # 127.0.0.1 little-endian
            self.assertIn(("ipv6", "00000000000000000000000001000000"), sig)  # ::1

    def test_partial_bind_v4_occupied_rolls_back_v6_sibling(self):
        port = free_tcp_port()
        with LegacyHolder(socket.AF_INET, "127.0.0.1", port) as holder:
            self.assertEqual(holder.sock.getsockname()[1], port)
            from dualstack_layer.sockets import build_listener_set
            with self.assertRaises(BindSetError) as cm:
                build_listener_set(ListenConfig(port=port, mode=Mode.SPLIT), 9)
            err = cm.exception
            self.assertEqual(err.failed_spec.label, "split-ipv4")
            self.assertEqual(err.errno, 98)  # EADDRINUSE
            self.assertEqual(err.bound_count, 0)  # v4 is first in spec order
            # Only the legacy holder remains listening.
            self.assertEqual(len(count_listen_rows(port)), 1)
            # The v6 sibling must have been rolled back: ::1 has no listener.
            self.assertTrue(connect_expect_refused("ipv6", "::1", port))
            # The occupied v4 address is still served by the old holder.
            self.assertFalse(connect_expect_refused("ipv4", "127.0.0.1", port))

    def test_partial_bind_v6_occupied_rolls_back_v4_sibling(self):
        port = free_tcp_port()
        with LegacyHolder(socket.AF_INET6, "::1", port, v6only=True):
            from dualstack_layer.sockets import build_listener_set
            with self.assertRaises(BindSetError) as cm:
                build_listener_set(ListenConfig(port=port, mode=Mode.SPLIT), 9)
            err = cm.exception
            self.assertEqual(err.failed_spec.label, "split-ipv6")
            self.assertEqual(err.errno, 98)
            self.assertEqual(err.bound_count, 1)  # v4 bound first, then rolled back
            self.assertEqual(len(count_listen_rows(port)), 1)
            # Rolled-back v4 sibling is gone.
            self.assertTrue(connect_expect_refused("ipv4", "127.0.0.1", port))

    def test_dual_target_blocked_by_legacy_v4_wildcard(self):
        port = free_tcp_port()
        with LegacyHolder(socket.AF_INET, "0.0.0.0", port):
            from dualstack_layer.sockets import build_listener_set
            with self.assertRaises(BindSetError) as cm:
                build_listener_set(ListenConfig(port=port, mode=Mode.DUALSTACK), 9)
            self.assertEqual(cm.exception.errno, 98)
            self.assertEqual(len(count_listen_rows(port)), 1)


# --------------------------------------------------------------------------- server basics + both families

class TestServerBothFamilies(unittest.TestCase):
    def _server(self, mode=Mode.DUALSTACK, handler_id="svc"):
        port = free_tcp_port()
        server = ReloadableServer(TaggedEcho(handler_id))
        self.addCleanup(server.stop)
        result = server.start(ListenConfig(port=port, mode=mode), TaggedEcho(handler_id))
        self.assertTrue(result.ok, result.error)
        self.assertTrue(server.wait_ready(5))
        return server, port

    def test_dualstack_serves_real_v4_and_v6_clients(self):
        server, port = self._server(Mode.DUALSTACK, "dual-h")
        v4 = TagClient("ipv4", "127.0.0.1", port)
        v6 = TagClient("ipv6", "::1", port)
        self.addCleanup(v4.close)
        self.addCleanup(v6.close)
        self.assertEqual(v4.welcome.family, "ipv4")
        self.assertEqual(v4.welcome.peer, "127.0.0.1")  # ::ffff: normalized
        self.assertEqual(v6.welcome.family, "ipv6")
        self.assertEqual(v6.welcome.peer, "::1")
        self.assertEqual(v4.welcome.handler_id, "dual-h")
        self.assertIn("gen=1 handler=dual-h family=ipv4", v4.ping("a"))
        self.assertIn("gen=1 handler=dual-h family=ipv6", v6.ping("b"))
        self.assertIn("ECHO hello gen=1 handler=dual-h", v4.echo("hello"))
        snap = server.snapshot()
        self.assertTrue(snap.ready)
        self.assertEqual(snap.listener_count, 1)
        self.assertGreaterEqual(snap.accepted_connections_total, 2)

    def test_split_serves_two_independent_listeners(self):
        server, port = self._server(Mode.SPLIT, "split-h")
        snap = server.snapshot()
        self.assertEqual(snap.listener_count, 2)
        self.assertEqual(set(snap.endpoints), {"127.0.0.1:" + str(port), "[::1]:" + str(port)})
        v4 = TagClient("ipv4", "127.0.0.1", port)
        v6 = TagClient("ipv6", "::1", port)
        self.addCleanup(v4.close)
        self.addCleanup(v6.close)
        self.assertEqual(v4.welcome.family, "ipv4")
        self.assertEqual(v6.welcome.family, "ipv6")
        self.assertIn("handler=split-h", v4.ping())
        self.assertIn("handler=split-h", v6.ping())

    def test_concurrent_v4_and_v6_clients(self):
        server, port = self._server(Mode.DUALSTACK, "concurrent-h")
        errors: list[str] = []
        pings = {"n": 0}
        lock = threading.Lock()

        def worker(family: str, host: str, idx: int):
            try:
                cli = TagClient(family, host, port, timeout=10)
                for i in range(10):
                    reply = cli.ping(f"{family}-{idx}-{i}", timeout=10)
                    expected = f"gen=1 handler=concurrent-h family={family}"
                    if expected not in reply:
                        errors.append(f"bad reply {reply!r}")
                    with lock:
                        pings["n"] += 1
                cli.close()
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{family}-{idx}: {type(exc).__name__}: {exc}")

        with ThreadPoolExecutor(max_workers=8) as pool:
            futs = []
            for idx in range(4):
                futs.append(pool.submit(worker, "ipv4", "127.0.0.1", idx))
                futs.append(pool.submit(worker, "ipv6", "::1", idx))
            for f in futs:
                f.result(timeout=30)
        self.assertEqual(errors, [])
        self.assertEqual(pings["n"], 80)


# --------------------------------------------------------------------------- switch matrix with affinity + measured coexistence

class TestSwitchTransitions(unittest.TestCase):
    def _assert_transition(self, old_mode: Mode, new_mode: Mode, peak: int, rows_after: int):
        port = free_tcp_port()
        server = ReloadableServer(TaggedEcho("base"))
        self.addCleanup(server.stop)

        r1 = server.start(ListenConfig(port=port, mode=old_mode), TaggedEcho("h-old"))
        self.assertTrue(r1.ok, r1.error)
        self.assertTrue(server.wait_ready(5))

        # Connections accepted BEFORE the switch — must stay on h-old/gen 1.
        old_v4 = TagClient("ipv4", "127.0.0.1", port)
        old_v6 = TagClient("ipv6", "::1", port)
        self.assertEqual((old_v4.welcome.generation, old_v4.welcome.handler_id), (1, "h-old"))
        self.assertEqual((old_v6.welcome.generation, old_v6.welcome.handler_id), (1, "h-old"))

        hook = {}

        def on_coexist(old_gen, new_gen):
            rows = count_listen_rows(port)
            hook["row_count"] = len(rows)
            hook["signatures"] = {(r.family, r.local_address_hex) for r in rows}
            hook["old_sockets"] = old_gen.listener_count() if old_gen else 0
            hook["new_sockets"] = new_gen.listener_count()
            # Live connections during the exact coexistence window.  With
            # SO_REUSEPORT they may be accepted by either generation; both
            # must answer with a valid tagged reply.
            p4 = TagClient("ipv4", "127.0.0.1", port, timeout=5)
            p6 = TagClient("ipv6", "::1", port, timeout=5)
            hook["probe4"] = p4.ping("hook-v4")
            hook["probe6"] = p6.ping("hook-v6")
            p4.close()
            p6.close()

        r2 = server.reload(
            ListenConfig(port=port, mode=new_mode),
            TaggedEcho("h-new"),
            on_coexist=on_coexist,
        )
        self.assertTrue(r2.ok, f"reload failed: {r2.error} / {r2.failed_endpoint}")

        # --- declared accounting -------------------------------------------------
        self.assertEqual(r2.old_generation, 1)
        self.assertEqual(r2.new_generation, 2)
        self.assertEqual(r2.old_listeners + r2.new_listeners, peak)
        self.assertEqual(r2.coexisting_listeners, peak)
        self.assertEqual(r2.peak_coexisting_listeners, peak)
        self.assertIsNone(r2.hook_error)

        # --- kernel-measured coexistence inside the hook ------------------------
        self.assertEqual(hook["old_sockets"] + hook["new_sockets"], peak)
        self.assertEqual(
            hook["row_count"], peak,
            f"/proc rows during switch: {hook.get('signatures')}",
        )
        self.assertRegex(hook["probe4"], r"PONG gen=[12] handler=h-(old|new) family=ipv4 seq=hook-v4")
        self.assertRegex(hook["probe6"], r"PONG gen=[12] handler=h-(old|new) family=ipv6 seq=hook-v6")

        # --- after retirement only the new set remains in the kernel -------------
        self.assertEqual(len(count_listen_rows(port)), rows_after)
        snap = server.snapshot()
        self.assertEqual(snap.active_generation, 2)
        self.assertEqual(snap.active_handler_id, "h-new")
        self.assertEqual(snap.listener_count, rows_after)
        self.assertEqual(snap.peak_coexisting_listeners, peak)
        self.assertTrue(snap.ready)

        # --- pre-switch connections are still served by the ORIGINAL handler ----
        self.assertIn("gen=1 handler=h-old family=ipv4", old_v4.ping("after-switch-v4"))
        self.assertIn("gen=1 handler=h-old family=ipv6", old_v6.ping("after-switch-v6"))
        self.assertIn("ECHO keep-gen1 gen=1 handler=h-old", old_v4.echo("keep-gen1"))

        # --- brand-new connections use the new generation/handler ---------------
        new_v4 = TagClient("ipv4", "127.0.0.1", port)
        new_v6 = TagClient("ipv6", "::1", port)
        self.addCleanup(new_v4.close)
        self.addCleanup(new_v6.close)
        self.assertEqual((new_v4.welcome.generation, new_v4.welcome.handler_id), (2, "h-new"))
        self.assertEqual((new_v6.welcome.generation, new_v6.welcome.handler_id), (2, "h-new"))
        self.assertIn("gen=2 handler=h-new family=ipv4", new_v4.ping("new-v4"))
        self.assertIn("gen=2 handler=h-new family=ipv6", new_v6.ping("new-v6"))

        # --- old generation drains once its pinned peers disconnect -------------
        old_gen = server.active_generation  # currently gen2
        gen1 = server._all_generations[0]
        self.assertGreaterEqual(gen1.active_session_count(), 2)
        old_v4.close()
        old_v6.close()
        self.assertTrue(gen1.wait_sessions_drained(3), "old generation sessions did not drain")
        self.assertEqual(gen1.active_session_count(), 0)
        # gen2 still serving after gen1 drained.
        self.assertIn("gen=2 handler=h-new", new_v4.ping("still-new"))
        return server, port

    def test_dual_to_split_peak_3(self):
        self._assert_transition(Mode.DUALSTACK, Mode.SPLIT, peak=3, rows_after=2)

    def test_split_to_dual_peak_3(self):
        self._assert_transition(Mode.SPLIT, Mode.DUALSTACK, peak=3, rows_after=1)

    def test_split_to_split_peak_4(self):
        self._assert_transition(Mode.SPLIT, Mode.SPLIT, peak=4, rows_after=2)

    def test_dual_to_dual_peak_2(self):
        self._assert_transition(Mode.DUALSTACK, Mode.DUALSTACK, peak=2, rows_after=1)


# --------------------------------------------------------------------------- partial occupancy during update

class TestPartialOccupancyDuringUpdate(unittest.TestCase):
    def test_start_split_rejected_when_legacy_holds_ipv4_then_recovers(self):
        port = free_tcp_port()
        server = ReloadableServer(TaggedEcho("new-svc"))
        self.addCleanup(server.stop)

        with LegacyHolder(socket.AF_INET, "127.0.0.1", port) as legacy:
            result = server.start(ListenConfig(port=port, mode=Mode.SPLIT), TaggedEcho("new-svc"))
            self.assertFalse(result.ok)
            self.assertEqual(result.failed_label, "split-ipv4")
            self.assertEqual(result.failed_errno, 98)
            self.assertEqual(result.rolled_back_sockets, 0)
            snap = server.snapshot()
            self.assertEqual(snap.status, "failed")
            self.assertFalse(snap.ready)
            self.assertIsNone(snap.active_generation)
            # No half-bound service: only the legacy socket exists in the kernel.
            self.assertEqual(len(count_listen_rows(port)), 1)
            self.assertTrue(connect_expect_refused("ipv6", "::1", port))
            # The legacy occupant itself is reachable.
            self.assertFalse(connect_expect_refused("ipv4", "127.0.0.1", port))

        # Occupant gone -> the same config now binds fully and serves both families.
        ok = server.start(ListenConfig(port=port, mode=Mode.SPLIT), TaggedEcho("recovered"))
        self.assertTrue(ok.ok, ok.error)
        self.assertTrue(server.wait_ready(5))
        v4 = TagClient("ipv4", "127.0.0.1", port)
        v6 = TagClient("ipv6", "::1", port)
        self.addCleanup(v4.close)
        self.addCleanup(v6.close)
        self.assertEqual(v4.welcome.handler_id, "recovered")
        self.assertEqual(v6.welcome.handler_id, "recovered")
        self.assertIn("handler=recovered", v4.ping())
        self.assertIn("handler=recovered", v6.ping())

    def test_failed_reload_with_half_bound_candidate_keeps_old_generation(self):
        """Old managed gen is IPv6-only on ::1; a stale legacy v4 holder owns
        127.0.0.1.  The new full config binds its v6 sibling successfully but
        fails on v4 -> the sibling is rolled back; gen1 keeps serving."""
        port = free_tcp_port()
        server = ReloadableServer(TaggedEcho("v6only-old"))
        self.addCleanup(server.stop)

        legacy = LegacyHolder(socket.AF_INET, "127.0.0.1", port)
        self.addCleanup(legacy.close)

        gen1_spec = ListenerSpec(socket.AF_INET6, "::1", port, v6only=True, label="gen1-v6")
        r0 = server.start(
            ListenConfig(port=port, custom_specs=(gen1_spec,)),
            TaggedEcho("h-v6only"),
        )
        self.assertTrue(r0.ok, r0.error)

        pinned = TagClient("ipv6", "::1", port)
        self.addCleanup(pinned.close)
        self.assertEqual(pinned.welcome.generation, 1)
        self.assertEqual(pinned.welcome.handler_id, "h-v6only")

        # New config orders the v6 spec FIRST so one candidate socket binds
        # before the colliding v4 spec fails — exercising real rollback.
        candidate = ListenConfig(
            port=port,
            custom_specs=(
                ListenerSpec(socket.AF_INET6, "::1", port, v6only=True, label="reload-v6"),
                ListenerSpec(socket.AF_INET, "127.0.0.1", port, label="reload-v4"),
            ),
        )
        r = server.reload(candidate, TaggedEcho("h-full"))
        self.assertFalse(r.ok)
        self.assertEqual(r.failed_label, "reload-v4")
        self.assertEqual(r.failed_errno, 98)
        self.assertEqual(r.rolled_back_sockets, 1)

        # Kernel truth: legacy v4 row + gen1 v6 row only; candidate v6 gone.
        sig = row_signature(port)
        self.assertEqual(
            sig,
            {("ipv4", "0100007F"), ("ipv6", "00000000000000000000000001000000")},
        )

        # The old generation is still the active, declared service.
        snap = server.snapshot()
        self.assertEqual(snap.status, "serving")
        self.assertTrue(snap.ready)
        self.assertEqual(snap.active_generation, 1)
        self.assertEqual(snap.active_handler_id, "h-v6only")

        # Pinned connection and brand-new connections both stay on gen1.
        self.assertIn("gen=1 handler=h-v6only family=ipv6", pinned.ping("still-old"))
        after = TagClient("ipv6", "::1", port)
        self.addCleanup(after.close)
        self.assertEqual(after.welcome.generation, 1)
        self.assertEqual(after.welcome.handler_id, "h-v6only")
        self.assertIn("gen=1 handler=h-v6only", after.ping("new-after-failed"))

        # Recovery: once the stale v4 occupant is gone, the same full config
        # switches successfully; the old pinned connection remains on h-v6only.
        # Note: the failed attempt above consumed generation id 2, so this
        # successful recovery is generation 3 (ids are monotonic).
        legacy.close()
        r2 = server.reload(
            ListenConfig(port=port, mode=Mode.SPLIT), TaggedEcho("h-full"),
        )
        self.assertTrue(r2.ok, r2.error)
        self.assertEqual(r2.new_generation, 3)
        self.assertEqual(r2.coexisting_listeners, 1 + 2)  # gen1 v6-only (1) + split (2)
        self.assertEqual(len(count_listen_rows(port)), 2)
        self.assertIn("gen=1 handler=h-v6only", pinned.ping("after-recovery-switch"))
        full_v4 = TagClient("ipv4", "127.0.0.1", port)
        full_v6 = TagClient("ipv6", "::1", port)
        self.addCleanup(full_v4.close)
        self.addCleanup(full_v6.close)
        self.assertEqual(full_v4.welcome.generation, 3)
        self.assertEqual(full_v6.welcome.generation, 3)
        self.assertEqual(full_v4.welcome.handler_id, "h-full")
        self.assertEqual(full_v6.welcome.handler_id, "h-full")
        self.assertIn("gen=3 handler=h-full family=ipv4", full_v4.ping("recovered-v4"))
        self.assertIn("gen=3 handler=h-full family=ipv6", full_v6.ping("recovered-v6"))

class TestFleetAcrossSwitch(unittest.TestCase):
    def test_many_v4_v6_clients_straddle_dual_to_split_to_dual(self):
        port = free_tcp_port()
        server = ReloadableServer(TaggedEcho("fleet-h0"))
        self.addCleanup(server.stop)
        r0 = server.start(ListenConfig(port=port, mode=Mode.DUALSTACK), TaggedEcho("fleet-h0"))
        self.assertTrue(r0.ok, r0.error)

        n_per_family = 6
        barrier = threading.Barrier(2 * n_per_family + 1, timeout=20)
        errors: list[str] = []
        counters = {"pings": 0}
        lock = threading.Lock()
        stop = threading.Event()

        def worker(family: str, host: str, idx: int):
            cli = None
            try:
                cli = TagClient(family, host, port, timeout=10)
                expected_tag = cli.welcome.affinity_tag()  # gen=1 fleet-h0 ...
                barrier.wait()  # all clients welcomed before the switch starts
                i = 0
                while not stop.is_set() and i < 30:
                    reply = cli.ping(f"f-{family}-{idx}-{i}", timeout=10)
                    if expected_tag not in reply:
                        with lock:
                            errors.append(
                                f"affinity break {family}{idx}: expected {expected_tag!r} got {reply!r}"
                            )
                        return
                    with lock:
                        counters["pings"] += 1
                    i += 1
                    time.sleep(0.004)
            except Exception as exc:  # noqa: BLE001
                with lock:
                    errors.append(f"worker {family}{idx}: {type(exc).__name__}: {exc}")
            finally:
                if cli is not None:
                    cli.close()

        threads = [
            threading.Thread(target=worker, args=(fam, host, idx), daemon=True,
                             name=f"client-{fam}-{idx}")
            for fam, host in (("ipv4", "127.0.0.1"), ("ipv6", "::1"))
            for idx in range(n_per_family)
        ]
        for t in threads:
            t.start()

        # Wait until every fleet connection is established.
        barrier.wait()

        def burst_hook(old_gen, new_gen):
            # Fresh short connections hammer both families inside the window.
            with ThreadPoolExecutor(max_workers=8) as pool:
                def one(family, host, i):
                    c = TagClient(family, host, port, timeout=8)
                    try:
                        reply = c.ping(f"burst-{family}-{i}", timeout=8)
                        if "PONG" not in reply:
                            raise AssertionError(reply)
                    finally:
                        c.close()
                futs = [pool.submit(one, "ipv4", "127.0.0.1", i) for i in range(6)]
                futs += [pool.submit(one, "ipv6", "::1", i) for i in range(6)]
                for f in futs:
                    f.result(timeout=20)

        r1 = server.reload(ListenConfig(port=port, mode=Mode.SPLIT),
                          TaggedEcho("fleet-h1"), on_coexist=burst_hook)
        self.assertTrue(r1.ok, r1.error)
        self.assertEqual(r1.coexisting_listeners, 3)
        time.sleep(0.15)
        r2 = server.reload(ListenConfig(port=port, mode=Mode.DUALSTACK),
                          TaggedEcho("fleet-h2"), on_coexist=burst_hook)
        self.assertTrue(r2.ok, r2.error)
        self.assertEqual(r2.coexisting_listeners, 3)

        stop.set()
        for t in threads:
            t.join(timeout=30)
            self.assertFalse(t.is_alive(), "client worker did not finish")

        self.assertEqual(errors, [], "\n".join(errors[:10]))
        self.assertGreaterEqual(counters["pings"], 2 * n_per_family * 20)
        snap = server.snapshot()
        self.assertEqual(snap.active_generation, 3)
        self.assertGreaterEqual(snap.accepted_connections_total, 2 * n_per_family + 24)


# --------------------------------------------------------------------------- shutdown

class TestShutdown(unittest.TestCase):
    def test_stop_clears_ready_and_closes_listeners(self):
        port = free_tcp_port()
        server = ReloadableServer(TaggedEcho("s"))
        r = server.start(ListenConfig(port=port, mode=Mode.SPLIT), TaggedEcho("s"))
        self.assertTrue(r.ok)
        c = TagClient("ipv4", "127.0.0.1", port)
        self.assertTrue(server.ready)
        server.stop()
        self.assertFalse(server.ready)
        self.assertEqual(server.snapshot().status, "stopped")
        self.assertTrue(connect_expect_refused("ipv4", "127.0.0.1", port))
        self.assertTrue(connect_expect_refused("ipv6", "::1", port))
        c.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
