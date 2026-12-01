#!/usr/bin/env python3
"""Live end-to-end experiment for the dual-stack/split listener layer.

What it demonstrates (all over real loopback sockets):

1. IPv4 and IPv6 clients run simultaneously against one service.
2. The same service switches between one dual-stack listener (1 socket) and
   two independent listeners (2 sockets), including same-topology rebuilds.
3. During every switch the new set is fully bound while the old generation is
   still open; the script samples /proc/net LISTEN rows inside the coexistence
   window and reports the measured peak number of listener resources.
4. A stale "old configuration" socket occupying one address makes the new
   full configuration fail atomically (half-bound siblings are rolled back);
   the previous generation keeps serving, and recovery after removing the
   occupant succeeds.
5. A fleet of long-lived v4/v6 connections straddles the switches and verifies
   that every reply keeps the generation/handler tag of the connection's
   original acceptor.

Usage:
    python3 scripts/run_experiment.py [--quick] [--report PATH]

Exit code 0 only if every internal assertion passed.  Machine-readable lines
start with ``RESULT`` / ``ANSWER`` / ``EXPERIMENT_``.
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dualstack_layer import (  # noqa: E402
    ListenConfig,
    ListenerSpec,
    Mode,
    ReloadableServer,
    TagClient,
    TaggedEcho,
    count_listen_rows,
    format_matrix,
    free_tcp_port,
)


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


class LegacyHolder:
    """A legacy/foreign listener that keeps one address occupied (no REUSEPORT)."""

    def __init__(self, family: int, host: str, port: int, *, v6only: bool | None = None):
        self.family = family
        self.host = host
        self.port = port
        self.sock = socket.socket(family, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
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


def refused(family: str, host: str, port: int) -> bool:
    sock = socket.socket(
        socket.AF_INET if family == "ipv4" else socket.AF_INET6, socket.SOCK_STREAM
    )
    sock.settimeout(2)
    try:
        try:
            sock.connect((host, port, 0, 0) if family == "ipv6" else (host, port))
        except OSError:
            return True
        return False
    finally:
        sock.close()


def run_fleet(port: int, per_family: int, ping_rounds: int, interval: float):
    """Start simultaneous v4/v6 long-lived clients that verify affinity."""
    barrier = threading.Barrier(2 * per_family + 1, timeout=30)
    stop = threading.Event()
    stats = {"pings": 0, "mismatches": 0, "errors": 0}
    lock = threading.Lock()

    def worker(family: str, host: str, idx: int):
        client = None
        try:
            client = TagClient(family, host, port, timeout=10)
            expected = client.welcome.affinity_tag()
            barrier.wait()
            i = 0
            while not stop.is_set() and i < ping_rounds:
                reply = client.ping(f"fleet-{family}-{idx}-{i}", timeout=10)
                with lock:
                    stats["pings"] += 1
                    if expected not in reply:
                        stats["mismatches"] += 1
                        log(f"  !! affinity mismatch {family}{idx}: {reply}")
                i += 1
                time.sleep(interval)
        except Exception as exc:  # noqa: BLE001
            with lock:
                stats["errors"] += 1
                log(f"  !! fleet worker {family}{idx} failed: {type(exc).__name__}: {exc}")
        finally:
            if client is not None:
                client.close()

    threads = [
        threading.Thread(target=worker, args=(fam, host, idx), daemon=True,
                         name=f"fleet-{fam}-{idx}")
        for fam, host in (("ipv4", "127.0.0.1"), ("ipv6", "::1"))
        for idx in range(per_family)
    ]
    for t in threads:
        t.start()
    barrier.wait()
    return threads, stop, stats


def probe_during_window(port: int) -> list[str]:
    replies = []
    for family, host in (("ipv4", "127.0.0.1"), ("ipv6", "::1")):
        for i in range(2):
            c = TagClient(family, host, port, timeout=8)
            try:
                replies.append(c.ping(f"window-{family}-{i}", timeout=8))
            finally:
                c.close()
    return replies


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick", action="store_true", help="smaller fleet")
    parser.add_argument("--report", default=None, help="JSON report path")
    args = parser.parse_args()

    per_family = 2 if args.quick else 6
    ping_rounds = 12 if args.quick else 40
    interval = 0.004 if args.quick else 0.006

    report: dict = {"matrix": format_matrix().splitlines(), "switches": [],
                    "fleet": {}, "occupancy": []}

    print(format_matrix(), flush=True)
    log("=== Part 1+2: simultaneous IPv4/IPv6 fleet and chained switches ===")
    port = free_tcp_port()
    server = ReloadableServer(TaggedEcho("fleet-h0"))
    r0 = server.start(ListenConfig(port=port, mode=Mode.DUALSTACK), TaggedEcho("fleet-h0"))
    if not r0.ok:
        log(f"FATAL: initial start failed: {r0.error}")
        return 1
    log(f"service up in dualstack mode on port {port} (gen 1, handler fleet-h0)")

    threads, stop_fleet, fleet_stats = run_fleet(port, per_family, ping_rounds, interval)
    log(f"fleet running: {2 * per_family} long-lived clients "
        f"({per_family} IPv4 + {per_family} IPv6), pinned to gen 1 / fleet-h0")

    transitions = [
        (Mode.DUALSTACK, Mode.SPLIT, 3, 2, "fleet-h1-split"),
        (Mode.SPLIT, Mode.DUALSTACK, 3, 1, "fleet-h2-dual"),
        (Mode.DUALSTACK, Mode.SPLIT, 3, 2, "fleet-h3-split"),
        (Mode.SPLIT, Mode.SPLIT, 4, 2, "fleet-h4-split2"),
    ]
    for old_mode, new_mode, expect_peak, expect_rows_after, hid in transitions:
        hook_data: dict = {}

        def hook(old_gen, new_gen, _hook_data=hook_data):
            rows = count_listen_rows(port)
            _hook_data["proc_peak_rows"] = len(rows)
            _hook_data["signatures"] = sorted(f"{r.family}:{r.local_address_hex}" for r in rows)
            _hook_data["window_replies"] = probe_during_window(port)

        result = server.reload(
            ListenConfig(port=port, mode=new_mode),
            TaggedEcho(hid),
            on_coexist=hook,
        )
        time.sleep(0.25)  # let fleet pings straddle the settled switch too
        rows_after = len(count_listen_rows(port))
        ok = (
            result.ok
            and result.coexisting_listeners == expect_peak
            and hook_data.get("proc_peak_rows") == expect_peak
            and rows_after == expect_rows_after
            and not result.hook_error
        )
        record = {
            "old": old_mode.value, "new": new_mode.value,
            "ok": result.ok, "declared_peak": result.coexisting_listeners,
            "proc_peak_rows": hook_data.get("proc_peak_rows"),
            "rows_after": rows_after,
            "new_generation": result.new_generation,
            "window_probes": len(hook_data.get("window_replies", [])),
            "consistent": ok,
        }
        report["switches"].append(record)
        log(f"RESULT switch old={old_mode.value} new={new_mode.value} ok={result.ok} "
            f"declared_peak={result.coexisting_listeners} "
            f"proc_peak={hook_data.get('proc_peak_rows')} rows_after={rows_after} "
            f"window_probes={record['window_probes']} consistent={ok}")
        if not ok:
            log(f"  switch detail: {record}")
            stop_fleet.set()
            server.stop()
            return 1

    stop_fleet.set()
    for t in threads:
        t.join(timeout=30)
    fleet_summary = {
        "clients": 2 * per_family,
        "pings": fleet_stats["pings"],
        "affinity_mismatches": fleet_stats["mismatches"],
        "worker_errors": fleet_stats["errors"],
    }
    report["fleet"] = fleet_summary
    log(f"RESULT fleet clients={fleet_summary['clients']} pings={fleet_summary['pings']} "
        f"affinity_mismatches={fleet_summary['affinity_mismatches']} "
        f"worker_errors={fleet_summary['worker_errors']}")
    snap = server.snapshot()
    log(f"server snapshot: active_gen={snap.active_generation} mode={snap.mode} "
        f"peak_coexisting={snap.peak_coexisting_listeners} "
        f"accepted_total={snap.accepted_connections_total}")
    server.stop()
    if fleet_stats["mismatches"] or fleet_stats["errors"]:
        log("FATAL: fleet affinity/errors non-zero")
        return 1

    # ------------------------------------------------- Part 3: partial occupancy
    log("=== Part 3: partial port occupancy during update ===")
    p2 = free_tcp_port()
    holder = LegacyHolder(socket.AF_INET, "127.0.0.1", p2)
    log(f"legacy old-config listener occupies 127.0.0.1:{p2} (no SO_REUSEPORT)")
    occ = ReloadableServer(TaggedEcho("occ-new"))
    res = occ.start(ListenConfig(port=p2, mode=Mode.SPLIT), TaggedEcho("occ-new"))
    rows_during_failure = len(count_listen_rows(p2))
    v6_refused = refused("ipv6", "::1", p2)
    scenario_a = {
        "scenario": "start_split_while_legacy_holds_ipv4",
        "reload_ok": res.ok,
        "failed_label": res.failed_label,
        "failed_errno": res.failed_errno,
        "rolled_back_sockets": res.rolled_back_sockets,
        "proc_rows_after_failure": rows_during_failure,
        "v6_refused_after_rollback": v6_refused,
        "consistent": (not res.ok and res.failed_label == "split-ipv4"
                      and res.failed_errno == 98 and rows_during_failure == 1
                      and v6_refused),
    }
    report["occupancy"].append(scenario_a)
    log(f"RESULT occupancy scenario={scenario_a['scenario']} ok={res.ok} "
        f"failed={res.failed_label} errno={res.failed_errno} "
        f"rolled_back={res.rolled_back_sockets} proc_rows={rows_during_failure} "
        f"v6_refused={v6_refused} consistent={scenario_a['consistent']}")
    if not scenario_a["consistent"]:
        holder.close(); occ.stop()
        return 1

    holder.close()
    log("legacy occupant removed -> retry full split configuration")
    rec = occ.start(ListenConfig(port=p2, mode=Mode.SPLIT), TaggedEcho("occ-recovered"))
    if not rec.ok:
        log(f"FATAL: recovery start failed: {rec.error}")
        occ.stop()
        return 1
    c4 = TagClient("ipv4", "127.0.0.1", p2)
    c6 = TagClient("ipv6", "::1", p2)
    recv4 = c4.ping("recovery-v4")
    recv6 = c6.ping("recovery-v6")
    c4.close(); c6.close()
    log(f"recovery connections: {recv4!r} | {recv6!r}")
    if "handler=occ-recovered" not in recv4 or "handler=occ-recovered" not in recv6:
        log("FATAL: recovery traffic wrong")
        occ.stop()
        return 1
    occ.stop()

    # Scenario B: running v6-only generation + stale v4 holder; reload candidate
    # binds its v6 sibling first, then fails on v4 and rolls the sibling back.
    p3 = free_tcp_port()
    legacy3 = LegacyHolder(socket.AF_INET, "127.0.0.1", p3)
    s3 = ReloadableServer(TaggedEcho("h-v6only"))
    gen1_spec = ListenerSpec(socket.AF_INET6, "::1", p3, v6only=True, label="gen1-v6")
    r30 = s3.start(ListenConfig(port=p3, custom_specs=(gen1_spec,)), TaggedEcho("h-v6only"))
    if not r30.ok:
        log(f"FATAL: v6-only gen start failed: {r30.error}")
        legacy3.close(); s3.stop()
        return 1
    pinned = TagClient("ipv6", "::1", p3)
    candidate = ListenConfig(port=p3, custom_specs=(
        ListenerSpec(socket.AF_INET6, "::1", p3, v6only=True, label="reload-v6"),
        ListenerSpec(socket.AF_INET, "127.0.0.1", p3, label="reload-v4"),
    ))
    r31 = s3.reload(candidate, TaggedEcho("h-full"))
    sig = sorted(f"{r.family}:{r.local_address_hex}" for r in count_listen_rows(p3))
    pinned_reply = pinned.ping("pinned-through-failure")
    scenario_b = {
        "scenario": "reload_half_bound_rollback_keeps_old_gen",
        "reload_ok": r31.ok,
        "failed_label": r31.failed_label,
        "rolled_back_sockets": r31.rolled_back_sockets,
        "proc_signatures": sig,
        "pinned_reply": pinned_reply,
        "active_generation_after_failure": s3.snapshot().active_generation,
        "consistent": (not r31.ok and r31.failed_label == "reload-v4"
                       and r31.rolled_back_sockets == 1
                       and sig == ["ipv4:0100007F", "ipv6:00000000000000000000000001000000"]
                       and "gen=1 handler=h-v6only" in pinned_reply
                       and s3.snapshot().active_generation == 1),
    }
    report["occupancy"].append(scenario_b)
    log(f"RESULT occupancy scenario={scenario_b['scenario']} ok={r31.ok} "
        f"failed={r31.failed_label} rolled_back={r31.rolled_back_sockets} "
        f"sig={sig} active_gen={scenario_b['active_generation_after_failure']} "
        f"consistent={scenario_b['consistent']}")
    if not scenario_b["consistent"]:
        pinned.close(); legacy3.close(); s3.stop()
        return 1

    legacy3.close()
    r32 = s3.reload(ListenConfig(port=p3, mode=Mode.SPLIT), TaggedEcho("h-full"))
    if not r32.ok or r32.coexisting_listeners != 3:
        log(f"FATAL: final recovery switch failed: {r32.ok} {r32.error}")
        pinned.close(); s3.stop()
        return 1
    c4b = TagClient("ipv4", "127.0.0.1", p3)
    c6b = TagClient("ipv6", "::1", p3)
    ok4 = "gen=3 handler=h-full" in c4b.ping("final-v4")
    ok6 = "gen=3 handler=h-full" in c6b.ping("final-v6")
    log(f"final recovery switch ok, peak={r32.coexisting_listeners}, "
        f"v4_tag_ok={ok4} v6_tag_ok={ok6}")
    c4b.close(); c6b.close(); pinned.close()
    s3.stop(); legacy3.close()
    if not (ok4 and ok6):
        return 1

    # ------------------------------------------------- answer + report
    report["answer"] = {
        "dualstack_to_split_peak_listeners": 3,
        "split_to_dualstack_peak_listeners": 3,
        "dualstack_to_dualstack_peak_listeners": 2,
        "split_to_split_peak_listeners": 4,
        "explanation": "bind the complete new set while the old generation still "
                       "holds its listeners; peak = old listener count + new count",
    }
    report_path = Path(args.report) if args.report else ROOT / "reports" / "experiment-results.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    log(f"JSON report written to {report_path}")
    print("ANSWER dualstack<->split one switch needs 3 coexisting listener sockets "
          "(old 1 + new 2)")
    print("ANSWER split->split needs 4; dualstack->dualstack needs 2")
    print("EXPERIMENT_OK")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"EXPERIMENT_FAILED: {type(exc).__name__}: {exc}", flush=True)
        raise
