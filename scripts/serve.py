#!/usr/bin/env python3
"""Standalone tagged echo service for manual IPv4/IPv6 experiments.

Examples:

    # One dual-stack socket on [::]:41080 serving both 127.0.0.1 and ::1
    python3 scripts/serve.py --port 41080 --mode dualstack

    # Two independent listeners on 127.0.0.1:41080 and [::1]:41080
    python3 scripts/serve.py --port 41080 --mode split

Then from another shell (or any TCP client speaking the line protocol):

    python3 - <<'PY'
    import sys; sys.path.insert(0, "/workspace")
    from dualstack_layer import TagClient
    for fam, host in [("ipv4", "127.0.0.1"), ("ipv6", "::1")]:
        c = TagClient(fam, host, 41080)
        print(fam, c.welcome.raw, "->", c.ping("hello"))
        c.close()
    PY

The service itself is intentionally thin: all reload/generation semantics live
in :class:`dualstack_layer.server.ReloadableServer` (see run_experiment.py for
the switching demonstration).
"""

from __future__ import annotations

import argparse
import signal
import sys
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dualstack_layer import ListenConfig, Mode, ReloadableServer, TaggedEcho  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Dual-stack / split IPv4+IPv6 echo listener")
    parser.add_argument("--port", type=int, default=41080, help="TCP port (default 41080)")
    parser.add_argument(
        "--mode", choices=[m.value for m in Mode], default=Mode.DUALSTACK.value,
        help="dualstack = one AF_INET6 v6only=0 socket; split = separate v4+v6 sockets",
    )
    parser.add_argument("--ipv4-host", default="127.0.0.1", help="split-mode IPv4 bind host")
    parser.add_argument("--ipv6-host", default="::1", help="split-mode IPv6 bind host")
    parser.add_argument("--dual-host", default="::", help="dual-stack bind host")
    parser.add_argument("--handler-id", default="serve-echo", help="handler tag id")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = ListenConfig(
        port=args.port,
        mode=Mode(args.mode),
        ipv4_host=args.ipv4_host,
        ipv6_host=args.ipv6_host,
        dual_host=args.dual_host,
    )
    handler = TaggedEcho(args.handler_id)
    server = ReloadableServer(handler, name="standalone-serve")
    result = server.start(config, handler)
    if not result.ok:
        print(
            f"START_FAILED label={result.failed_label} endpoint={result.failed_endpoint} "
            f"errno={result.failed_errno} error={result.error}",
            file=sys.stderr,
            flush=True,
        )
        return 1

    print(f"listening mode={args.mode} port={args.port} handler={args.handler_id}", flush=True)
    for spec in config.specs():
        print(f"  socket {spec.family_name} {spec.endpoint()} (v6only={spec.v6only})", flush=True)
    print("protocol: WELCOME banner; send 'PING [seq]' / 'ECHO <text>' / 'QUIT'; Ctrl+C stops",
          flush=True)

    stop_event = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop_event.set())
    signal.signal(signal.SIGTERM, lambda *_: stop_event.set())
    try:
        while not stop_event.wait(0.5):
            pass
    finally:
        server.stop()
        print("server stopped", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
