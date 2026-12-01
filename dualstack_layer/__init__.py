"""dualstack_layer — a real, generation-safe socket listening layer.

The same service can be exposed as:

* :class:`Mode.DUALSTACK` — one ``AF_INET6`` socket bound to ``::`` with
  ``IPV6_V6ONLY=0`` (one socket serves both IPv4-mapped and native IPv6
  clients);
* :class:`Mode.SPLIT` — two independent listening sockets, one ``AF_INET``
  (default ``127.0.0.1``) and one ``AF_INET6`` (default ``::1``).

Configuration updates are *generation based*:

* a new :class:`~dualstack_layer.server.ReloadableServer` generation binds and
  listens its **whole** listener set before it is published — a half-bound set
  is rolled back and can never be reported available;
* already accepted connections stay owned by the generation (and therefore
  the handler) that accepted them for their whole lifetime;
* the previous generation's listeners are closed only after the new set is
  fully up, so listener resources of both generations coexist for one switch.

Public API::

    from dualstack_layer import (
        ReloadableServer, ListenConfig, Mode, ListenerSpec,
        TaggedEcho, TagClient, count_listen_rows,
        required_coexisting_listeners, switch_resource_matrix,
        free_tcp_port, BindSetError, ReloadResult, ServerSnapshot,
    )
"""

from .config import (
    MODE_LISTENER_COUNT,
    ListenerSpec,
    ListenConfig,
    Mode,
    free_tcp_port,
)
from .diag import (
    ListenRow,
    SwitchResource,
    count_listen_rows,
    count_listening_sockets,
    format_matrix,
    required_coexisting_listeners,
    switch_resource_matrix,
)
from .protocol import TaggedEcho, parse_welcome
from .client import TagClient, Welcome
from .sockets import BindSetError, ListenerSet, build_listener_set
from .generation import Connection, Generation, normalize_peer
from .server import ReloadableServer, ReloadResult, ServerSnapshot

__version__ = "1.0.0"

__all__ = [
    # config
    "Mode",
    "ListenConfig",
    "ListenerSpec",
    "MODE_LISTENER_COUNT",
    "free_tcp_port",
    # sockets
    "BindSetError",
    "ListenerSet",
    "build_listener_set",
    # runtime
    "Connection",
    "Generation",
    "normalize_peer",
    "ReloadableServer",
    "ReloadResult",
    "ServerSnapshot",
    # protocol / clients
    "TaggedEcho",
    "TagClient",
    "Welcome",
    "parse_welcome",
    # diagnostics / resource accounting
    "ListenRow",
    "SwitchResource",
    "count_listen_rows",
    "count_listening_sockets",
    "required_coexisting_listeners",
    "switch_resource_matrix",
    "format_matrix",
]
