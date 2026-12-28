"""How soon an engine connection notices that the network path to its server is gone."""

from __future__ import annotations

import os
from typing import Any

NETWORK_DEFAULTS: dict[str, int] = {
    "connect_timeout": 10,
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
    "tcp_user_timeout": 60_000,
}
_ENVIRONMENT = {"connect_timeout": "PGCONNECT_TIMEOUT"}


def network_options(connect_kwargs: dict[str, Any], connection_string: str) -> dict[str, int]:
    """The libpq network settings that neither the caller, the DSN nor the environment sets.

    With these a statement whose server went silent fails after about a minute. Linux alone gives up
    after about fifteen minutes, or never while the client only waits.
    """
    from psycopg.conninfo import conninfo_to_dict

    own = conninfo_to_dict(connection_string)
    return {
        name: value
        for name, value in NETWORK_DEFAULTS.items()
        if name not in connect_kwargs and name not in own and not os.environ.get(_ENVIRONMENT.get(name, ""))
    }
