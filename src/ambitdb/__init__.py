"""Python client for AmbitDB, the access graph database: who can reach what, today or on any day.

import ambitdb

with ambitdb.connect("ambitdb://localhost:7744/acme") as db:
    for row in db.query("reach from $1", "CI deploy key"):
        print(row["id"], row["name"])
"""

from .client import (
    CLIENT_NAME,
    DEFAULT_PORT,
    Column,
    Connection,
    Result,
    Row,
    Stream,
    __version__,
    connect,
)
from .errors import (
    AmbitError,
    AuthError,
    ConnectionClosed,
    InternalError,
    NotFoundError,
    ProtocolError,
    QueryError,
)

__all__ = [
    "connect",
    "Connection",
    "Result",
    "Stream",
    "Row",
    "Column",
    "AmbitError",
    "QueryError",
    "NotFoundError",
    "AuthError",
    "ProtocolError",
    "InternalError",
    "ConnectionClosed",
    "CLIENT_NAME",
    "DEFAULT_PORT",
    "__version__",
]
