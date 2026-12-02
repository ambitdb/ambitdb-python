"""The bytes of AmbitDB's wire protocol, version 1.1 (docs/PROTOCOL.md in the AmbitDB repo).

Every message after the opening bytes is: one type byte, a u32 body length, then the body.
All numbers are big-endian.
"""

from __future__ import annotations

import datetime as _dt
import struct

MAGIC = b"AMBT"
MAJOR = 1
MINOR = 1

# Client to server.
HELLO = ord("H")
QUERY = ord("Q")
PING = ord("P")
TERMINATE = ord("X")

# Server to client.
WELCOME = ord("W")
COLUMNS = ord("C")
ROWS = ord("R")
DONE = ord("D")
ERROR = ord("E")
NOTICE = ord("N")
PONG = ord("O")

# Column kinds and value tags.
NULL = 0
TEXT = 1
INT = 2
DATE = 3
KIND_NAMES = {TEXT: "text", INT: "int", DATE: "date"}

# A driver must accept any server message up to 64 MiB (section 10).
MAX_MESSAGE = 64 * 1024 * 1024

EPOCH = _dt.date(1970, 1, 1)


def opening() -> bytes:
    return MAGIC + struct.pack(">HH", MAJOR, MINOR)


def frame(kind: int, body: bytes) -> bytes:
    return struct.pack(">BI", kind, len(body)) + body


def put_str(s: str) -> bytes:
    b = s.encode("utf-8")
    return struct.pack(">I", len(b)) + b


def hello(client: str, auth: str, auth_data: str, database: str) -> bytes:
    return frame(HELLO, put_str(client) + put_str(auth) + put_str(auth_data) + put_str(database))


def query(qid: int, text: str, params: list[str]) -> bytes:
    body = struct.pack(">I", qid) + put_str(text) + struct.pack(">H", len(params))
    for p in params:
        body += put_str(p)
    return frame(QUERY, body)


def ping(token: int) -> bytes:
    return frame(PING, struct.pack(">Q", token))


def terminate() -> bytes:
    return frame(TERMINATE, b"")


class Reader:
    """Reads the fields of one message body, in order. Bytes after the known fields are ignored,
    which is how newer servers can add fields at the end (section 9)."""

    def __init__(self, body: bytes):
        self.b = body
        self.i = 0

    def _take(self, n: int) -> bytes:
        if self.i + n > len(self.b):
            from .errors import ProtocolError

            raise ProtocolError("protocol", "a message from the server ended too early")
        out = self.b[self.i : self.i + n]
        self.i += n
        return out

    def u8(self) -> int:
        return self._take(1)[0]

    def u16(self) -> int:
        return struct.unpack(">H", self._take(2))[0]

    def u32(self) -> int:
        return struct.unpack(">I", self._take(4))[0]

    def u64(self) -> int:
        return struct.unpack(">Q", self._take(8))[0]

    def i32(self) -> int:
        return struct.unpack(">i", self._take(4))[0]

    def i64(self) -> int:
        return struct.unpack(">q", self._take(8))[0]

    def f64(self) -> float:
        return struct.unpack(">d", self._take(8))[0]

    def str(self) -> str:
        return self._take(self.u32()).decode("utf-8")

    def opt_str(self) -> str | None:
        return self.str() if self.u8() else None

    def value(self):
        tag = self.u8()
        if tag == NULL:
            return None
        if tag == TEXT:
            return self.str()
        if tag == INT:
            return self.i64()
        if tag == DATE:
            return EPOCH + _dt.timedelta(days=self.i32())
        from .errors import ProtocolError

        raise ProtocolError("protocol", f"unknown value tag {tag}")
