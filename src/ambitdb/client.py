"""Connections, results and streams."""

from __future__ import annotations

import datetime as _dt
import os
import socket
import ssl
from collections.abc import Iterator, Sequence
from typing import Any, NamedTuple
from urllib.parse import parse_qs, unquote, urlparse

from . import _wire as w
from .errors import CLOSES, ConnectionClosed, ProtocolError, from_server

__version__ = "0.1.0"  # x-release-please-version
CLIENT_NAME = f"ambitdb-python {__version__}"
DEFAULT_PORT = 7744


class Column(NamedTuple):
    name: str
    #: "text", "int" or "date"
    kind: str


class Row(tuple):
    """One row: a tuple that can also be read by column name, `row["name"]`."""

    __slots__ = ()
    _index: dict = {}
    _names: tuple = ()

    def __getitem__(self, key):
        if isinstance(key, str):
            try:
                key = self._index[key]
            except KeyError:
                raise KeyError(
                    f"no column named {key!r}; the columns are: {', '.join(self._names)}"
                ) from None
        return tuple.__getitem__(self, key)

    def get(self, name: str, default: Any = None) -> Any:
        i = self._index.get(name)
        return default if i is None else tuple.__getitem__(self, i)

    def keys(self) -> tuple:
        return self._names

    def as_dict(self) -> dict:
        return dict(zip(self._names, self))

    def __repr__(self) -> str:
        return "Row(" + ", ".join(f"{k}={v!r}" for k, v in zip(self._names, self)) + ")"


def _row_type(columns: Sequence[Column]) -> type:
    names = tuple(c.name for c in columns)
    return type(
        "Row", (Row,), {"__slots__": (), "_index": {n: i for i, n in enumerate(names)}, "_names": names}
    )


class Result:
    """A whole answer: `columns`, `rows`, the server's `note` and `server_ms`."""

    def __init__(self, columns: list[Column], rows: list[Row], note: str | None, server_ms: float):
        self.columns = columns
        self.rows = rows
        self.note = note
        self.server_ms = server_ms

    def __iter__(self) -> Iterator[Row]:
        return iter(self.rows)

    def __len__(self) -> int:
        return len(self.rows)

    def __getitem__(self, i):
        return self.rows[i]

    def column(self, name: str) -> list:
        """Every value of one column, in row order."""
        return [r[name] for r in self.rows]

    def to_dicts(self) -> list[dict]:
        return [r.as_dict() for r in self.rows]

    def to_pandas(self):
        """The rows as a pandas DataFrame (needs pandas: `pip install ambitdb[pandas]`).
        Int columns become nullable `Int64`, date columns `datetime64`."""
        try:
            import pandas as pd
        except ImportError:
            raise ImportError("to_pandas needs pandas: pip install 'ambitdb[pandas]'") from None
        df = pd.DataFrame([tuple(r) for r in self.rows], columns=[c.name for c in self.columns])
        for c in self.columns:
            if c.kind == "int":
                df[c.name] = df[c.name].astype("Int64")
            elif c.kind == "date":
                df[c.name] = pd.to_datetime(df[c.name])
        return df

    def __repr__(self) -> str:
        return f"<Result {len(self.rows)} rows, columns={[c.name for c in self.columns]}, note={self.note!r}>"


class Stream:
    """An answer read as it arrives, for queries with many rows (such as `pairs`).

    Iterate over it for rows. `columns` is known at once; `note`, `server_ms` and `row_count` once
    the last row has been read. Read it to the end, or `close()` it, before the next query; the
    connection does that for you if you forget.
    """

    def __init__(self, conn: Connection, qid: int):
        self._conn = conn
        self._id = qid
        self._batch: list[Row] = []
        self._pos = 0
        self.done = False
        self.columns: list[Column] = []
        self.note: str | None = None
        self.server_ms: float | None = None
        self.row_count: int | None = None
        self._row = Row
        # The first message tells whether there is a table at all.
        self._read_next()

    def _read_next(self) -> None:
        kind, r = self._conn._read_answer(self._id)
        if kind == w.COLUMNS:
            n = r.u16()
            self.columns = [Column(r.str(), w.KIND_NAMES.get(r.u8(), "unknown")) for _ in range(n)]
            self._row = _row_type(self.columns)
        elif kind == w.ROWS:
            n = r.u32()
            width = len(self.columns)
            row = self._row
            self._batch = [row(r.value() for _ in range(width)) for _ in range(n)]
            self._pos = 0
        elif kind == w.DONE:
            self.row_count = r.u64()
            self.note = r.opt_str()
            self.server_ms = r.f64()
            self._finish()

    def _finish(self) -> None:
        self.done = True
        if self._conn._active is self:
            self._conn._active = None

    def __iter__(self) -> Stream:
        return self

    def __next__(self) -> Row:
        while self._pos >= len(self._batch):
            if self.done:
                raise StopIteration
            self._batch, self._pos = [], 0
            try:
                self._read_next()
            except Exception:
                self._finish()
                raise
        row = self._batch[self._pos]
        self._pos += 1
        return row

    def fetch_all(self) -> Result:
        """Reads the rest, and returns the whole answer."""
        rows = list(self)
        return Result(self.columns, rows, self.note, self.server_ms or 0.0)

    def close(self) -> None:
        """Reads and drops the rest of the answer, so the connection can take the next query."""
        for _ in self:
            pass

    def __enter__(self) -> Stream:
        return self

    def __exit__(self, *exc) -> None:
        if not self.done and not self._conn.closed:
            self.close()


def _param(v: Any) -> str:
    if isinstance(v, bool):
        raise TypeError("a query parameter cannot be a bool")
    if isinstance(v, _dt.datetime):
        return v.date().isoformat()
    if isinstance(v, _dt.date):
        return v.isoformat()
    return str(v)


class Connection:
    """One session with one database. Not safe to share between threads: open one per thread."""

    def __init__(self, sock: socket.socket, client_name: str, token: str | None, database: str):
        self._sock = sock
        self._file = sock.makefile("rb")
        self._next_id = 0
        self._active: Stream | None = None
        self.closed = False
        #: Messages the server sent outside an answer, such as "the database was reloaded".
        self.notices: list[str] = []

        auth, data = ("token", token) if token else ("none", "")
        self._send(w.opening() + w.hello(client_name, auth, data, database))
        kind, body = self._read_message()
        if kind == w.ERROR:
            r = w.Reader(body)
            r.u32()
            code, message = r.str(), r.str()
            self._close_socket()
            raise from_server(code, message)
        if kind != w.WELCOME:
            self._close_socket()
            raise ProtocolError("protocol", f"expected Welcome, got message type {kind!r}")
        r = w.Reader(body)
        #: The minor protocol version both sides use.
        self.minor: int = r.u16()
        #: The server's name and version, such as "ambitdb 0.2.0".
        self.server: str = r.str()
        #: Number of things and connections in the open database.
        self.things: int = r.u64()
        self.connections: int = r.u64()
        #: The rule file the session starts with, if any.
        self.rules: str | None = r.opt_str()
        #: A problem worth showing the user, such as a damaged change log.
        self.warning: str | None = r.opt_str()
        #: The database this session uses, and the user the token belongs to (protocol 1.1).
        self.database: str | None = None
        self.user: str | None = None
        if self.minor >= 1:
            self.database = r.str()
            self.user = r.opt_str()

    # -- asking ------------------------------------------------------------------------------

    def query(self, text: str, *params: Any) -> Result:
        """Runs one query and returns the whole answer.

        Write `$1`, `$2`, ... where a name, day or number goes, and pass the values as `params`;
        never paste user input into `text`:

            db.query("reach from $1 at $2", "CI deploy key", date(2026, 11, 10))
        """
        return self.stream(text, *params).fetch_all()

    def stream(self, text: str, *params: Any) -> Stream:
        """Runs one query and returns its rows as they arrive. See `Stream`."""
        self._check_open()
        if self._active is not None:
            self._active.close()
        self._next_id = (self._next_id + 1) & 0xFFFFFFFF or 1
        qid = self._next_id
        self._send(w.query(qid, text, [_param(p) for p in params]))
        s = Stream(self, qid)
        if not s.done:
            self._active = s
        return s

    def execute(self, text: str, *params: Any) -> str | None:
        """Runs a query for its effect and returns the server's note, such as for `reload`."""
        return self.query(text, *params).note

    def databases(self) -> list[dict]:
        """The databases this user may open: name, things, connections, current."""
        return self.query("databases").to_dicts()

    def ping(self) -> None:
        """Checks that the connection still works; raises if it does not."""
        self._check_open()
        if self._active is not None:
            self._active.close()
        token = 0x414D4254
        self._send(w.ping(token))
        while True:
            kind, body = self._read_message()
            if kind == w.PONG:
                if w.Reader(body).u64() != token:
                    raise ProtocolError("protocol", "the server answered a ping with the wrong token")
                return

    # -- closing -----------------------------------------------------------------------------

    def close(self) -> None:
        """Says goodbye and closes the connection. Safe to call more than once."""
        if self.closed:
            return
        try:
            self._send(w.terminate())
        except OSError:
            pass
        self._close_socket()

    def __enter__(self) -> Connection:
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def __repr__(self) -> str:
        state = "closed" if self.closed else f"{self.things} things, {self.connections} connections"
        return f"<ambitdb.Connection database={self.database!r} user={self.user!r} {state}>"

    # -- internals ---------------------------------------------------------------------------

    def _check_open(self) -> None:
        if self.closed:
            raise ConnectionClosed("connection", "the connection is closed")

    def _close_socket(self) -> None:
        self.closed = True
        self._active = None
        for c in (self._file, self._sock):
            try:
                c.close()
            except OSError:
                pass

    def _send(self, data: bytes) -> None:
        try:
            self._sock.sendall(data)
        except OSError as e:
            self._close_socket()
            raise ConnectionClosed("connection", f"cannot send to the server: {e}") from None

    def _read_exact(self, n: int) -> bytes:
        try:
            data = self._file.read(n)
        except OSError as e:
            self._close_socket()
            raise ConnectionClosed("connection", f"cannot read from the server: {e}") from None
        if data is None or len(data) < n:
            self._close_socket()
            raise ConnectionClosed("connection", "the server closed the connection")
        return data

    def _read_message(self) -> tuple:
        """The next message, skipping notices (kept in `notices`)."""
        while True:
            head = self._read_exact(5)
            kind = head[0]
            length = int.from_bytes(head[1:5], "big")
            if length > w.MAX_MESSAGE:
                self._close_socket()
                raise ProtocolError("too_large", f"a message from the server is {length} bytes long")
            body = self._read_exact(length)
            if kind == w.NOTICE:
                self.notices.append(w.Reader(body).str())
                continue
            return kind, body

    def _read_answer(self, qid: int) -> tuple:
        """The next message of the answer to query `qid`, as (type, reader positioned after the id).
        Raises the server's error; messages of unknown types are skipped (section 9)."""
        while True:
            kind, body = self._read_message()
            if kind not in (w.COLUMNS, w.ROWS, w.DONE, w.ERROR):
                continue
            r = w.Reader(body)
            got = r.u32()
            if kind == w.ERROR:
                code, message = r.str(), r.str()
                if code in CLOSES:
                    self._close_socket()
                raise from_server(code, message)
            if got != qid:
                self._close_socket()
                raise ProtocolError("protocol", f"expected an answer to query {qid}, got one for {got}")
            return kind, r


def connect(
    url: str | None = None,
    *,
    host: str | None = None,
    port: int | None = None,
    database: str | None = None,
    token: str | None = None,
    tls: bool | None = None,
    ca_file: str | None = None,
    verify_hostname: bool = True,
    timeout: float | None = 30.0,
    client_name: str = CLIENT_NAME,
) -> Connection:
    """Opens a connection to an AmbitDB server.

        ambitdb.connect()                                   # 127.0.0.1:7744, its only database
        ambitdb.connect("ambitdb://localhost:7744/acme")
        ambitdb.connect("ambitdb://ambit.internal/acme?tls=true&ca_file=cert.pem", token=token)

    Settings in the URL (`tls`, `ca_file`, `verify_hostname`) and keyword arguments can be mixed;
    keyword arguments win. Without `token`, the `AMBITDB_TOKEN` environment variable is used.
    `timeout` limits connecting and logging in, in seconds; queries may run as long as they need.
    """
    u_host, u_port, u_db, u_opts = None, None, None, {}
    if url:
        p = urlparse(url)
        if p.scheme != "ambitdb":
            raise ValueError(f"an AmbitDB URL starts with ambitdb://, not {url!r}")
        u_host, u_port = p.hostname, p.port
        u_db = unquote(p.path.lstrip("/")) or None
        u_opts = {k: v[-1] for k, v in parse_qs(p.query).items()}
        unknown = set(u_opts) - {"tls", "ca_file", "verify_hostname"}
        if unknown:
            raise ValueError(f"unknown URL setting(s): {', '.join(sorted(unknown))}")

    def flag(v: str | None) -> bool | None:
        return None if v is None else v.lower() in ("1", "true", "yes", "on")

    host = host or u_host or "127.0.0.1"
    port = port or u_port or DEFAULT_PORT
    database = database if database is not None else (u_db or "")
    token = token or os.environ.get("AMBITDB_TOKEN") or None
    tls = tls if tls is not None else bool(flag(u_opts.get("tls")))
    ca_file = ca_file or u_opts.get("ca_file")
    if "verify_hostname" in u_opts and verify_hostname:
        verify_hostname = bool(flag(u_opts["verify_hostname"]))

    try:
        sock = socket.create_connection((host, port), timeout=timeout)
    except OSError as e:
        raise ConnectionClosed("connection", f"cannot connect to {host}:{port}: {e}") from None
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    try:
        if tls:
            ctx = ssl.create_default_context(cafile=ca_file)
            ctx.check_hostname = verify_hostname
            sock = ctx.wrap_socket(sock, server_hostname=host)
        conn = Connection(sock, client_name, token, database)
    except ssl.SSLError as e:
        sock.close()
        raise ConnectionClosed("connection", f"TLS with {host}:{port} failed: {e}") from None
    except BaseException:
        sock.close()
        raise
    sock.settimeout(None)
    return conn
