"""The driver against a fake server that plays bytes copied from PROTOCOL.md."""

import datetime as dt
import socket
import struct
import threading

import pytest

import ambitdb
from ambitdb import _wire as w
from ambitdb.client import Connection


def h(*parts) -> bytes:
    """Bytes written the way PROTOCOL.md section 11 writes them: hex pairs and "quoted text"."""
    out = b""
    for p in parts:
        if p.startswith('"'):
            out += p.strip('"').encode()
        else:
            out += bytes.fromhex(p)
    return out


class FakeServer:
    """The other end of a socket pair: checks each expected client chunk, then sends replies."""

    def __init__(self, script):
        self.client, self.server = socket.socketpair()
        self.script = script
        self.error = None
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        f = self.server.makefile("rb")
        try:
            for direction, data in self.script:
                if direction == "expect":
                    got = f.read(len(data))
                    assert got == data, f"client sent {got.hex(' ')}, expected {data.hex(' ')}"
                else:
                    self.server.sendall(data)
        except Exception as e:  # reported by finish()
            self.error = e
        finally:
            self.server.close()

    def finish(self):
        self.thread.join(5)
        if self.error:
            raise self.error


OPENING_1_1 = h("41 4D 42 54", "00 01", "00 01")
HELLO_ACME = h(
    "48",
    "00 00 00 33",
    "00 00 00 0E",
    '"ambitdb-py 0.1"',
    "00 00 00 05",
    '"token"',
    "00 00 00 0C",
    '"ambt_example"',
    "00 00 00 04",
    '"acme"',
)
WELCOME_ACME = h(
    "57",
    "00 00 00 35",
    "00 01",
    "00 00 00 0D",
    '"ambitdb 0.2.0"',
    "00 00 00 00 00 00 00 0B",
    "00 00 00 00 00 00 00 0A",
    "00",
    "00",
    "00 00 00 04",
    '"acme"',
    "01",
    "00 00 00 03",
    '"nir"',
)
QUERY_REACH = h("51", "00 00 00 17", "00 00 00 01", "00 00 00 0D", '"reach from k1"', "00 00")
ANSWER_REACH = h(
    "43",
    "00 00 00 16",
    "00 00 00 01",
    "00 02",
    "00 00 00 02",
    '"id"',
    "01",
    "00 00 00 04",
    '"name"',
    "01",
    "52",
    "00 00 00 23",
    "00 00 00 01",
    "00 00 00 01",
    "01",
    "00 00 00 06",
    '"deploy"',
    "01",
    "00 00 00 0B",
    '"Deploy role"',
    "44",
    "00 00 00 2C",
    "00 00 00 01",
    "00 00 00 00 00 00 00 01",
    "01",
    "00 00 00 13",
    '"k1 reaches 1 things"',
    "3F CA E1 47 AE 14 7A E1",
)
TERMINATE = h("58", "00 00 00 00")


def login(extra_script):
    fake = FakeServer([("expect", OPENING_1_1 + HELLO_ACME), ("send", WELCOME_ACME)] + extra_script)
    conn = Connection(fake.client, "ambitdb-py 0.1", "ambt_example", "acme")
    return fake, conn


def test_the_protocol_example_byte_by_byte():
    fake, conn = login([("expect", QUERY_REACH), ("send", ANSWER_REACH), ("expect", TERMINATE)])
    assert (conn.minor, conn.server, conn.things, conn.connections) == (1, "ambitdb 0.2.0", 11, 10)
    assert (conn.rules, conn.warning, conn.database, conn.user) == (None, None, "acme", "nir")

    r = conn.query("reach from k1")
    assert [tuple(c) for c in r.columns] == [("id", "text"), ("name", "text")]
    assert [tuple(row) for row in r] == [("deploy", "Deploy role")]
    assert r[0]["name"] == "Deploy role"
    assert r.note == "k1 reaches 1 things"
    assert r.server_ms == pytest.approx(0.21)
    conn.close()
    conn.close()  # a second close does nothing
    fake.finish()


def msg(kind: str, body: bytes) -> bytes:
    return w.frame(ord(kind), body)


def s(text: str) -> bytes:
    return w.put_str(text)


def test_notices_unknown_messages_and_new_fields_are_skipped():
    answer = (
        msg("N", s("acme was reloaded"))
        + msg("Z", b"\x01\x02\x03")  # a message type from a future version
        + msg(
            "C",
            struct.pack(">IH", 1, 3)
            + s("n")
            + b"\x02"
            + s("day")
            + b"\x03"
            + s("x")
            + b"\x01"
            + b"future field",
        )
        + msg(
            "R",
            struct.pack(">II", 1, 1)
            + b"\x02"
            + struct.pack(">q", -7)
            + b"\x03"
            + struct.pack(">i", 20605)
            + b"\x00",
        )
        + msg("D", struct.pack(">IQ", 1, 1) + b"\x00" + struct.pack(">d", 1.5) + b"more")
    )
    fake, conn = login([("expect", w.query(1, "q", [])), ("send", answer)])
    r = conn.query("q")
    assert r.rows == [(-7, dt.date(2026, 6, 1), None)]
    assert [c.kind for c in r.columns] == ["int", "date", "text"]
    assert r.note is None and r.server_ms == 1.5
    assert conn.notices == ["acme was reloaded"]
    fake.finish()


def test_parameters_are_sent_as_text():
    fake, conn = login(
        [
            ("expect", w.query(1, "reach from $1 at $2 limit $3", ['O\'Brien "laptop"', "2026-06-01", "5"])),
            ("send", msg("D", struct.pack(">IQ", 1, 0) + b"\x00" + struct.pack(">d", 0))),
        ]
    )
    conn.query("reach from $1 at $2 limit $3", 'O\'Brien "laptop"', dt.date(2026, 6, 1), 5)
    with pytest.raises(TypeError):
        conn.query("reach from $1", True)
    fake.finish()


def test_errors_map_to_classes_and_auth_errors_close():
    def err(qid, code, message):
        return msg("E", struct.pack(">I", qid) + s(code) + s(message))

    fake, conn = login(
        [
            ("expect", w.query(1, "nonsense", [])),
            ("send", err(1, "syntax", "unknown command 'nonsense'")),
            ("expect", w.query(2, "q", [])),
            ("send", err(2, "brand_new_code", "something new")),
            ("expect", w.query(3, "q", [])),
            ("send", err(3, "auth", "you may not")),
        ]
    )
    with pytest.raises(ambitdb.QueryError) as e:
        conn.query("nonsense")
    assert e.value.code == "syntax" and "unknown command" in str(e.value)
    with pytest.raises(ambitdb.InternalError) as e:
        conn.query("q")
    assert e.value.code == "brand_new_code"
    assert not conn.closed
    with pytest.raises(ambitdb.AuthError):
        conn.query("q")
    assert conn.closed
    with pytest.raises(ambitdb.ConnectionClosed):
        conn.query("q")
    fake.finish()


def test_a_refused_hello_raises_the_servers_error():
    fake = FakeServer(
        [
            ("expect", OPENING_1_1 + HELLO_ACME),
            (
                "send",
                msg(
                    "E",
                    struct.pack(">I", 0) + s("not_found") + s("no database 'acme'; the databases are: a, b"),
                ),
            ),
        ]
    )
    with pytest.raises(ambitdb.NotFoundError) as e:
        Connection(fake.client, "ambitdb-py 0.1", "ambt_example", "acme")
    assert "the databases are" in str(e.value)
    fake.finish()


def test_a_1_0_server_is_understood():
    welcome_1_0 = h(
        "57",
        "00 00 00 25",
        "00 00",
        "00 00 00 0D",
        '"ambitdb 0.1.0"',
        "00 00 00 00 00 00 00 0B",
        "00 00 00 00 00 00 00 0A",
        "00",
        "00",
    )
    fake = FakeServer([("expect", OPENING_1_1 + HELLO_ACME), ("send", welcome_1_0)])
    conn = Connection(fake.client, "ambitdb-py 0.1", "ambt_example", "acme")
    assert conn.minor == 0 and conn.database is None and conn.user is None
    fake.finish()


def test_urls():
    with pytest.raises(ValueError, match="ambitdb://"):
        ambitdb.connect("postgres://localhost/acme")
    with pytest.raises(ValueError, match="unknown URL setting"):
        ambitdb.connect("ambitdb://localhost/acme?password=x")
    with pytest.raises(ambitdb.ConnectionClosed, match="cannot connect"):
        ambitdb.connect("ambitdb://127.0.0.1:1/acme", timeout=2)
