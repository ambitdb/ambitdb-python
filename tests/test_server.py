"""The driver against a real AmbitDB server.

Needs the `ambitdb` binary: on PATH, or named by AMBITDB_BIN. Without it these tests are skipped.
The data is AmbitDB's example company (tests/data/company), served as two databases.
"""

import datetime as dt
import os
import re
import shutil
import socket
import subprocess
import time
from pathlib import Path

import pytest

import ambitdb

DATA = Path(__file__).parent / "data" / "company"
BIN = os.environ.get("AMBITDB_BIN") or shutil.which("ambitdb")

pytestmark = pytest.mark.skipif(not BIN, reason="needs the ambitdb binary (AMBITDB_BIN or PATH)")


def run(*args) -> str:
    return subprocess.run([BIN, *map(str, args)], check=True, capture_output=True, text=True).stdout


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, folder: Path, *extra):
        self.port = free_port()
        self.proc = subprocess.Popen(
            [
                BIN,
                "serve",
                str(folder),
                "--rules",
                str(DATA / "rules.toml"),
                "--listen",
                f"127.0.0.1:{self.port}",
                *map(str, extra),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        deadline = time.time() + 15
        while True:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=1).close()
                return
            except OSError:
                if self.proc.poll() is not None or time.time() > deadline:
                    raise RuntimeError(f"the server did not start: {self.proc.stderr.read()}") from None
                time.sleep(0.05)

    @property
    def url(self) -> str:
        return f"ambitdb://127.0.0.1:{self.port}"

    def stop(self):
        self.proc.terminate()
        self.proc.wait(10)


@pytest.fixture(scope="module")
def folder(tmp_path_factory) -> Path:
    d = tmp_path_factory.mktemp("data")
    for name in ("acme", "globex"):
        run("import", DATA, "--out", d / f"{name}.ambit")
    return d


@pytest.fixture(scope="module")
def server(folder):
    s = Server(folder)
    yield s
    s.stop()


@pytest.fixture()
def db(server):
    with ambitdb.connect(f"{server.url}/acme") as conn:
        yield conn


def test_welcome(db):
    assert (db.database, db.user, db.things, db.connections) == ("acme", None, 11, 10)
    assert db.minor == 1 and db.server.startswith("ambitdb ")
    assert db.rules and db.rules.endswith("rules.toml")


def test_query_with_parameters_and_dates(db):
    now = db.query("reach from $1", "CI deploy key")
    assert sorted(now.column("id")) == ["build", "db", "deploy", "vault"]
    assert now.note == "CI deploy key reaches 4 things"

    then = db.query("reach from $1 at $2", "CI deploy key", dt.date(2026, 11, 10))
    assert sorted(then.column("id")) == ["build", "deploy"]

    path = db.query("paths from $1 to $2", "key", "db")
    assert [c.name for c in path.columns][:4] == ["step", "from", "connection", "to"]
    started = path.column("started")
    assert all(isinstance(d, dt.date) for d in started)
    assert started[0] == dt.date(2026, 11, 3)
    assert path[0]["step"] == 1 and isinstance(path[0]["step"], int)


def test_a_parameter_is_always_a_value(db):
    # The value lands in quotes, so it is looked up as a name and cannot change the query.
    with pytest.raises(ambitdb.NotFoundError, match="no thing"):
        db.query("reach from $1", 'key" at 2026-01-01 why "')
    assert len(db.query("reach from $1", "key")) == 4  # still usable


def test_errors_leave_the_connection_open(db):
    with pytest.raises(ambitdb.QueryError) as e:
        db.query("frobnicate everything")
    assert e.value.code == "syntax"
    with pytest.raises(ambitdb.QueryError) as e:
        db.query('use rules "/etc/passwd"')
    assert e.value.code == "invalid"
    db.ping()
    assert len(db.query("stats")) > 0


def test_stream_reads_rows_as_they_arrive(db):
    with db.stream("pairs") as s:
        assert [c.name for c in s.columns] == ["start", "end", "rules"]
        rows = list(s)
    assert s.done and s.row_count == len(rows) > 0

    # A stream left half-read is finished before the next query.
    s = db.stream("pairs")
    next(s)
    assert len(db.query("reach from key")) == 4
    assert s.done


def test_new_queries(db):
    top = db.query("top identities type $1 limit 1", "key")
    assert top[0].as_dict() == {
        "id": "key",
        "name": "CI deploy key",
        "type": "key",
        "reach": 4,
        "longest path": 3,
    }

    unused = db.query("unused days 20 at $1", dt.date(2026, 12, 1))
    rows = {(r["from"], r["to"]): r for r in unused}
    assert rows[("eng", "repo")]["idle days"] == 91
    assert rows[("admin", "db")]["last used"] == "never"
    assert rows[("admin", "db")]["idle days"] is None


def test_databases_and_choosing_one(server, db):
    names = {d["name"]: d for d in db.databases()}
    assert set(names) == {"acme", "globex"}
    assert names["acme"]["current"] == "yes" and names["acme"]["things"] == 11
    with ambitdb.connect(server.url, database="globex") as g:
        assert g.database == "globex"
    with pytest.raises(ambitdb.NotFoundError, match="acme"):
        ambitdb.connect(server.url)  # several databases and no name
    with pytest.raises(ambitdb.NotFoundError):
        ambitdb.connect(f"{server.url}/nope")


def test_reload_tells_other_connections(server, db):
    note = db.execute("reload")
    assert "reloaded acme" in note
    with ambitdb.connect(f"{server.url}/acme") as other:
        db.execute("reload")
        other.query("stats")
        assert any("reload" in n for n in other.notices)


def test_to_pandas(db):
    pd = pytest.importorskip("pandas")
    df = db.query("paths from key to db").to_pandas()
    assert list(df["step"]) == [1, 2, 3]
    assert str(df["step"].dtype) == "Int64"
    assert pd.api.types.is_datetime64_any_dtype(df["started"])


@pytest.fixture(scope="module")
def secure(folder, tmp_path_factory):
    d = tmp_path_factory.mktemp("secure")
    out = run("user", "add", d / "users.toml", "--name", "nir")
    token = re.search(r"ambt_[0-9a-f]{64}", out).group(0)
    run("user", "add", d / "users.toml", "--name", "ci", "--database", "globex")
    run("tls", "self-signed", "--out", d / "certs")
    s = Server(
        folder,
        "--users",
        d / "users.toml",
        "--tls-cert",
        d / "certs" / "cert.pem",
        "--tls-key",
        d / "certs" / "key.pem",
    )
    s.token = token
    s.ca = str(d / "certs" / "cert.pem")
    yield s
    s.stop()


def test_tls_and_tokens(secure, monkeypatch):
    with ambitdb.connect(f"{secure.url}/acme?tls=true&ca_file={secure.ca}", token=secure.token) as db:
        assert db.user == "nir" and db.database == "acme"
        assert len(db.query("reach from key")) == 4

    monkeypatch.setenv("AMBITDB_TOKEN", secure.token)
    with ambitdb.connect(f"{secure.url}/globex", tls=True, ca_file=secure.ca) as db:
        assert db.user == "nir"
    monkeypatch.delenv("AMBITDB_TOKEN")

    with pytest.raises(ambitdb.AuthError):
        ambitdb.connect(f"{secure.url}/acme", tls=True, ca_file=secure.ca, token="ambt_" + "0" * 64)
    with pytest.raises(ambitdb.AuthError, match="TLS"):
        ambitdb.connect(f"{secure.url}/acme", token=secure.token)
    with pytest.raises(ambitdb.ConnectionClosed, match="TLS"):
        ambitdb.connect(f"{secure.url}/acme", tls=True, token=secure.token)  # certificate not trusted
