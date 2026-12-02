# ambitdb-python

The Python client for [AmbitDB](https://github.com/ambitdb/ambitdb), the access graph database:
ask who can reach what, today or on any day in the past, from Python scripts and notebooks.

```python
import ambitdb

with ambitdb.connect("ambitdb://localhost:7744/acme") as db:
    for row in db.query("reach from $1 at $2", "CI deploy key", "2026-11-10"):
        print(row["id"], row["name"])
```

```
deploy Deploy role
build Build server
```

Status: early prototype, version 0.1.0. Pure Python, no dependencies, Python 3.9 or newer.
[pandas](https://pandas.pydata.org) is optional.

## Install

```sh
pip install git+https://github.com/ambitdb/ambitdb-python
pip install "ambitdb[pandas] @ git+https://github.com/ambitdb/ambitdb-python"   # with pandas
```

## Start a server

The client talks to a running AmbitDB server over TCP, in AmbitDB's wire protocol (version 1.1,
[PROTOCOL.md](https://github.com/ambitdb/ambitdb/blob/main/docs/PROTOCOL.md)):

```sh
ambitdb serve company.ambit --listen             # one database on 127.0.0.1:7744
ambitdb serve data/ --listen --rules rules.toml  # every NAME.ambit in data/, as database NAME
```

See [SERVER.md](https://github.com/ambitdb/ambitdb/blob/main/docs/SERVER.md) for users, tokens and TLS.

## Connect

```python
db = ambitdb.connect()  # 127.0.0.1:7744, its only database
db = ambitdb.connect("ambitdb://localhost:7744/acme")  # the database "acme"
db = ambitdb.connect(host="ambit.internal", database="acme", token=token, tls=True, ca_file="cert.pem")
db = ambitdb.connect("ambitdb://ambit.internal/acme?tls=true&ca_file=cert.pem", token=token)
```

| Setting | Default | Meaning |
|---|---|---|
| `host`, `port` | `127.0.0.1`, `7744` | Where the server listens. |
| `database` | the only one | The database to open. A server with several needs a name. |
| `token` | `$AMBITDB_TOKEN` | The token from `ambitdb user add`, for servers started with `--users`. |
| `tls` | `False` | Use TLS. Required by servers started with `--tls-cert`. |
| `ca_file` | system certificates | A PEM certificate to trust, such as `cert.pem` from `ambitdb tls self-signed`. |
| `verify_hostname` | `True` | Check that the certificate names the host. |
| `timeout` | `30` | Seconds for connecting and logging in. Queries may run as long as they need. |

`tls`, `ca_file` and `verify_hostname` can also go in the URL. Keep the token out of URLs: pass
it as `token`, or set `AMBITDB_TOKEN`.

After connecting, `db.database`, `db.user`, `db.things`, `db.connections`, `db.rules` and
`db.server` describe the session.

## Ask

`query` runs any query in AmbitDB's query language and returns the whole answer:

```python
r = db.query("top identities limit 5")
r.columns  # [Column(name='id', kind='text'), ..., Column(name='reach', kind='int'), ...]
r.note  # '11 identities ranked by reach'
r.server_ms  # 0.4
len(r)  # 5
r[0]["reach"]  # 4
r[0].as_dict()  # {'id': 'key', 'name': 'CI deploy key', 'type': 'key', 'reach': 4, 'longest path': 3}
r.column("name")  # ['CI deploy key', 'Deploy role', ...]
r.to_dicts()  # a list of dicts
r.to_pandas()  # a DataFrame; int columns are Int64, dates are datetime64
```

Rows are tuples that can also be read by column name. Text comes back as `str`, int as `int`,
date as `datetime.date`, and an empty value as `None`.

**Parameters.** Write `$1`, `$2`, ... where a name, day or number goes, and pass the values after
the query. Never paste user input into the query text:

```python
db.query("paths from $1 to $2 at $3", "O'Brien laptop", "Customer database", date(2026, 11, 10))
```

The server puts each value in quotes, so a value is always read as a name or a day, never as part
of the query. Values can be `str`, `int`, `datetime.date` or `datetime.datetime` (the date part).

**Large answers.** `stream` returns rows as they arrive, so `pairs` on millions of rows does not
have to fit in memory:

```python
with db.stream("pairs") as rows:
    for row in rows:
        write(row)
print(rows.row_count, rows.note)
```

Read a stream to the end, or leave the `with` block, before the next query. If you forget, the
next query reads and drops the rest first.

**Other calls.**

```python
db.databases()  # [{'name': 'acme', 'things': 11, 'connections': 10, 'current': 'yes'}, ...]
db.execute("reload")  # 'reloaded acme: 11 things, 10 connections'
db.ping()  # raises if the connection no longer works
db.notices  # messages from the server, such as "acme was reloaded"
db.close()  # or use `with ambitdb.connect(...) as db:`
```

One connection is one session with one database. Do not share a connection between threads: open
one per thread.

## Errors

Every error has a `code` from the server ([PROTOCOL.md section 7](https://github.com/ambitdb/ambitdb/blob/main/docs/PROTOCOL.md#7-errors)):

| Exception | Codes | Connection after it |
|---|---|---|
| `QueryError` | `syntax`, `invalid` | open |
| `NotFoundError` | `not_found` | open (closed if it answers the login) |
| `AuthError` | `auth` | closed |
| `ProtocolError` | `protocol`, `too_large`, `version` | closed |
| `InternalError` | `internal`, and any code this client does not know | open if possible |
| `ConnectionClosed` | the server cannot be reached, TLS failed, or the connection is closed | closed |

All of them are `AmbitError`.

```python
try:
    db.query("reach from $1", name)
except ambitdb.NotFoundError:
    print(f"no thing named {name}")
```

## Develop

```sh
uv run --group dev pytest
```

`tests/test_wire.py` checks the bytes against the examples in PROTOCOL.md. `tests/test_server.py`
runs against a real server and needs the `ambitdb` binary on `PATH`, or `AMBITDB_BIN=/path/to/ambitdb`;
without it, those tests are skipped.

## License

[Apache-2.0](LICENSE)
