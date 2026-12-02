"""Errors. Every error from the server has a stable `code` (PROTOCOL.md section 7)."""

from __future__ import annotations


class AmbitError(Exception):
    """Base class. `code` is the server's error code, or a client-side one such as `connection`."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message

    def __str__(self) -> str:
        return self.message


class QueryError(AmbitError):
    """The query could not be parsed (`syntax`) or could not run (`invalid`). The connection stays open."""


class NotFoundError(AmbitError):
    """A named thing, rule or database does not exist (`not_found`)."""


class AuthError(AmbitError):
    """TLS is required, the token is wrong, or the user may not open the database (`auth`)."""


class ProtocolError(AmbitError):
    """The two sides did not understand each other (`protocol`, `too_large`, `version`)."""


class InternalError(AmbitError):
    """A bug or an I/O failure in the server (`internal`, and any code this driver does not know)."""


class ConnectionClosed(AmbitError):
    """The connection is closed, or the server closed it."""


_BY_CODE = {
    "syntax": QueryError,
    "invalid": QueryError,
    "not_found": NotFoundError,
    "auth": AuthError,
    "protocol": ProtocolError,
    "too_large": ProtocolError,
    "version": ProtocolError,
    "internal": InternalError,
}

# After these codes the server closes the connection (section 7).
CLOSES = {"too_large", "protocol", "version", "auth"}


def from_server(code: str, message: str) -> AmbitError:
    return _BY_CODE.get(code, InternalError)(code, message)
