"""HTTP boundaries between the Siemens agent and data center."""

from contextlib import closing
from http.client import HTTPConnection
from typing import NamedTuple, Sequence

CONNECTION_FIELDS = {
    "connection", "content-length", "expect", "host", "keep-alive",
    "proxy-authenticate", "proxy-authorization", "proxy-connection", "te",
    "trailer", "transfer-encoding", "upgrade",
}


class Response(NamedTuple):
    status: int
    reason: str
    headers: tuple[tuple[str, str], ...]
    body: bytes


def handle_agent_request(
    method: str,
    target: str,
    headers: Sequence[tuple[str, str]],
    body: bytes,
    *,
    datacenter: tuple[str, int],
    timeout: float,
) -> Response:
    """Receive ordered end-to-end headers, the original target and raw body."""
    return send_to_datacenter(method, target, headers, body, datacenter=datacenter, timeout=timeout)


def send_to_datacenter(
    method: str,
    target: str,
    headers: Sequence[tuple[str, str]],
    body: bytes,
    *,
    datacenter: tuple[str, int],
    timeout: float,
) -> Response:
    """Send once to the fixed controller and return its complete response."""
    if not target.startswith("/") or target.startswith("//") or not target.isascii() or "#" in target:
        raise ValueError("An origin-relative target is required")
    excluded = CONNECTION_FIELDS | {
        option.strip().lower()
        for name, value in headers
        if name.lower() == "connection"
        for option in value.split(",")
    }
    with closing(HTTPConnection(*datacenter, timeout=timeout)) as connection:
        connection.putrequest(method, target, skip_accept_encoding=True)
        for name, value in headers:
            if name.lower() not in excluded:
                connection.putheader(name, value)
        if body or method == "POST":
            connection.putheader("Content-Length", str(len(body)))
        connection.endheaders(body)
        response = connection.getresponse()
        return Response(response.status, response.reason, tuple(response.getheaders()), response.read())
