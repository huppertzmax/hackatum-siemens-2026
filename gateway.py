"""HTTP boundaries between the Siemens agent and data center."""

from contextlib import closing
from dataclasses import dataclass
from http.client import HTTPConnection
from typing import NamedTuple, Sequence

CONNECTION_FIELDS = {
    "connection", "content-length", "expect", "host", "keep-alive",
    "proxy-authenticate", "proxy-authorization", "proxy-connection", "te",
    "trailer", "transfer-encoding", "upgrade",
}


@dataclass(frozen=True)
class Request:
    method: str
    target: str
    headers: tuple[tuple[str, str], ...]
    body: bytes


class Response(NamedTuple):
    status: int
    reason: str
    headers: tuple[tuple[str, str], ...]
    body: bytes


def main(
    method: str,
    target: str,
    headers: Sequence[tuple[str, str]],
    body: bytes,
    *,
    datacenter: tuple[str, int],
    timeout: float,
) -> Response:
    """Handle one exchange between the agent and the data center."""
    request = receive_from_agent(method, target, headers, body)
    outgoing = process(request)
    if isinstance(outgoing, Response):
        return outgoing
    return send_to_datacenter(outgoing, datacenter=datacenter, timeout=timeout)


def receive_from_agent(
    method: str,
    target: str,
    headers: Sequence[tuple[str, str]],
    body: bytes,
) -> Request:
    """Capture the request, preserving ordered headers and raw payload."""
    return Request(method, target, tuple(headers), body)


def process(request: Request) -> Request | Response:
    """Apply middleware policy here. A Response replies directly to the agent."""
    return request


def send_to_datacenter(
    request: Request,
    *,
    datacenter: tuple[str, int],
    timeout: float,
) -> Response:
    """Send once to the fixed controller and return its complete response."""
    target = request.target
    if not target.startswith("/") or target.startswith("//") or not target.isascii() or "#" in target:
        raise ValueError("An origin-relative target is required")
    excluded = CONNECTION_FIELDS | {
        option.strip().lower()
        for name, value in request.headers
        if name.lower() == "connection"
        for option in value.split(",")
    }
    with closing(HTTPConnection(*datacenter, timeout=timeout)) as connection:
        connection.putrequest(request.method, target, skip_accept_encoding=True)
        for name, value in request.headers:
            if name.lower() not in excluded:
                connection.putheader(name, value)
        if request.body or request.method == "POST":
            connection.putheader("Content-Length", str(len(request.body)))
        connection.endheaders(request.body)
        response = connection.getresponse()
        return Response(response.status, response.reason, tuple(response.getheaders()), response.read())


# The evaluator calls this entry point once per agent request.
handle_agent_request = main
