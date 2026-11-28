"""HTTP boundaries between the Siemens agent and data center."""

from contextlib import closing
from http.client import HTTPConnection
from typing import NamedTuple


class Response(NamedTuple):
    status: int
    reason: str
    headers: list[tuple[str, str]]
    body: bytes


def handle_agent_request(
    method: str,
    target: str,
    headers: dict[str, str],
    body: bytes,
    *,
    datacenter: tuple[str, int],
    timeout: float,
) -> Response:
    """Receive the agent's request with its original target and payload."""
    return send_to_datacenter(method, target, headers, body, datacenter=datacenter, timeout=timeout)


def send_to_datacenter(
    method: str,
    target: str,
    headers: dict[str, str],
    body: bytes,
    *,
    datacenter: tuple[str, int],
    timeout: float,
) -> Response:
    """Send the request to the controller and return its complete response."""
    with closing(HTTPConnection(*datacenter, timeout=timeout)) as connection:
        connection.request(method, target, body or None, headers)
        response = connection.getresponse()
        return Response(response.status, response.reason, response.getheaders(), response.read())
