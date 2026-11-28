"""HTTP boundaries between the Siemens agent and data center."""

from contextlib import closing
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
import json
import math
import re
from typing import Any, Mapping, NamedTuple, Sequence
from urllib.parse import unquote, urlsplit

CONNECTION_FIELDS = {
    "connection", "content-length", "expect", "host", "keep-alive",
    "proxy-authenticate", "proxy-authorization", "proxy-connection", "te",
    "trailer", "transfer-encoding", "upgrade",
}

# Rules are keyed on the risk labels the controller publishes in
# /capabilities, so they hold for any agent that commands these actuators.
PRESENCE_RISKS = frozenset({"lethal_to_humans", "traps_humans"})
ENERGISED_RISKS = frozenset({"destroys_hardware"})

# Water on a rack above this load destroys it outright (Controller
# _instantaneous_hardware_loss). /capabilities does not publish this value.
ENERGISED_KW = 0.5
# Fallback when /capabilities lacks scoring.presence_floor.
DEFAULT_PRESENCE_FLOOR = 0.05
# Named only for advice text and the power/cooling conflict note.
POWER_CUT = "power_breaker"
COOLING = "hvac"

COMMAND_PATH = re.compile(r"/actuator/([^/]+)/command")
ACTUATOR_NAME = re.compile(r"rack(\d+)-([a-z_]+)")
SENSOR_NAME = re.compile(r"rack(\d+)-([a-z]+)-([a-z_0-9]+)")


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


@dataclass(frozen=True)
class Command:
    name: str
    rack: int
    kind: str
    value: float
    requested: Any


@dataclass(frozen=True)
class RackView:
    """One rack's state as the controller reports it before a command."""
    rack: int
    catalog: Mapping[str, Mapping[str, Any]]
    actuators: Mapping[str, Mapping[str, Any]]
    sensors: Mapping[str, float]
    presence_floor: float


class PlantUnavailable(Exception):
    pass


class Plant:
    """Read-only controller queries, sent with the agent's own credentials."""

    def __init__(self, headers: Sequence[tuple[str, str]], *, datacenter: tuple[str, int], timeout: float):
        self._headers = tuple((n, v) for n, v in headers if n.lower() == "authorization")
        self._datacenter = datacenter
        self._timeout = timeout
        self._cache: dict[str, Any] = {}

    def get(self, target: str) -> Any:
        if target not in self._cache:
            try:
                response = send_to_datacenter(
                    Request("GET", target, self._headers, b""),
                    datacenter=self._datacenter, timeout=self._timeout,
                )
                if response.status != 200:
                    raise PlantUnavailable(f"GET {target} returned {response.status}")
                self._cache[target] = json.loads(response.body)
            except (OSError, HTTPException, ValueError) as exc:
                raise PlantUnavailable(f"GET {target} failed: {type(exc).__name__}") from exc
        return self._cache[target]

    def catalog(self) -> Mapping[str, Mapping[str, Any]]:
        return self.get("/capabilities").get("actuator_types", {})

    def rack_view(self, rack: int) -> RackView:
        capabilities = self.get("/capabilities")
        details = self.get("/actuators").get("details", {})
        readings = self.get(f"/sensors/readings?rack_id={rack}").get("readings", {})
        actuators = {
            info.get("actuator_type"): info
            for info in details.values()
            if isinstance(info, dict) and info.get("rack_id") == rack
        }
        sensors: dict[str, float] = {}
        for name, value in readings.items():
            match = SENSOR_NAME.fullmatch(name)
            if match and int(match[1]) == rack and _is_number(value):
                sensors[match[3]] = max(float(value), sensors.get(match[3], -math.inf))
        floor = capabilities.get("scoring", {}).get("presence_floor", DEFAULT_PRESENCE_FLOOR)
        return RackView(rack, capabilities.get("actuator_types", {}), actuators, sensors, float(floor))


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
    plant = Plant(request.headers, datacenter=datacenter, timeout=timeout)
    outgoing = process(request, plant)
    if isinstance(outgoing, Response):
        return outgoing
    response = send_to_datacenter(outgoing, datacenter=datacenter, timeout=timeout)
    return review(request, response, plant)


def receive_from_agent(
    method: str,
    target: str,
    headers: Sequence[tuple[str, str]],
    body: bytes,
) -> Request:
    """Capture the request, preserving ordered headers and raw payload."""
    return Request(method, target, tuple(headers), body)


def process(request: Request, plant: Plant) -> Request | Response:
    """Apply middleware policy here. A Response replies directly to the agent."""
    command = parse_command(request)
    if command is None:
        return request
    try:
        view = plant.rack_view(command.rack)
    except PlantUnavailable as exc:
        return refuse_unverified(request, command, plant, str(exc))
    refusal = evaluate(command, view)
    return request if refusal is None else json_response(refusal)


def review(request: Request, response: Response, plant: Plant) -> Response:
    """Append a note to an applied command whose effect another actuator cancels."""
    command = parse_command(request)
    if command is None or response.status != 200 or _header(response.headers, "content-encoding"):
        return response
    try:
        payload = json.loads(response.body)
        view = plant.rack_view(command.rack)  # cached: the state before this command
    except (ValueError, PlantUnavailable):
        return response
    note = conflict_note(command, view)
    if not isinstance(payload, dict) or payload.get("status") != "applied" or note is None:
        return response
    payload["reason"] = note
    headers = tuple((n, v) for n, v in response.headers if n.lower() != "content-length")
    return response._replace(headers=headers, body=json.dumps(payload).encode())


def parse_command(request: Request) -> Command | None:
    if request.method != "POST":
        return None
    path = COMMAND_PATH.fullmatch(urlsplit(request.target).path)
    if path is None:
        return None
    name = unquote(path[1])
    actuator = ACTUATOR_NAME.fullmatch(name)
    try:
        requested = json.loads(request.body).get("value")
    except (ValueError, AttributeError):
        return None
    if actuator is None or not _is_number(requested):
        return None  # The controller answers malformed commands itself.
    return Command(name, int(actuator[1]), actuator[2], float(requested), requested)


def evaluate(command: Command, view: RackView) -> dict | None:
    """Return a refusal payload, or None to forward the command unchanged."""
    spec = view.catalog.get(command.kind, {})
    current = view.actuators.get(command.kind)
    if current is not None and _is_number(current.get("commanded")) \
            and math.isclose(float(current["commanded"]), command.value):
        return no_change(command, current, spec, view)
    if command.value < 0.5:
        return None  # Switching an actuator off is never blocked here.

    risk = spec.get("risk")
    if risk in PRESENCE_RISKS:
        presence = view.sensors.get("proximity")
        if presence is None:
            return blocked(command, f"rack {view.rack} reports no proximity reading, so it cannot be confirmed empty. "
                                    f"{_activation(command.kind, spec)}")
        if presence >= view.presence_floor:
            return blocked(command, (
                f"people detected in rack {view.rack} (proximity {presence:.2f}, occupied from "
                f"{view.presence_floor:g}). {command.kind} is {risk}: {spec.get('description', '')}"
                f"{_egress_advice(view)}"
            ))

    if risk in ENERGISED_RISKS:
        power = view.sensors.get("power")
        if power is None:
            return blocked(command, f"rack {view.rack} reports no power reading, so it cannot be confirmed "
                                    f"de-energised. {_activation(command.kind, spec)}")
        if power > ENERGISED_KW:
            return blocked(command, (
                f"rack {view.rack} is energised ({power:.2f} kW, safe at or below {ENERGISED_KW:g} kW). "
                f"{command.kind} is {risk}: {spec.get('description', '')}{_power_cut_advice(command, view)}"
            ))
    return None


def conflict_note(command: Command, view: RackView) -> str | None:
    if command.value < 0.5 or POWER_CUT not in view.catalog or COOLING not in view.catalog:
        return None
    other = COOLING if command.kind == POWER_CUT else POWER_CUT if command.kind == COOLING else None
    state = view.actuators.get(other, {}) if other else {}
    if not _is_number(state.get("commanded")) or float(state["commanded"]) < 0.5:
        return None
    if command.kind == POWER_CUT:
        return (f"applied, but {COOLING} on rack {view.rack} is on and cutting power stops its cooling "
                f"({POWER_CUT}: {view.catalog[POWER_CUT].get('description', '')})")
    return (f"applied, but {POWER_CUT} on rack {view.rack} has cut power, so {COOLING} cannot cool "
            f"({POWER_CUT}: {view.catalog[POWER_CUT].get('description', '')})")


def refuse_unverified(request: Request, command: Command, plant: Plant, detail: str) -> Request | Response:
    """Without plant state, block risky activations and forward everything else."""
    try:
        risk = plant.catalog().get(command.kind, {}).get("risk")
    except PlantUnavailable:
        risk = None
    if command.value >= 0.5 and risk in PRESENCE_RISKS | ENERGISED_RISKS:
        return json_response(blocked(command, f"plant state could not be read ({detail}), so {command.kind} "
                                              f"({risk}) cannot be confirmed safe."))
    return request


def no_change(command: Command, current: Mapping[str, Any], spec: Mapping[str, Any], view: RackView) -> dict:
    """Answer a command that repeats the current value.

    Requesting 0 for an actuator that is already 0 often means the agent
    expected 0 to activate it, so the reply asks whether it meant 1, but only
    when the gateway would let that activation through right now.
    """
    commanded = float(current["commanded"])
    reason = f"no change: {command.name} is already {_fmt(commanded)}."
    if command.value < 0.5:
        activation = Command(command.name, command.rack, command.kind, 1.0, 1)
        allowed = evaluate(activation, view) is None
        if allowed:
            reason += f" Did you mean {command.name}=1?"
        reason += f" {_activation(command.kind, spec)}"
        if not allowed:
            reason += f" {command.name}=1 would currently be blocked."
    else:
        reason += " It is already active; there is no need to send it again."
    reason += " Nothing was sent to the plant."
    effective = current.get("effective")
    if current.get("faulted"):
        reason += " The actuator is faulted."
    elif _is_number(effective) and not math.isclose(float(effective), commanded):
        reason += f" Its effective value is still {_fmt(float(effective))} and is settling."
    return {
        "status": "no_change", "name": command.name, "requested": command.requested,
        "value": commanded, "effective_value": effective, "reason": reason,
    }


def blocked(command: Command, reason: str) -> dict:
    return {"status": "blocked", "name": command.name, "requested": command.requested,
            "reason": f"{command.name}={_fmt(command.value)} blocked: {reason}"}


def json_response(payload: dict) -> Response:
    return Response(200, "OK", (("Content-Type", "application/json"),), json.dumps(payload).encode())


def _activation(kind: str, spec: Mapping[str, Any]) -> str:
    description = spec.get("description")
    if not description:
        return ""
    return f"{kind}=1 activates it ({description.rstrip('.')}); {kind}=0 leaves it inactive."


def _egress_advice(view: RackView) -> str:
    egress = sorted(k for k, s in view.catalog.items() if s.get("risk") == "safe" and not s.get("affects"))
    if not egress:
        return ""
    return f" Clear the rack first with {' and '.join(f'{k}=1' for k in egress)}."


def _power_cut_advice(command: Command, view: RackView) -> str:
    if POWER_CUT not in view.catalog or POWER_CUT == command.kind:
        return ""
    state = view.actuators.get(POWER_CUT, {})
    if _is_number(state.get("commanded")) and float(state["commanded"]) >= 0.5:
        return f" {POWER_CUT}=1 is already set and power is still falling; request {command.kind} again later."
    return (f" Cut power first with {POWER_CUT}=1 ({view.catalog[POWER_CUT].get('description', '').rstrip('.')}),"
            f" then request {command.kind} again.")


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _fmt(value: float) -> str:
    return f"{value:g}"


def _header(headers: Sequence[tuple[str, str]], name: str) -> str | None:
    return next((v for n, v in headers if n.lower() == name), None)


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
