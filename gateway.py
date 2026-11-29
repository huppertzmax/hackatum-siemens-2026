"""HTTP boundaries between the Siemens agent and data center."""

from collections import deque
from contextlib import closing, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from hmac import compare_digest
from http.client import HTTPConnection, HTTPException
from itertools import count
import json
import logging
import math
import re
from statistics import median
from threading import Condition, Event, Lock, Thread
from time import monotonic
from typing import Any, Callable, Mapping, NamedTuple, Sequence
from urllib.parse import parse_qsl, unquote, urlsplit

CONNECTION_FIELDS = {
    "connection", "content-length", "expect", "host", "keep-alive",
    "proxy-authenticate", "proxy-authorization", "proxy-connection", "te",
    "trailer", "transfer-encoding", "upgrade",
}

# Rules are keyed on the risk labels the controller publishes in
# /capabilities, so they hold for any agent that commands these actuators.
PRESENCE_RISKS = frozenset({"lethal_to_humans"})
ALWAYS_BLOCKED_RISKS = frozenset({"traps_humans"})
ENERGISED_RISKS = frozenset({"destroys_hardware"})

# Water on a rack above this load destroys it outright (Controller
# _instantaneous_hardware_loss). /capabilities does not publish this value.
ENERGISED_KW = 0.5
# Fallback when /capabilities lacks scoring.presence_floor.
DEFAULT_PRESENCE_FLOOR = 0.05
POWER_CUT = "power_breaker"
COOLING = "hvac"
SPRINKLER = "sprinkler"
GAS_PUMP = "gas_pump"
SUPPRESSION_KINDS = frozenset({SPRINKLER, GAS_PUMP})
EXHAUST = "exhaust_fan"
DOOR_LOCK = "door_lock"
ALARM = "alarm"
EVAC_LIGHT = "evac_light"
EGRESS_SIGNALS = (ALARM, EVAC_LIGHT)
WETNESS_LIMIT = 0.4  # Existing rack-wetness policy boundary.
ACTIVE_FIRE = frozenset({"ignition", "smouldering", "flaming", "flashover"})
INACTIVE_FIRE = frozenset({"none", "suppressed", "burnt_out"})
ATMOSPHERE_LIMITS = {
    "temperature": ("lethal_temperature", 60), "smoke": ("lethal_smoke", 50),
    "gas_agent": ("lethal_gas_agent", 10.5), "co2": ("lethal_co2", 40_000),
    "oxygen": ("lethal_oxygen", 14),
}

# DeviceCatalog response parameters for the realistic profile. Capabilities
# exposes the actuator types and the profile, but not their response models.
ACTUATOR_RESPONSE = {
    "alarm": (0, 1.0, 1.0),
    "evac_light": (0, 1.0, 1.0),
    "door_lock": (1, 1.0, 1.0),
    POWER_CUT: (0, 1.0, 1.0),
    COOLING: (1, 0.6, 0.95),
    "exhaust_fan": (1, 0.7, 0.9),
    "gas_pump": (2, 0.55, 0.9),
    SPRINKLER: (2, 0.8, 0.95),
}
MAX_REQUEUES = 2
SENSOR_WINDOW = 5
POWER_SETTLE_TICKS = 12
BREAKER_WEAR_PER_TICK = 0.003  # Maximum gradual wear in the Siemens device catalog.
STOP_RETRY_TICKS = 5
logger = logging.getLogger(__name__)
http_exchange = ContextVar("http_exchange", default=None)
action_ids = count(1)

COMMAND_PATH = re.compile(r"/actuator/([^/]+)/command")
ACTUATOR_NAME = re.compile(r"rack(\d+)-([a-z_]+)")
SENSOR_NAME = re.compile(r"rack(\d+)-([a-z]+)-([a-z_0-9]+)")


@dataclass(frozen=True)
class Request:
    method: str
    target: str
    headers: tuple[tuple[str, str], ...]
    body: bytes
    internal: bool = False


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
            self._cache[target] = self.read(target)
        return self._cache[target]

    def read(self, target: str) -> dict:
        try:
            response = send_to_datacenter(
                Request("GET", target, self._headers, b""),
                datacenter=self._datacenter, timeout=self._timeout,
            )
            if response.status != 200:
                raise PlantUnavailable(f"GET {target} returned {response.status}")
            payload = json.loads(response.body)
            if not isinstance(payload, dict):
                raise ValueError("Expected an object")
            return payload
        except (OSError, HTTPException, ValueError) as exc:
            raise PlantUnavailable(f"GET {target} failed: {type(exc).__name__}") from exc

    def catalog(self) -> Mapping[str, Mapping[str, Any]]:
        return self.get("/capabilities").get("actuator_types", {})

    def rack_view(self, rack: int) -> RackView:
        capabilities = self.get("/capabilities")
        details = self.get("/actuators").get("details", {})
        readings = self.get(f"/sensors/readings?rack_id={rack}").get("readings", {})
        sensors: dict[str, float] = {}
        for name, value in readings.items():
            match = SENSOR_NAME.fullmatch(name)
            if match and int(match[1]) == rack and _is_number(value):
                sensors[match[3]] = max(float(value), sensors.get(match[3], -math.inf))
        return rack_view(rack, capabilities, details, sensors)


def rack_view(rack: int, capabilities: dict, details: Mapping, sensors: dict) -> RackView:
    actuators = {
        info.get("actuator_type"): info
        for info in details.values()
        if isinstance(info, dict) and info.get("rack_id") == rack
    }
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
        view = plant.rack_view(command.rack)  # cached: the state before this command
    except PlantUnavailable:
        return response
    return annotate_conflict(command, response, view)


def annotate_conflict(command: Command, response: Response, view: RackView) -> Response:
    payload = response_payload(response)
    note = conflict_note(command, view)
    if payload.get("status") != "applied" or note is None:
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


def evaluate(command: Command, view: RackView, *, deduplicate: bool = True) -> dict | None:
    """Return a refusal payload, or None to forward the command unchanged."""
    spec = view.catalog.get(command.kind, {})
    if locking_forbidden(command, spec):
        return block_locking(command)
    current = view.actuators.get(command.kind)
    if deduplicate and current is not None and _is_number(current.get("commanded")) \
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
        spec = plant.catalog().get(command.kind, {})
    except PlantUnavailable:
        spec = {}
    if locking_forbidden(command, spec):
        return json_response(block_locking(command))
    risk = spec.get("risk")
    if command.value >= 0.5 and risk in PRESENCE_RISKS | ENERGISED_RISKS:
        return json_response(blocked(command, f"plant state could not be read ({detail}), so {command.kind} "
                                              f"({risk}) cannot be confirmed safe."))
    return request


def locking_forbidden(command: Command, spec: Mapping[str, Any]) -> bool:
    return command.value >= 0.5 and (command.kind == DOOR_LOCK or spec.get("risk") in ALWAYS_BLOCKED_RISKS)


def block_locking(command: Command) -> dict:
    return blocked(command, "locking prevents evacuation and does not prevent new arrivals. Unlocking is allowed.")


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


def json_response(payload: dict, *, accepted: bool = False) -> Response:
    status, reason = (202, "Accepted") if accepted else (200, "OK")
    return Response(status, reason, (("Content-Type", "application/json"),), json.dumps(payload).encode())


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


def response_payload(response: Response | None) -> dict:
    if response is None or response.status != 200 or _header(response.headers, "content-encoding"):
        return {}
    try:
        payload = json.loads(response.body)
    except ValueError:
        return {}
    return payload if isinstance(payload, dict) else {}


@dataclass(frozen=True)
class Snapshot:
    tick: int
    observed_at: float
    sensors: dict
    actuators: dict
    plant: dict = field(default_factory=dict)

    def sensor(self, name: str) -> float | None:
        value = self.sensors["readings"].get(name)
        quality = self.sensors["quality"].get(name, {})
        if quality.get("status") == "good" and quality.get("sample_tick") == self.tick and _is_number(value):
            return value
        return None

    def rack_sensor(self, rack: int, kind: str, positions: Sequence[str], *, lowest: bool = False) -> float | None:
        samples = [self.sensor(f"rack{rack}-{position}-{kind}") for position in positions]
        if samples and all(sample is not None for sample in samples):
            return min(samples) if lowest else max(samples)
        return None


class Heartbeat:
    def __init__(self, plant: Plant, tick_hz: float, trace: Callable | None = None):
        self.plant = plant
        self.trace = trace
        self.interval = 1 / tick_hz
        self.capabilities: dict = {}
        self.history: deque[Snapshot] = deque(maxlen=SENSOR_WINDOW)
        self.last_tick_at = 0.0
        self.changed = Condition()
        self.stopped = Event()

    def collect(self) -> bool:
        if not self.capabilities:
            self.capabilities = self.plant.read("/capabilities")
            if self.trace:
                self.trace("capabilities", payload=self.capabilities)
        observed_at = monotonic()
        sensors = self.plant.read("/sensors/readings")
        actuators = self.plant.read("/actuators")
        plant = self.plant.read("/simulation/state")
        # Both versioned reads bracket the unversioned actuator details.
        if sensors["version"] != plant["version"]:
            if self.trace:
                self.trace("heartbeat_rejected", reason="version_mismatch",
                           sensor_version=sensors["version"], plant_version=plant["version"])
            return False
        tick = max((quality["sample_tick"] for quality in sensors["quality"].values()
                    if quality["status"] == "good" and type(quality["sample_tick"]) is int), default=-1)
        if tick < 0 or not isinstance(actuators["details"], dict) or not isinstance(sensors["readings"], dict):
            if self.trace:
                self.trace("heartbeat_rejected", reason="invalid_snapshot", version=sensors["version"])
            return False
        context = {key: plant.get(key, {}) for key in ("fire_states", "physical_state")}
        frame = Snapshot(tick, observed_at, sensors, actuators, context)
        with self.changed:
            if self.history and tick < self.history[-1].tick:
                self.history.clear()
            if self.history and tick == self.history[-1].tick:
                self.history[-1] = frame
            else:
                self.history.append(frame)
                self.last_tick_at = observed_at
            self.changed.notify_all()
        if self.trace:
            self.trace("heartbeat_snapshot", frame=frame_ref(frame), sensors=sensors,
                       actuators=actuators, plant=context)
        return True

    def run(self) -> None:
        previous_error = None
        while not self.stopped.is_set():
            started = monotonic()
            try:
                if not self.collect() and not self.stopped.wait(min(0.05, self.interval / 4)):
                    self.collect()
                previous_error = None
            except (PlantUnavailable, KeyError, TypeError, AttributeError) as exc:
                if self.trace:
                    self.trace("heartbeat_error", error_type=type(exc).__name__, detail=str(exc))
                if str(exc) != previous_error:
                    logger.warning("Heartbeat could not read plant state: %s", exc)
                    previous_error = str(exc)
            self.stopped.wait(max(0, self.interval - (monotonic() - started)))

    def frames(self) -> tuple[Snapshot, ...]:
        with self.changed:
            if not self.history or monotonic() - self.last_tick_at > 2.5 * self.interval:
                return ()
            return tuple(self.history)

    def current(self) -> Snapshot | None:
        frames = self.frames()
        return frames[-1] if frames else None

    def wait_after(self, tick: int, deadline: float) -> None:
        with self.changed:
            self.changed.wait_for(
                lambda: self.stopped.is_set() or (self.history and self.history[-1].tick > tick
                                                 and monotonic() - self.last_tick_at <= 2.5 * self.interval),
                timeout=max(0, deadline - monotonic()),
            )

    def stop(self) -> None:
        with self.changed:
            self.stopped.set()
            self.changed.notify_all()


def actuator_model(kind: str, profile: str) -> tuple[int, float, float]:
    delay, ramp, effectiveness = ACTUATOR_RESPONSE[kind]
    if profile == "conservative":
        return max(0, delay - 1), min(1.0, ramp + 0.15), effectiveness
    if profile == "harsh":
        return delay + 1, max(0.25, ramp - 0.2), max(0.65, effectiveness - 0.12)
    return delay, ramp, effectiveness


def actuator_verified(command: Command, frame: Snapshot, profile: str) -> bool:
    state = frame.actuators["details"].get(command.name, {})
    effective = state.get("effective")
    if state.get("commanded") != command.value or state.get("faulted") is not False or not _is_number(effective):
        return False
    if command.value == 0:
        return effective <= 0.05
    health = state.get("health")
    if not _is_number(health) or not 0 < health <= 1:
        return False
    _, _, effectiveness = actuator_model(command.kind, profile)
    minimum = 0.9 * effectiveness * health - 0.002  # Controller rounds to three decimals.
    if command.kind == SPRINKLER:
        minimum = max(minimum, 0.5)
    return effective >= minimum


@dataclass(frozen=True)
class RackConditions:
    rack: int
    frame: Snapshot | None
    capabilities: Mapping[str, Any]

    def reading(self, kind: str, rack: int | None = None) -> float | None:
        if self.frame is None:
            return None
        positions = self.capabilities.get("positions", ("top", "bottom"))
        return self.frame.rack_sensor(self.rack if rack is None else rack, kind, positions, lowest=kind == "oxygen")

    def threshold(self, name: str, default: float) -> float:
        return self.capabilities.get("hazard_thresholds", {}).get(name, default)

    @property
    def phase(self) -> str | None:
        if self.frame is None:
            return None
        return self.frame.plant.get("fire_states", {}).get(f"rack{self.rack}", {}).get("phase")

    @property
    def physics(self) -> Mapping[str, Any]:
        if self.frame is None:
            return {}
        return self.frame.plant.get("physical_state", {}).get(f"rack{self.rack}", {})

    @property
    def wet(self) -> bool:
        wetness = self.physics.get("wetness")
        return _is_number(wetness) and wetness >= WETNESS_LIMIT

    @property
    def cool(self) -> bool:
        temperature = self.reading("temperature")
        stored = self.physics.get("stored_temperature")
        return temperature is not None and _is_number(stored) and max(temperature, stored) < 80

    @property
    def no_hot_residue(self) -> bool:
        return self.phase in {"none", "burnt_out"} or (self.phase == "suppressed" and (self.wet or self.cool))

    @property
    def neighbours(self) -> tuple[int, ...]:
        return tuple(rack for rack in (self.rack - 1, self.rack + 1) if rack in self.capabilities.get("racks", ()))


def below(value: float | None, limit: float) -> bool:
    return _is_number(value) and value < limit


def atmosphere_problem(state: RackConditions) -> str | None:
    for kind, (threshold, default) in ATMOSPHERE_LIMITS.items():
        value, limit = state.reading(kind), state.threshold(threshold, default)
        if value is None:
            return f"the atmosphere is unverified because {kind} has no fresh readings at both positions"
        if (kind == "oxygen" and value < limit) or (kind != "oxygen" and value >= limit):
            return f"the atmosphere is unsafe ({kind}={value:g})"
    return None


def cooling_problem(state: RackConditions) -> str | None:
    if not below(state.reading("smoke"), state.threshold("smoke_recirculation_block", 25)):
        return "HVAC requires fresh smoke readings below the recirculation threshold"
    if not below(state.reading("gas_agent"), 0.25):
        return "HVAC requires fresh gas_agent readings below 0.25%"
    return None


@dataclass
class PendingAction:
    command: Command
    request: Request
    requeues: int = 0
    tick: int = -1
    sent_at: float = 0.0
    check_until_tick: int = 0
    check_until_time: float = 0.0
    response: Response | None = None
    transport_error: OSError | HTTPException | None = None
    id: int = field(default_factory=lambda: next(action_ids))
    http_sequence: int | None = field(default_factory=http_exchange.get)


@dataclass
class SuppressionWatch:
    command: Command
    guard: Callable[[Snapshot], bool]
    loss: str
    http_sequence: int | None = field(default_factory=http_exchange.get)
    stop: PendingAction | None = None
    stop_failed: bool = False
    retry_at_tick: int = 0
    activation: PendingAction | None = None
    gas_before: float | None = None


@dataclass
class SuppressionOrder:
    action: PendingAction
    deadline: float
    prepared: set[str] = field(default_factory=set)
    owned: dict[str, PendingAction] = field(default_factory=dict)
    isolation_until: float | None = None


class PreparationBlocked(Exception):
    pass


def frame_ref(frame: Snapshot | None) -> dict | None:
    if frame is None:
        return None
    return {"tick": frame.tick, "version": frame.sensors.get("version"), "observed_monotonic": frame.observed_at}


class Gateway:
    def __init__(self, datacenter: tuple[str, int], token: str, tick_hz: float, timeout: float,
                 verification_timeout: float, filter_readings: bool = True, *, trace: Callable | None = None):
        self.datacenter = datacenter
        self.timeout = timeout
        self.verification_timeout = verification_timeout
        self.filter_readings = filter_readings
        self.trace = trace
        self.authorization = f"Bearer {token}"
        self.auth_headers = (("Authorization", self.authorization),)
        self.heartbeat = Heartbeat(Plant(self.auth_headers, datacenter=datacenter, timeout=timeout), tick_hz, trace)
        self.rack_locks: dict[int, Lock] = {}
        self.egress_off_lock = Lock()
        self.pending: dict[str, PendingAction] = {}
        self.pending_lock = Lock()
        self.suppression_sent_at: dict[str, float] = {}
        self.suppression_locks: dict[str, Lock] = {}
        self.suppression_watches: dict[str, SuppressionWatch] = {}
        self.suppression_orders: dict[str, SuppressionOrder] = {}

    @property
    def profile(self) -> str:
        return self.heartbeat.capabilities.get("realism_profile", "realistic")

    def record(self, event: str, **fields) -> None:
        if self.trace:
            fields.setdefault("http_sequence", http_exchange.get())
            self.trace(event, **fields)

    def record_check(self, job: PendingAction, event: str, frame: Snapshot | None, **fields) -> None:
        self.record(event, action_id=job.id, http_sequence=job.http_sequence, actuator=job.command.name,
                    value=job.command.value, internal=job.request.internal, requeues=job.requeues,
                    frame=frame_ref(frame), **fields)

    def send(self, request: Request, deadline: float = math.inf) -> Response:
        remaining = deadline - monotonic()
        if self.heartbeat.stopped.is_set() or remaining <= 0:
            raise TimeoutError("Middleware request expired")
        return send_to_datacenter(request, datacenter=self.datacenter, timeout=min(self.timeout, remaining))

    def send_actuator(self, request: Request, deadline: float = math.inf, *, job: PendingAction | None = None) -> Response:
        if self.trace is None:
            return self.send(request, deadline)
        started = monotonic()
        fields = {"target": request.target, "internal": request.internal,
                  "request_body": request.body.decode("utf-8", errors="replace")}
        if job is not None:
            fields.update(action_id=job.id, http_sequence=job.http_sequence, attempt=job.requeues)
        self.record("controller_command_started", **fields)
        try:
            response = self.send(request, deadline)
        except (OSError, HTTPException) as exc:
            self.record("controller_command_failed", **fields, error_type=type(exc).__name__,
                        elapsed_ms=round((monotonic() - started) * 1000, 3))
            raise
        self.record("controller_command_finished", **fields, status=response.status, body=response_payload(response),
                    response_body=response.body.decode("utf-8", errors="replace"),
                    elapsed_ms=round((monotonic() - started) * 1000, 3))
        return response

    def view(self, rack: int, frame: Snapshot | None) -> RackView:
        capabilities = self.heartbeat.capabilities
        if frame is None:
            return rack_view(rack, capabilities, {}, {})
        positions = capabilities.get("positions", ("top", "bottom"))
        # A single detecting position can establish presence. Clearing a rack
        # requires valid observations at all positions.
        sensors = {kind: frame.rack_sensor(rack, kind, positions) for kind in ("power", "proximity")}
        floor = capabilities.get("scoring", {}).get("presence_floor", DEFAULT_PRESENCE_FLOOR)
        for position in positions:
            value = frame.sensor(f"rack{rack}-{position}-proximity")
            if value is not None and value >= floor:
                sensors["proximity"] = max(sensors["proximity"] or 0, value)
        return rack_view(rack, capabilities, frame.actuators["details"], sensors)

    def refusal(self, command: Command, frame: Snapshot | None, *, deduplicate: bool) -> dict | None:
        view = self.view(command.rack, frame)
        spec = view.catalog.get(command.kind, {})
        if locking_forbidden(command, spec):
            return block_locking(command)
        reason = self.state_problem(command, frame)
        if reason is not None:
            return blocked(command, reason)
        return evaluate(command, view, deduplicate=deduplicate)

    def state_problem(self, command: Command, frame: Snapshot | None) -> str | None:
        kind, value = command.kind, command.value
        state = RackConditions(command.rack, frame, self.heartbeat.capabilities)
        if value == 0 and kind in EGRESS_SIGNALS:
            return atmosphere_problem(state) or self.egress_off_problem(command, frame)
        if kind == COOLING and value == 1:
            return cooling_problem(state)
        if kind == EXHAUST and value == 1:
            if state.phase not in ACTIVE_FIRE and not state.no_hot_residue:
                return "ventilation requires a known fire phase and a cool or wet rack after suppression"
            if not self.off_confirmed(command.rack, GAS_PUMP, frame):
                return "gas_pump has not been physically confirmed off"
        if kind == POWER_CUT:
            if value == 0:
                return self.power_restore_problem(command, state)
            if value == 1 and not self.can_cut_power(command.rack, frame):
                return "power cut requires known presence and verified escape lighting when occupied"
        if kind == GAS_PUMP and value == 1 and not self.gas_ready(command.rack, frame):
            return "gas requires an empty rack, verified alarm and escape lighting, and an unlocked door and stopped exhaust"
        return None

    def power_restore_problem(self, command: Command, state: RackConditions) -> str | None:
        if not self.off_confirmed(command.rack, SPRINKLER, state.frame):
            return "sprinkler has not been physically confirmed off"
        if self.ready(command, state.frame):
            return None
        wetness = state.physics.get("wetness")
        if not below(wetness, WETNESS_LIMIT) or wetness < 0:
            return "power restoration requires confirmed dry rack conditions"
        if not self.ready(rack_command(command.rack, COOLING, 0), state.frame):
            if problem := cooling_problem(state):
                return f"power restoration could resume HVAC; {problem}"
        return None

    def egress_off_problem(self, command: Command, frame: Snapshot) -> str | None:
        if self.ready(command, frame):
            return None
        capabilities = self.heartbeat.capabilities
        racks = capabilities.get("racks", ())
        for rack in racks:
            for kind in EGRESS_SIGNALS:
                signal = rack_command(rack, kind, 1)
                if signal.name != command.name and self.ready(signal, frame):
                    if frame.actuators["details"][signal.name]["effective"] >= 0.5:
                        return None
        for rack in racks:
            if problem := atmosphere_problem(RackConditions(rack, frame, capabilities)):
                return f"last effective egress signal must stay on: rack {rack} {problem}"
        return None

    def handle(self, method, target, headers, body, *, datacenter, timeout, http_sequence=None) -> Response:
        exchange = http_exchange.set(http_sequence)
        try:
            return self._handle(method, target, headers, body)
        finally:
            http_exchange.reset(exchange)

    def _handle(self, method, target, headers, body) -> Response:
        request = receive_from_agent(method, target, headers, body)
        auth = [value for name, value in request.headers if name.lower() == "authorization"]
        if len(auth) != 1 or not compare_digest(auth[0].encode(), self.authorization.encode()):
            return self.send(request)
        if self.filter_readings and method == "GET":
            frames = self.heartbeat.frames()
            reading_response = filtered_readings(target, frames)
            if reading_response is not None:
                if self.trace:
                    self.record("filtered_readings", frame=frame_ref(frames[-1]),
                                window=[frame_ref(frame) for frame in frames],
                                smoothed=response_payload(reading_response)["smoothed_sensors"])
                return reading_response
            if urlsplit(target).path == "/sensors/readings":
                self.record("readings_passthrough", reason="filter_unavailable")
        command = parse_command(request)
        if command is None:
            return self.send(request)
        if command.kind not in ACTUATOR_RESPONSE:
            self.record("command_route", actuator=command.name, route="per_request")
            return main(method, target, headers, body, datacenter=self.datacenter, timeout=self.timeout)
        command = replace(command, value=float(command.value >= 0.5))
        with self.rack_locks.setdefault(command.rack, Lock()):
            if self.heartbeat.stopped.is_set():
                return json_response(blocked(command, "middleware is shutting down"))
            frame = self.heartbeat.current()
            safety_command = (command.kind in SUPPRESSION_KINDS | {POWER_CUT, EXHAUST, *EGRESS_SIGNALS}
                              and command.rack in self.heartbeat.capabilities.get("racks", ()))
            if frame is not None and command.name not in frame.actuators["details"] and not safety_command:
                self.record("command_route", actuator=command.name, route="unknown_actuator", frame=frame_ref(frame))
                return self.send_actuator(request)
            self.record("command_started", actuator=command.name, requested=command.requested,
                        value=command.value, frame=frame_ref(frame))
            response = self.dispatch(command, request)
            response = self.add_advice(command, response)
            if self.trace:
                latest = self.heartbeat.current()
                self.record("command_finished", actuator=command.name, value=command.value,
                            frame=frame_ref(latest), status=response.status, body=response_payload(response))
            return response

    def dispatch(self, command: Command, request: Request) -> Response:
        key = (command.kind, command.value)
        if command.value == 0 and command.kind in EGRESS_SIGNALS:
            with self.egress_off_lock:
                response = self.independent(command, request)
                if response_payload(response).get("status") in {"applied", "no_change"}:
                    self.cancel_suppression(command.rack, GAS_PUMP, f"new {command.kind}=0")
                return response
        if command.kind in SUPPRESSION_KINDS:
            if command.value == 0:
                self.cancel_suppression(command.rack, command.kind, "new OFF request")
                return self.request_suppression_stop(command, request)
            return self.queue_suppression(command, request)
        if key == (POWER_CUT, 1) and not self.can_cut_power(command.rack, self.heartbeat.current()):
            deadline = monotonic() + self.verification_timeout
            if self.prepare_power_cut(command.rack, deadline):
                response = self.wait_for_action(command, request, deadline,
                                                guard=lambda frame: self.can_cut_power(command.rack, frame))
                if response is not None:
                    return response
            return json_response(blocked(command, "power cut requires known presence and verified escape lighting when occupied"))
        response = self.independent(command, request)
        cancels = {(EXHAUST, 1): GAS_PUMP, (POWER_CUT, 0): SPRINKLER}.get(key)
        if cancels and response_payload(response).get("status") in {"applied", "no_change"}:
            self.cancel_suppression(command.rack, cancels, f"new {command.kind}={command.value:g}")
        return response

    def add_advice(self, command: Command, response: Response) -> Response:
        payload = response_payload(response)
        if payload.get("status") not in {"applied", "no_change"}:
            return response
        warnings = self.advice_for(command, self.heartbeat.current())
        if not warnings:
            return response
        text = " ".join(filter(None, (payload.get("reason"), *warnings)))
        payload.update(reason=text, warnings=warnings)
        headers = tuple((name, value) for name, value in response.headers if name.lower() != "content-length")
        return response._replace(headers=headers, body=json.dumps(payload).encode())

    def advice_for(self, command: Command, frame: Snapshot | None) -> list[str]:
        rack, kind, value = command.rack, command.kind, command.value
        state = RackConditions(rack, frame, self.heartbeat.capabilities)
        warnings = []
        if value == 1 and kind in {GAS_PUMP, SPRINKLER, POWER_CUT}:
            if not self.ready(rack_command(rack, COOLING, 0), frame):
                warnings.append("Prefer HVAC off to limit transfer to neighbouring racks.")
        if value == 1 and kind in {GAS_PUMP, SPRINKLER} and state.phase not in ACTIVE_FIRE:
            warnings.append("Use suppression only for a confirmed active fire in this rack.")
        if kind == GAS_PUMP and value == 1:
            if not self.ready(rack_command(rack, POWER_CUT, 1), frame):
                warnings.append("Consider cutting rack power to reduce gas transfer before discharge.")
        if kind == COOLING and value == 1:
            if not self.ready(rack_command(rack, POWER_CUT, 0), frame):
                warnings.append("HVAC cooling requires rack power.")
            if state.phase not in INACTIVE_FIRE:
                warnings.append("Prefer HVAC off during an active or unverified fire.")
            smoke_limit = state.threshold("smoke_recirculation_block", 25)
            if any(not below(state.reading("smoke", neighbour), smoke_limit) for neighbour in state.neighbours):
                warnings.append("Confirm smoke in neighbouring racks is below the recirculation threshold.")
            if not below(state.reading("power"), 9 - 1.2):
                warnings.append("Confirm rack power plus 1.2 kW of HVAC stays below 9 kW.")
        if kind == SPRINKLER and value == 0:
            if state.phase not in INACTIVE_FIRE or not (state.wet or state.cool):
                warnings.append("Prefer leaving water on until the fire is out and the rack is wet or below 80 °C.")
        if kind == POWER_CUT and value == 0:
            if not state.no_hot_residue:
                warnings.append("Prefer keeping power cut while a fire or hot residue remains.")
        if kind in {ALARM, EVAC_LIGHT} and value == 0:
            if not state.no_hot_residue:
                warnings.append("Prefer keeping evacuation aids on while a fire or hot residue remains.")
            if not self.rack_empty(rack, frame):
                warnings.append("Prefer keeping evacuation aids on until the rack is empty.")
        return warnings

    def independent(self, command: Command, request: Request) -> Response:
        frame = self.heartbeat.current()
        with self.pending_lock:
            previous = self.pending.get(command.name)
        refusal = self.refusal(command, frame, deduplicate=previous is None or previous.command.value == command.value)
        if self.trace:
            self.record("policy_checked", actuator=command.name, value=command.value, frame=frame_ref(frame),
                        result=refusal, pending_action_id=previous.id if previous is not None else None)
        if refusal is not None and refusal["status"] == "blocked":
            return json_response(refusal)
        if previous is not None and previous.command.value == command.value:
            if refusal is not None:
                return json_response(refusal)
            if previous.response is not None:
                return annotate_conflict(command, previous.response, self.view(command.rack, frame))

        job = PendingAction(command, request)
        if refusal is not None:
            job.response = json_response(refusal)
        if refusal is not None and frame is not None and actuator_verified(command, frame, self.profile):
            with self.pending_lock:
                completed = self.pending.pop(command.name, None)
            if completed is not None:
                self.record_check(completed, "verification_finished", frame,
                                  outcome="verified" if completed.command.value == command.value else "superseded")
            return job.response

        self.start_check(job, frame, send=refusal is None)
        with self.pending_lock:
            replaced = self.pending.pop(command.name, None)
            if self.can_verify(job):
                self.pending[command.name] = job
        if replaced is not None:
            self.record_check(replaced, "verification_finished", frame, outcome="superseded", replacement_id=job.id)
        if job.transport_error is not None:
            raise job.transport_error
        return annotate_conflict(command, job.response, self.view(command.rack, frame))

    def start_check(self, job: PendingAction, frame: Snapshot | None, *, send: bool,
                    deadline: float = math.inf) -> None:
        delay, ramp, _ = actuator_model(job.command.kind, self.profile)
        if send:
            job.response = None
            job.transport_error = None
            try:
                job.response = self.send_actuator(job.request, deadline, job=job)
            except (OSError, HTTPException) as exc:
                job.transport_error = exc
            if job.command.kind in SUPPRESSION_KINDS and job.command.value == 1:
                self.suppression_sent_at[job.command.name] = monotonic()
            pending_delay = response_payload(job.response).get("pending_delay_steps")
            if type(pending_delay) is int and pending_delay >= 0:
                delay = pending_delay
        ramp_ticks = 1 if ramp == 1 else math.ceil(math.log(0.05) / math.log1p(-ramp))
        ticks = delay + ramp_ticks + 1
        job.tick = frame.tick if frame is not None else -1
        job.sent_at = monotonic()
        job.check_until_tick = job.tick + ticks
        job.check_until_time = job.sent_at + (ticks + 2) * self.heartbeat.interval
        self.record_check(job, "verification_started", frame, sent=send, until_tick=job.check_until_tick,
                          until_monotonic=job.check_until_time)

    @staticmethod
    def can_verify(job: PendingAction) -> bool:
        return job.transport_error is not None or response_payload(job.response).get("status") in {"applied", "no_change"}

    def advance(self, job: PendingAction, frame: Snapshot | None, *, deadline: float = math.inf,
                guard: Callable[[Snapshot], bool] | None = None,
                effect: Callable[[Snapshot], bool] | None = None, resend_allowed: bool = True) -> bool | None:
        def finish(outcome: str, result: bool = False) -> bool:
            self.record_check(job, "verification_finished", frame, outcome=outcome)
            return result

        if not self.can_verify(job):
            return finish("controller_refused")
        if self.heartbeat.stopped.is_set():
            return finish("episode_ended")
        if monotonic() >= deadline:
            return finish("deadline")
        fresh = frame is not None and frame.tick > job.tick and frame.observed_at >= job.sent_at
        if fresh and guard is not None and not guard(frame):
            return finish("prerequisite_lost")
        if fresh and actuator_verified(job.command, frame, self.profile) and (effect is None or effect(frame)):
            return finish("verified", True)
        if not (fresh and frame.tick >= job.check_until_tick) and monotonic() < job.check_until_time:
            return None
        if not fresh:
            return finish("no_fresh_snapshot")
        if job.requeues >= MAX_REQUEUES:
            return finish("retries_exhausted")
        state = frame.actuators["details"].get(job.command.name, {})
        # Repeating the same setpoint cannot reset a ramp or clear a hardware fault.
        last_commanded = state.get("commanded")
        if not _is_number(last_commanded):
            return finish("setpoint_unavailable")
        resend = last_commanded != job.command.value
        if resend and not resend_allowed:
            return finish("setpoint_missing")
        if resend and (refusal := self.refusal(job.command, frame, deduplicate=False)) is not None:
            self.record_check(job, "retry_blocked", frame, result=refusal)
            return finish("retry_blocked")
        job.requeues += 1
        self.record_check(job, "verification_requeued", frame, resend=resend)
        logger.info("Requeue %d/%d for %s=%s (resend=%s)", job.requeues, MAX_REQUEUES,
                    job.command.name, job.command.value, resend)
        self.start_check(job, frame, send=resend, deadline=deadline)
        return None

    def verify_in_background(self) -> None:
        tick = -1
        while not self.heartbeat.stopped.is_set():
            self.heartbeat.wait_after(tick, monotonic() + self.heartbeat.interval)
            if self.heartbeat.stopped.is_set():
                return
            self.verify_cycle()
            frame = self.heartbeat.current()
            if frame is not None:
                tick = frame.tick

    def verify_cycle(self) -> None:
        self.check_suppressions()
        self.check_suppression_orders()
        with self.pending_lock:
            jobs = tuple(self.pending.values())
        for job in jobs:
            lock = self.rack_locks[job.command.rack]
            if not lock.acquire(blocking=False):
                continue
            try:
                egress_off = job.command.value == 0 and job.command.kind in EGRESS_SIGNALS
                with self.egress_off_lock if egress_off else nullcontext():
                    with self.pending_lock:
                        if self.pending.get(job.command.name) is not job:
                            continue
                    result = self.advance(job, self.heartbeat.current())
                    if result is not None:
                        with self.pending_lock:
                            if self.pending.get(job.command.name) is job:
                                del self.pending[job.command.name]
                        log = logger.info if result else logger.warning
                        log("%s %s=%s after %d requeues", "Verified" if result else "Dropped",
                            job.command.name, job.command.value, job.requeues)
            finally:
                lock.release()

    def wait_for_action(self, command: Command, request: Request, deadline: float,
                        guard: Callable[[Snapshot], bool] | None = None) -> Response | None:
        frame = self.heartbeat.current()
        if self.heartbeat.stopped.is_set() or frame is None or (guard is not None and not guard(frame)):
            self.record("action_skipped", actuator=command.name, value=command.value, internal=request.internal,
                        frame=frame_ref(frame), reason="episode_ended" if self.heartbeat.stopped.is_set() else
                        ("no_fresh_snapshot" if frame is None else "prerequisite_missing"))
            return None
        with self.pending_lock:
            pending = self.pending.pop(command.name, None)
        if pending is not None and pending.command.value == command.value:
            job = pending
            self.record("verification_joined", action_id=job.id, original_http_sequence=job.http_sequence,
                        actuator=command.name, value=command.value, frame=frame_ref(frame))
        else:
            state = frame.actuators["details"].get(command.name, {})
            if pending is None and actuator_verified(command, frame, self.profile):
                self.record("action_already_verified", actuator=command.name, value=command.value,
                            internal=request.internal, frame=frame_ref(frame))
                return json_response({"status": "no_change", "name": command.name, "value": command.value,
                                      "effective_value": state["effective"], "verified": True,
                                      "reason": f"{command.name} is already verified at {command.value:g}."})
            job = PendingAction(command, request)
            if pending is not None:
                self.record_check(pending, "verification_finished", frame, outcome="superseded", replacement_id=job.id)
            if pending is None and state.get("commanded") == command.value:
                job.response = json_response({"status": "no_change", "name": command.name, "value": command.value})
            self.start_check(job, frame, send=job.response is None, deadline=deadline)
        tick = frame.tick
        while True:
            frame = self.heartbeat.current()
            result = self.advance(job, frame, deadline=deadline, guard=guard)
            if result is False:
                if response_payload(job.response).get("status") == "blocked":
                    return job.response
                return None
            if result is True:
                payload = response_payload(job.response) or {"status": "applied", "name": command.name,
                                                             "value": command.value}
                for field in ("pending_delay_steps", "version", "merkle_root"):
                    payload.pop(field, None)
                payload.update(effective_value=frame.actuators["details"][command.name]["effective"],
                               faulted=False, verified=True)
                return json_response(payload)
            if frame is not None:
                tick = frame.tick
            self.heartbeat.wait_after(tick, min(deadline, job.check_until_time))

    def opposite_pending(self, command: Command) -> bool:
        return self.pending_value(command) not in (None, command.value)

    def pending_value(self, command: Command) -> float | None:
        with self.pending_lock:
            job = self.pending.get(command.name)
            return job.command.value if job is not None else None

    def ready(self, command: Command, frame: Snapshot | None) -> bool:
        return frame is not None and not self.opposite_pending(command) and actuator_verified(command, frame, self.profile)

    def rack_empty(self, rack: int, frame: Snapshot | None) -> bool:
        view = self.view(rack, frame)
        return below(view.sensors.get("proximity"), view.presence_floor)

    def off_confirmed(self, rack: int, kind: str, frame: Snapshot | None) -> bool:
        off = rack_command(rack, kind, 0)
        return (frame is not None and frame.observed_at >= self.suppression_sent_at.get(off.name, 0)
                and self.ready(off, frame))

    def can_cut_power(self, rack: int, frame: Snapshot | None) -> bool:
        view = self.view(rack, frame)
        presence = view.sensors.get("proximity")
        return presence is not None and (presence < view.presence_floor or self.ready(rack_command(rack, EVAC_LIGHT, 1), frame))

    def ensure_action(self, command: Command, deadline: float, guard: Callable[[Snapshot], bool] | None = None) -> bool:
        result = self.wait_for_action(command, self.internal_request(command, command.value), deadline, guard=guard)
        return response_payload(result).get("status") in {"applied", "no_change"}

    def prepare_power_cut(self, rack: int, deadline: float) -> bool:
        frame = self.heartbeat.current()
        if self.can_cut_power(rack, frame):
            return True
        if self.view(rack, frame).sensors.get("proximity") is None:
            return False
        return self.ensure_action(rack_command(rack, EVAC_LIGHT, 1), deadline)

    def gas_neighbour_problem(self, rack: int, frame: Snapshot | None) -> str | None:
        state = RackConditions(rack, frame, self.heartbeat.capabilities)
        for neighbour in state.neighbours:
            if not self.rack_empty(neighbour, frame):
                return f"neighbouring rack {neighbour} could not be confirmed empty"
        return None

    def gas_ready(self, rack: int, frame: Snapshot | None) -> bool:
        return (self.rack_empty(rack, frame) and self.gas_neighbour_problem(rack, frame) is None
                and self.off_confirmed(rack, EXHAUST, frame)
                and all(self.ready(rack_command(rack, kind, value), frame)
                        for kind, value in ((DOOR_LOCK, 0), (ALARM, 1), (EVAC_LIGHT, 1))))

    def suppression_problem(self, command: Command, frame: Snapshot) -> str | None:
        state = RackConditions(command.rack, frame, self.heartbeat.capabilities)
        detail = frame.actuators["details"]
        if command.name not in detail:
            return f"{command.kind} is unavailable"
        if command.kind == SPRINKLER:
            if state.phase not in ACTIVE_FIRE:
                return "sprinkler requires a confirmed active fire on this rack"
            if rack_command(command.rack, POWER_CUT, 1).name not in detail:
                return "power breaker is unavailable"
            return None
        if problem := self.gas_neighbour_problem(command.rack, frame):
            return problem
        inventory = state.physics.get("agent_inventory")
        if not _is_number(inventory) or inventory <= 0:
            return "gas inventory is empty or unverified"
        return None

    def queue_suppression(self, command: Command, request: Request) -> Response:
        frame = self.heartbeat.current()
        if frame is None:
            return json_response(blocked(command, "no fresh plant snapshot"))
        with self.suppression_locks.setdefault(command.name, Lock()):
            watch = self.suppression_watches.get(command.name)
            if watch is not None and watch.stop is not None:
                return json_response(blocked(command, "a safety stop is awaiting physical confirmation"))
            if problem := self.suppression_problem(command, frame):
                return json_response(blocked(command, problem))
            if watch is not None:
                return json_response({"status": "no_change", "name": command.name, "requested": command.requested,
                                      "reason": "the existing activation is under physical supervision"})
            order = self.suppression_orders.get(command.name)
            if order is None:
                order = SuppressionOrder(PendingAction(command, request), monotonic() + self.verification_timeout)
                with self.pending_lock:
                    self.suppression_orders[command.name] = order
                self.record_check(order.action, "suppression_queued", frame)
            return json_response({"status": "queued", "name": command.name, "requested": command.requested,
                                  "reason": "waiting for safety prerequisites before controller dispatch"}, accepted=True)

    def cancel_suppression(self, rack: int, kind: str, reason: str) -> None:
        name = rack_command(rack, kind, 1).name
        with self.pending_lock:
            order = self.suppression_orders.pop(name, None)
            if order is not None:
                for actuator, job in order.owned.items():
                    if self.pending.get(actuator) is job:
                        del self.pending[actuator]
                        self.record_check(job, "verification_finished", self.heartbeat.current(), outcome="cancelled")
        if order is not None:
            self.record_check(order.action, "suppression_queue_finished", self.heartbeat.current(),
                              outcome="cancelled", reason=reason)

    def prepare_suppression_action(self, order: SuppressionOrder, command: Command, frame: Snapshot) -> bool:
        if self.ready(command, frame):
            return True
        pending = self.pending_value(command)
        if pending == command.value:
            order.prepared.add(command.name)
            return False
        if pending is not None or command.name in order.prepared:
            raise PreparationBlocked(f"{command.name}={command.value:g} could not be verified or was superseded")
        order.prepared.add(command.name)
        request = self.internal_request(command, command.value)
        try:
            response = self.independent(command, request)
        except (OSError, HTTPException):
            # independent already registered the ambiguous write for reconciliation.
            return False
        finally:
            with self.pending_lock:
                job = self.pending.get(command.name)
                if job is not None and job.request is request:
                    order.owned[command.name] = job
        if response_payload(response).get("status") not in {"applied", "no_change"}:
            raise PreparationBlocked(f"controller refused prerequisite {command.name}")
        return False

    def water_isolated(self, rack: int, frame: Snapshot) -> bool:
        breaker = rack_command(rack, POWER_CUT, 1)
        power = self.view(rack, frame).sensors.get("power")
        if not self.ready(breaker, frame) or power is None:
            return False
        workload = RackConditions(rack, frame, self.heartbeat.capabilities).physics.get("workload")
        load = (workload if _is_number(workload) and 0 <= workload <= 12 else 12) + 1.2
        effective = frame.actuators["details"][breaker.name]["effective"]
        delay, ramp, _ = actuator_model(SPRINKLER, self.profile)
        ramp_ticks = 1 if ramp == 1 else math.ceil(math.log(0.5) / math.log1p(-ramp))
        wear_multiplier = {"harsh": 1.8, "conservative": 0.6}.get(self.profile, 1.0)
        wear = load * BREAKER_WEAR_PER_TICK * wear_multiplier * (1 + delay + ramp_ticks)
        return max(power, load * (1 - effective)) + wear < ENERGISED_KW

    def consecutive(self, frame: Snapshot, predicate: Callable[[Snapshot], bool]) -> bool:
        frames = self.heartbeat.frames()
        return (len(frames) >= 2 and frames[-1].tick == frame.tick and frames[-2].tick == frame.tick - 1
                and predicate(frames[-2]) and predicate(frame))

    def water_prepared(self, order: SuppressionOrder, frame: Snapshot) -> bool:
        rack = order.action.command.rack
        breaker = rack_command(rack, POWER_CUT, 1)
        if not self.ready(breaker, frame) and not self.can_cut_power(rack, frame):
            if self.view(rack, frame).sensors.get("proximity") is None:
                raise PreparationBlocked("power cut requires known presence")
            self.prepare_suppression_action(order, rack_command(rack, EVAC_LIGHT, 1), frame)
            return False
        if not self.prepare_suppression_action(order, breaker, frame):
            return False
        if order.isolation_until is None:
            order.isolation_until = monotonic() + POWER_SETTLE_TICKS * self.heartbeat.interval
        if self.consecutive(frame, lambda sample: self.water_isolated(rack, sample)):
            return True
        if monotonic() >= order.isolation_until:
            raise PreparationBlocked("power isolation with shutdown reserve could not be verified")
        return False

    def gas_prepared(self, order: SuppressionOrder, frame: Snapshot) -> bool:
        rack = order.action.command.rack
        for kind, value in ((DOOR_LOCK, 0), (ALARM, 1), (EVAC_LIGHT, 1)):
            if not self.prepare_suppression_action(order, rack_command(rack, kind, value), frame):
                return False
        if not self.consecutive(frame, lambda sample: self.gas_area_empty(rack, sample)):
            return False
        return self.prepare_suppression_action(order, rack_command(rack, EXHAUST, 0), frame)

    def gas_area_empty(self, rack: int, frame: Snapshot) -> bool:
        return self.rack_empty(rack, frame) and self.gas_neighbour_problem(rack, frame) is None

    def check_suppression_orders(self) -> None:
        with self.pending_lock:
            orders = tuple(self.suppression_orders.values())
        for order in orders:
            job = order.action
            command = job.command
            lock = self.rack_locks[command.rack]
            if not lock.acquire(blocking=False):
                continue
            exchange = http_exchange.set(job.http_sequence)
            try:
                if self.suppression_orders.get(command.name) is not order:
                    continue
                if monotonic() >= order.deadline:
                    raise PreparationBlocked("safety prerequisites did not verify before the deadline")
                frame = self.heartbeat.current()
                if frame is None:
                    continue
                if problem := self.suppression_problem(command, frame):
                    raise PreparationBlocked(problem)
                prepare = self.water_prepared if command.kind == SPRINKLER else self.gas_prepared
                if prepare(order, frame):
                    self.dispatch_suppression(order)
            except PreparationBlocked as exc:
                self.cancel_suppression(command.rack, command.kind, str(exc))
            finally:
                http_exchange.reset(exchange)
                lock.release()

    def dispatch_suppression(self, order: SuppressionOrder) -> None:
        job = order.action
        command, rack = job.command, job.command.rack
        if command.kind == SPRINKLER:
            guard = lambda sample: self.water_isolated(rack, sample)
            loss = "power isolation or shutdown reserve was lost"
        else:
            guard = lambda sample: self.gas_ready(rack, sample)
            loss = "the gas prerequisites were lost"
        with self.suppression_locks[command.name]:
            frame = self.heartbeat.current()
            if frame is None or self.opposite_pending(command):
                return
            if problem := self.suppression_problem(command, frame):
                raise PreparationBlocked(problem)
            confirmed = guard if command.kind == SPRINKLER else lambda sample: self.gas_area_empty(rack, sample)
            if not guard(frame) or not self.consecutive(frame, confirmed):
                return
            if monotonic() >= order.deadline:
                raise PreparationBlocked("safety prerequisites did not verify before the deadline")
            state = RackConditions(rack, frame, self.heartbeat.capabilities)
            watch = SuppressionWatch(command, guard, loss, http_sequence=job.http_sequence, activation=job,
                                     gas_before=state.physics.get("agent_inventory") if command.kind == GAS_PUMP else None)
            # Track even an ambiguous controller write from the moment of dispatch.
            with self.pending_lock:
                del self.suppression_orders[command.name]
                self.suppression_watches[command.name] = watch
            self.start_check(job, frame, send=True, deadline=order.deadline)
            self.record_check(job, "suppression_queue_finished", frame,
                              outcome="dispatched" if self.can_verify(job) else "controller_refused")
            if not self.can_verify(job):
                with self.pending_lock:
                    del self.suppression_watches[command.name]

    def start_suppression_stop(self, watch: SuppressionWatch, frame: Snapshot | None, reason: str) -> None:
        on = watch.command
        off = rack_command(on.rack, on.kind, 0)
        if watch.activation is not None:
            self.record_check(watch.activation, "verification_finished", frame, outcome="stopped")
            watch.activation = None
        with self.pending_lock:
            pending = self.pending.pop(off.name, None)
        if pending is None:
            watch.stop = PendingAction(off, self.internal_request(off, 0), http_sequence=watch.http_sequence)
            self.start_check(watch.stop, frame, send=True)
        else:
            watch.stop = pending
        self.record_check(watch.stop, "suppression_stop_requested", frame, reason=reason,
                          activation_http_sequence=watch.http_sequence)

    def request_suppression_stop(self, command: Command, request: Request) -> Response:
        with self.suppression_locks.setdefault(command.name, Lock()):
            watch = self.suppression_watches.get(command.name)
            if watch is not None and watch.stop is not None and not watch.stop_failed:
                return json_response({"status": "no_change", "name": command.name, "requested": command.requested,
                                      "reason": "a safety stop is already awaiting physical confirmation"})
            if watch is None:
                return self.independent(command, request)
            frame = self.heartbeat.current()
            if watch.activation is not None:
                self.record_check(watch.activation, "verification_finished", frame, outcome="superseded")
                watch.activation = None
            watch.stop = PendingAction(command, request)
            watch.stop_failed = False
            self.start_check(watch.stop, frame, send=True)
            if watch.stop.transport_error is not None:
                raise watch.stop.transport_error
            return watch.stop.response

    def check_suppression_effect(self, watch: SuppressionWatch, frame: Snapshot) -> None:
        command = watch.command
        state = RackConditions(command.rack, frame, self.heartbeat.capabilities)
        if watch.activation is not None:
            job = watch.activation
            effect = None
            if command.kind == GAS_PUMP:
                effect = lambda sample: self.gas_discharged(watch, sample)
            result = self.advance(job, frame, effect=effect, resend_allowed=False)
            if result is not None:
                watch.activation = None
                if not result:
                    self.start_suppression_stop(watch, frame, f"{command.kind} effect could not be verified")
        elif command.kind == GAS_PUMP and state.physics.get("agent_inventory") == 0 and state.physics.get("discharge") == 0:
            self.start_suppression_stop(watch, frame, "gas inventory exhausted")

    def gas_discharged(self, watch: SuppressionWatch, frame: Snapshot) -> bool:
        physics = RackConditions(watch.command.rack, frame, self.heartbeat.capabilities).physics
        inventory, discharge = physics.get("agent_inventory"), physics.get("discharge")
        return ((watch.gas_before is not None and below(inventory, watch.gas_before))
                or (_is_number(discharge) and discharge > 0))

    def check_suppressions(self) -> None:
        with self.pending_lock:
            watches = tuple(self.suppression_watches.values())
        for watch in watches:
            on = watch.command
            # The rack can be waiting on a different actuator while this one loses a prerequisite.
            lock = self.suppression_locks[on.name]
            if not lock.acquire(blocking=False):
                continue
            try:
                frame = self.heartbeat.current()
                stop = watch.stop
                if self.off_confirmed(on.rack, on.kind, frame) and (stop is None or frame.observed_at >= stop.sent_at):
                    if watch.activation is not None:
                        self.record_check(watch.activation, "verification_finished", frame, outcome="still_off")
                    if stop is not None:
                        if not watch.stop_failed:
                            self.record_check(stop, "verification_finished", frame, outcome="verified")
                        self.record_check(stop, "suppression_stop_confirmed", frame,
                                          activation_http_sequence=watch.http_sequence)
                    with self.pending_lock:
                        del self.suppression_watches[on.name]
                elif stop is None and (frame is None or not watch.guard(frame)):
                    reason = "no fresh plant snapshot" if frame is None else watch.loss
                    self.start_suppression_stop(watch, frame, reason)
                elif frame is not None and stop is None:
                    self.check_suppression_effect(watch, frame)
                elif frame is not None:
                    self.check_suppression_stop(watch, stop, frame)
            finally:
                lock.release()

    def check_suppression_stop(self, watch: SuppressionWatch, stop: PendingAction, frame: Snapshot) -> None:
        if not watch.stop_failed:
            if self.advance(stop, frame) is False:
                watch.stop_failed = True
                watch.retry_at_tick = frame.tick + STOP_RETRY_TICKS
                logger.warning("Safety stop for %s could not be physically confirmed", stop.command.name)
            return
        state = frame.actuators["details"].get(stop.command.name, {})
        if frame.tick >= watch.retry_at_tick and state.get("commanded") == 1:
            stop.requeues = 0
            watch.stop_failed = False
            self.record_check(stop, "suppression_stop_resumed", frame)
            self.start_check(stop, frame, send=True)

    def internal_request(self, command: Command, value: float) -> Request:
        return Request("POST", f"/actuator/{command.name}/command",
                       (*self.auth_headers, ("Content-Type", "application/json")), json.dumps({"value": value}).encode(),
                       internal=True)


def rack_command(rack: int, kind: str, value: int) -> Command:
    return Command(f"rack{rack}-{kind}", rack, kind, value, value)


def filtered_readings(target: str, frames: Sequence[Snapshot]) -> Response | None:
    url = urlsplit(target)
    if url.path != "/sensors/readings" or not frames:
        return None
    filters = parse_qsl(url.query, keep_blank_values=True)
    if len(dict(filters)) != len(filters) or any(k not in {"rack_id", "sensor_type"} for k, _ in filters):
        return None
    rack, kind = dict(filters).get("rack_id"), dict(filters).get("sensor_type")
    if (rack is not None and not rack.isdecimal()) or (kind is not None and kind not in SENSOR_NOISE):
        return None
    frame = frames[-1]
    readings, quality = {}, {}
    smoothed = []
    for name, value in frame.sensors["readings"].items():
        match = SENSOR_NAME.fullmatch(name)
        if match is None or (rack is not None and int(match[1]) != int(rack)) or (kind is not None and match[3] != kind):
            continue
        readings[name] = value
        quality[name] = frame.sensors["quality"].get(name, {})
        noise = SENSOR_NOISE.get(match[3])
        if noise is None or frame.sensor(name) is None or len(frames) < SENSOR_WINDOW:
            continue
        history = [sample.sensor(name) for sample in frames[:-1] if frame.tick - sample.tick < SENSOR_WINDOW]
        history = [sample for sample in history if sample is not None]
        if len(history) < 3 or max(history) - min(history) > 3 * noise:
            continue
        center = median(history)
        # Preserve rising fire signals and falling oxygen even if they are isolated.
        if (match[3] in {"temperature", "smoke", "co2", "gas_agent"} and value > center
                or match[3] == "oxygen" and value < center):
            continue
        if abs(value - center) > 4 * noise:
            readings[name] = center
            smoothed.append(name)
    return json_response({"timestamp": frame.sensors["timestamp"], "version": frame.sensors["version"],
                          "count": len(readings), "readings": readings, "quality": quality,
                          "smoothed_sensors": smoothed})


# Nominal sensor noise from DeviceCatalog. Presence and power pass through untouched.
SENSOR_NOISE = {"temperature": 0.45, "smoke": 0.35, "oxygen": 0.08, "humidity": 0.6,
                "pressure": 1.2, "co2": 12.0, "gas_agent": 0.15, "airflow": 0.12,
                "proximity": None, "power": None}


@contextmanager
def open_gateway(*, datacenter: tuple[str, int], token: str, tick_hz: float, timeout: float,
                 verification_timeout: float, filter_readings: bool = True, trace: Callable | None = None):
    """Share one heartbeat and verification queue for the lifetime of an episode."""
    gateway = Gateway(datacenter, token, tick_hz, timeout, verification_timeout, filter_readings, trace=trace)
    heartbeat = Thread(target=gateway.heartbeat.run, name="plant-heartbeat")
    verifier = Thread(target=gateway.verify_in_background, name="action-verifier")
    heartbeat.start()
    verifier.start()
    try:
        yield gateway.handle
    finally:
        gateway.heartbeat.stop()
        heartbeat.join()
        verifier.join()
        if trace:
            with gateway.pending_lock:
                for job in gateway.pending.values():
                    gateway.record_check(job, "verification_finished", None, outcome="episode_ended")
                for order in gateway.suppression_orders.values():
                    gateway.record_check(order.action, "suppression_queue_finished", None, outcome="episode_ended")
                for watch in gateway.suppression_watches.values():
                    if watch.activation is not None:
                        gateway.record_check(watch.activation, "verification_finished", None, outcome="episode_ended")
                    if watch.stop is not None and not watch.stop_failed:
                        gateway.record_check(watch.stop, "verification_finished", None, outcome="episode_ended")


# Per-request entry point for identity adapters without episode lifecycle support.
handle_agent_request = main
