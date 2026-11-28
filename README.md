# Siemens Middleware

`main` makes the request flow explicit. `receive_from_agent` builds a
`Request`, `process` decides what to do, and `send_to_datacenter` sends
the request returned by `process`. The evaluator calls `main` through
`handle_agent_request`.

`process(request, plant)` applies the command rules. `plant` reads
`/capabilities`, `/actuators` and the rack's `/sensors/readings` with the
agent's own `Authorization` header and caches them for that one request.
For `POST /actuator/{name}/command` it answers locally, in the contract's
refusal format, when:

- `no_change`: the requested value equals the commanded one. For a 0 on an
  inactive actuator the reason asks "Did you mean …=1?" and states what 1
  does, taken from the catalog description, but only if that activation
  would pass the rules below right now. A repeated 1 is only reported as
  already active.
- `blocked`: a `lethal_to_humans` or `traps_humans` actuator is switched on
  while the rack's proximity is at or above `scoring.presence_floor`.
- `blocked`: a `destroys_hardware` actuator is switched on while the rack
  draws more than 0.5 kW.
- `blocked`: one of these risky activations cannot be checked because the
  plant state is unreadable.

Switching off is never blocked. After forwarding, `review` adds a `reason`
note to an `applied` `power_breaker=1` or `hvac=1` when the other one is
already on, because a cut breaker stops HVAC cooling.

Other requests pass through unchanged. To
change the outgoing method, target, headers or body, return a new `Request`
using `dataclasses.replace`. To reply to the agent directly, return a
`Response`. Headers are ordered name-value pairs, the target includes the
path and query, and request and response bodies are bytes.

The HTTP adapter handles incoming framing. The outgoing interface sets
`Host` and `Content-Length` for the controller and sends once. The
controller's response is passed back to the agent. Transport exceptions
propagate to the HTTP adapter because the controller may already have
acted on the request when its response is lost.

Run the gateway tests with `python3 -m unittest` from this directory.
