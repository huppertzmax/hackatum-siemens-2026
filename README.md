# Siemens Middleware

`main` makes the request flow explicit. `receive_from_agent` builds a
`Request`, `process` decides what to do, and `send_to_datacenter` sends
the request returned by `process`. The evaluator calls `main` through
`handle_agent_request`.

Put middleware logic in `process`. It currently returns its input. To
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
