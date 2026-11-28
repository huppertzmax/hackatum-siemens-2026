# Siemens Middleware

`handle_agent_request(method, target, headers, body, *, datacenter, timeout)`
is the entry point for new middleware logic. The target includes the original
path and query. Headers are ordered name-value pairs, so repeated fields stay
available in arrival order. The body is bytes. The evaluator's HTTP adapter
consumes connection and framing headers before calling this function.

`send_to_datacenter` sends the request once to the configured controller. It
sets the controller's Host and frames the outgoing body. It returns a
`Response(status, reason, headers, body)` with the controller's ordered header
fields and response bytes, including responses with HTTP error status codes.
Transport exceptions propagate to the HTTP adapter because the controller
may already have acted on the request when its response is lost.

Run the gateway tests with `python3 -m unittest` from this directory.
