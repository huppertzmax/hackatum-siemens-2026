from dataclasses import replace
from gzip import compress
from http.client import RemoteDisconnected
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
import unittest
from unittest.mock import patch

from gateway import Response, handle_agent_request


class Controller(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        self.server.received.append((
            self.path,
            list(self.headers.raw_items()),
            self.rfile.read(int(self.headers["Content-Length"])),
        ))
        if self.path == "/disconnect":
            self.close_connection = True
            return
        self.send_response_only(422, "Controller rejected command")
        self.send_header("Content-Encoding", "gzip")
        self.send_header("Set-Cookie", "first=1")
        self.send_header("Set-Cookie", "second=2")
        self.end_headers()
        self.wfile.write(self.server.content)


class GatewayTest(unittest.TestCase):
    def setUp(self):
        self.controller = HTTPServer(("127.0.0.1", 0), Controller)
        self.controller.received = []
        self.controller.content = compress(b'{ "detail": "command rejected" }\n')
        self.thread = Thread(target=self.controller.serve_forever, kwargs={"poll_interval": 0.01})
        self.thread.start()
        self.addCleanup(self.controller.server_close)
        self.addCleanup(self.thread.join)
        self.addCleanup(self.controller.shutdown)

    def relay(self, target, headers=(), body=b""):
        return handle_agent_request(
            "POST", target, headers, body, datacenter=self.controller.server_address, timeout=1,
        )

    def test_preserves_application_fields_and_bodies(self):
        target = "/actuator/rack1/command?rack=1&tag=a%2Fb&tag=c"
        payload = b'{ "value" : 1 }\n'
        response = self.relay(target, (
            ("Authorization", "Bearer test-token"),
            ("X-Context", "first"),
            ("x-context", "second"),
            ("Connection", "X-Transport"),
            ("X-Transport", "agent only"),
            ("Host", "agent-proxy"),
            ("Content-Length", "1"),
            ("Content-Type", "application/json"),
        ), payload)

        received_target, headers, received_body = self.controller.received[0]
        self.assertEqual((received_target, received_body), (target, payload))
        self.assertEqual(
            [value for name, value in headers if name.lower() == "x-context"],
            ["first", "second"],
        )
        self.assertIn(("Authorization", "Bearer test-token"), headers)
        self.assertIn(("Content-Type", "application/json"), headers)
        self.assertIn(("Host", f"127.0.0.1:{self.controller.server_port}"), headers)
        self.assertEqual([value for name, value in headers if name == "Content-Length"], [str(len(payload))])
        self.assertFalse({"connection", "x-transport", "accept-encoding"} & {name.lower() for name, _ in headers})
        self.assertEqual((response.status, response.reason), (422, "Controller rejected command"))
        self.assertEqual(response.body, self.controller.content)
        self.assertIn(("Content-Encoding", "gzip"), response.headers)
        self.assertEqual([value for name, value in response.headers if name == "Set-Cookie"],
                         ["first=1", "second=2"])

    def test_posts_once_when_the_controller_disconnects(self):
        with self.assertRaises(RemoteDisconnected):
            self.relay("/disconnect")
        self.assertEqual(len(self.controller.received), 1)

    def test_sends_the_request_returned_by_processing(self):
        original = b'{"value": 1}'
        updated = b'{"value": 0, "source": "middleware"}'

        def rewrite(request, plant):
            self.assertEqual((request.target, request.body), ("/original", original))
            return replace(request, target="/processed?keep=1", body=updated)

        with patch("gateway.process", side_effect=rewrite):
            self.relay("/original", body=original)

        target, headers, body = self.controller.received[0]
        self.assertEqual((target, body), ("/processed?keep=1", updated))
        self.assertIn(("Content-Length", str(len(updated))), headers)

    def test_processing_can_reply_to_the_agent_directly(self):
        blocked = Response(200, "OK", (("Content-Type", "application/json"),), b'{"status":"blocked"}')
        with patch("gateway.process", return_value=blocked):
            self.assertEqual(self.relay("/command"), blocked)
        self.assertEqual(self.controller.received, [])


if __name__ == "__main__":
    unittest.main()
