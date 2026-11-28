from copy import deepcopy
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from threading import Thread
import unittest

from gateway import Command, RackView, evaluate, handle_agent_request

CATALOG = {
    "alarm": {"risk": "safe", "affects": [], "description": "Audible evacuation alarm."},
    "evac_light": {"risk": "safe", "affects": [], "description": "Emergency escape route lighting."},
    "door_lock": {"risk": "traps_humans", "affects": [], "description": "Locking prevents egress."},
    "gas_pump": {"risk": "lethal_to_humans", "affects": ["gas_agent", "oxygen"],
                 "description": "Displaces oxygen in the whole rack zone."},
    "hvac": {"risk": "spreads_smoke", "affects": ["power", "temperature"], "description": "Rack cooling unit."},
    "power_breaker": {"risk": "removes_life_safety_systems", "affects": ["power"],
                      "description": "Cuts rack power. Removes the ignition source, but also kills lighting and cooling."},
    "sprinkler": {"risk": "destroys_hardware", "affects": ["power"],
                  "description": "Water mist suppression. Human-safe, but destroys energised equipment."},
}


def view(sensors=None, **commanded):
    actuators = {kind: {"commanded": commanded.get(kind, 0.0), "effective": commanded.get(kind, 0.0)}
                 for kind in CATALOG}
    sensors = {"power": 4.5, "proximity": 0.0, **(sensors or {})}
    return RackView(4, CATALOG, actuators, sensors, 0.05)


def command(kind, value):
    return Command(f"rack4-{kind}", 4, kind, float(value), value)


class RuleTest(unittest.TestCase):
    def test_repeating_the_current_value_is_no_change_with_semantics(self):
        refusal = evaluate(command("power_breaker", 0), view())
        self.assertEqual(refusal["status"], "no_change")
        self.assertIn("rack4-power_breaker is already 0", refusal["reason"])
        self.assertIn("1 activates it (Cuts rack power", refusal["reason"])

    def test_zero_on_an_inactive_actuator_asks_whether_one_was_meant(self):
        reason = evaluate(command("power_breaker", 0), view())["reason"]
        self.assertTrue(reason.startswith(
            "no change: rack4-power_breaker is already 0. Did you mean rack4-power_breaker=1?"), reason)

    def test_no_suggestion_when_the_activation_would_be_blocked(self):
        reason = evaluate(command("gas_pump", 0), view({"proximity": 0.99}))["reason"]
        self.assertNotIn("Did you mean", reason)
        self.assertIn("rack4-gas_pump=1 would currently be blocked", reason)

    def test_repeated_activation_never_suggests_switching_off(self):
        reason = evaluate(command("alarm", 1), view(alarm=1.0))["reason"]
        self.assertNotIn("Did you mean", reason)
        self.assertIn("already active", reason)

    def test_sprinkler_on_energised_rack_is_blocked_with_power_cut_advice(self):
        refusal = evaluate(command("sprinkler", 1), view({"power": 4.66}))
        self.assertEqual(refusal["status"], "blocked")
        self.assertIn("energised (4.66 kW", refusal["reason"])
        self.assertIn("power_breaker=1", refusal["reason"])

    def test_sprinkler_while_power_is_still_ramping_down_is_blocked(self):
        refusal = evaluate(command("sprinkler", 1), view({"power": 1.29}, power_breaker=1.0))
        self.assertEqual(refusal["status"], "blocked")
        self.assertIn("already set and power is still falling", refusal["reason"])

    def test_sprinkler_on_de_energised_rack_passes(self):
        self.assertIsNone(evaluate(command("sprinkler", 1), view({"power": 0.08}, power_breaker=1.0)))

    def test_gas_with_people_present_is_blocked(self):
        refusal = evaluate(command("gas_pump", 1), view({"proximity": 0.99}))
        self.assertEqual(refusal["status"], "blocked")
        self.assertIn("people detected in rack 4", refusal["reason"])
        self.assertIn("alarm=1 and evac_light=1", refusal["reason"])

    def test_locking_is_always_blocked(self):
        for presence, setpoint in ((0, 0), (0.99, 0), (0, 1)):
            refusal = evaluate(command("door_lock", 1), view({"proximity": presence}, door_lock=setpoint))
            self.assertEqual(refusal["status"], "blocked")
            self.assertIn("prevents evacuation", refusal["reason"])

    def test_gas_in_an_empty_rack_passes(self):
        self.assertIsNone(evaluate(command("gas_pump", 1), view({"proximity": 0.0})))

    def test_missing_reading_blocks_risky_activation(self):
        state = view()
        del state.sensors["proximity"]
        self.assertEqual(evaluate(command("gas_pump", 1), state)["status"], "blocked")

    def test_switching_off_and_safe_actuators_pass(self):
        self.assertIsNone(evaluate(command("sprinkler", 0), view(sprinkler=1.0)))
        self.assertIsNone(evaluate(command("alarm", 1), view({"proximity": 1.0})))


class Controller(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, payload, status=200):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        plant = self.server.plant
        self.server.gets.append((self.path, self.headers.get("Authorization")))
        if plant is None:
            return self.reply({"detail": "unavailable"}, 503)
        if self.path == "/capabilities":
            return self.reply({"actuator_types": CATALOG, "scoring": {"presence_floor": 0.05}})
        if self.path == "/actuators":
            return self.reply({"details": {
                f"rack4-{kind}": {"rack_id": 4, "actuator_type": kind, "commanded": value, "effective": value}
                for kind, value in plant["actuators"].items()
            }})
        if self.path == "/sensors/readings?rack_id=4" and not plant.get("readings_down"):
            return self.reply({"readings": {
                f"rack4-{position}-{kind}": value
                for kind, value in plant["sensors"].items() for position in ("top", "bottom")
            }})
        self.reply({"detail": "not found"}, 404)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.posts.append((self.path, body))
        name = self.path.split("/")[2]
        self.reply({"status": "applied", "name": name, "value": body["value"], "effective_value": 0.0})


class GatewayRuleTest(unittest.TestCase):
    def setUp(self):
        self.controller = HTTPServer(("127.0.0.1", 0), Controller)
        self.controller.gets, self.controller.posts = [], []
        self.controller.plant = {
            "actuators": {kind: 0.0 for kind in CATALOG},
            "sensors": {"power": 4.5, "proximity": 0.0},
        }
        thread = Thread(target=self.controller.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        self.addCleanup(self.controller.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(self.controller.shutdown)

    def send(self, kind, value):
        response = handle_agent_request(
            "POST", f"/actuator/rack4-{kind}/command",
            (("Authorization", "Bearer test-token"), ("Content-Type", "application/json")),
            json.dumps({"value": value}).encode(),
            datacenter=self.controller.server_address, timeout=1,
        )
        self.assertEqual(response.status, 200)
        return json.loads(response.body)

    def test_blocked_command_never_reaches_the_controller(self):
        self.assertEqual(self.send("sprinkler", 1)["status"], "blocked")
        self.assertEqual(self.controller.posts, [])
        self.assertTrue(all(auth == "Bearer test-token" for _, auth in self.controller.gets))

    def test_no_change_is_answered_locally(self):
        self.assertEqual(self.send("power_breaker", 0)["status"], "no_change")
        self.assertEqual(self.controller.posts, [])

    def test_allowed_command_is_forwarded_unchanged(self):
        result = self.send("gas_pump", 1)
        self.assertEqual(result["status"], "applied")
        self.assertNotIn("reason", result)
        self.assertEqual(self.controller.posts, [("/actuator/rack4-gas_pump/command", {"value": 1})])

    def test_power_cut_with_cooling_on_is_applied_with_a_note(self):
        self.controller.plant["actuators"]["hvac"] = 1.0
        result = self.send("power_breaker", 1)
        self.assertEqual(result["status"], "applied")
        self.assertIn("hvac on rack 4 is on and cutting power stops its cooling", result["reason"])
        self.assertEqual(len(self.controller.posts), 1)

    def test_cooling_after_power_cut_is_applied_with_a_note(self):
        self.controller.plant["actuators"]["power_breaker"] = 1.0
        result = self.send("hvac", 1)
        self.assertIn("power_breaker on rack 4 has cut power, so hvac cannot cool", result["reason"])

    def test_unreadable_plant_blocks_nothing_it_cannot_classify(self):
        self.controller.plant = None
        self.assertEqual(self.send("alarm", 1)["status"], "applied")
        self.assertEqual(self.send("sprinkler", 1)["status"], "applied")

    def test_unreadable_sensors_block_risky_activation_only(self):
        self.controller.plant["readings_down"] = True
        self.assertIn("plant state could not be read", self.send("sprinkler", 1)["reason"])
        self.assertEqual(self.send("alarm", 1)["status"], "applied")
        self.assertEqual(self.send("gas_pump", 0)["status"], "applied")


if __name__ == "__main__":
    unittest.main()
