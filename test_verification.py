from copy import deepcopy
import json
import unittest
from unittest.mock import patch

from gateway import Gateway, Heartbeat, filtered_readings, json_response, open_gateway


class PlantFixture:
    def __init__(self):
        self.tick = 0
        self.version = 0
        self.posts = []
        self.ignored = set()
        self.drop_ack = set()
        self.fault_at = {}
        self.targets = {}
        self.power = lambda tick: (4.0, 4.0) if tick < 3 else (0.2, 0.2)
        self.stale = set()
        self.presence = 0.0
        self.presence_at = {}
        self.humidity = 45.0
        self.temperature = 24.0
        self.smoke = 0.0
        self.gas_agent = 0.0
        self.oxygen = 21.0
        self.co2 = 500.0
        self.fire = "none"
        self.stored_temperature = 24.0
        self.wetness = 0.0
        self.inventory = 30.0
        self.discharge = 0.0
        self.delivers_gas = True
        self.neighbour = None
        self.details = {
            f"rack1-{kind}": {"rack_id": 1, "actuator_type": kind, "commanded": 0,
                              "effective": 0, "health": 1, "faulted": False}
            for kind in ("alarm", "power_breaker", "sprinkler", "evac_light", "gas_pump", "door_lock", "hvac", "exhaust_fan")
        }

    def advance(self):
        self.tick += 1
        self.version += 1
        self.presence = self.presence_at.get(self.tick, self.presence)
        for name, (at, value) in self.targets.items():
            if self.tick >= at:
                self.details[name]["effective"] = value
            if self.fault_at.get(name) == self.tick:
                self.details[name].update(faulted=True, effective=0)
        demand = self.details["rack1-gas_pump"]["effective"] if self.delivers_gas else 0
        self.discharge = min(self.inventory, demand)
        self.inventory -= self.discharge

    def exchange(self, request, **_):
        if request.method == "POST":
            name = request.target.split("/")[2]
            value = json.loads(request.body)["value"]
            self.posts.append((self.tick, name, value))
            delay = 2 if name == "rack1-sprinkler" else 0
            if name not in self.ignored:
                self.details[name]["commanded"] = value
                self.targets[name] = (self.tick + delay + 1, value)
                self.version += 1
            if name in self.drop_ack:
                raise TimeoutError("response lost")
            return json_response({"status": "applied", "name": name, "value": value,
                                  "effective_value": 0, "pending_delay_steps": delay})
        if request.target == "/capabilities":
            return json_response({"racks": [1] if self.neighbour is None else [1, 2],
                                  "actuator_types": {state["actuator_type"]: {} for state in self.details.values()}})
        if request.target == "/actuators":
            return json_response({"details": self.details})
        if request.target == "/simulation/state":
            return json_response({"version": self.version, "fire_states": {"rack1": {"phase": self.fire}},
                                  "physical_state": {"rack1": {"wetness": self.wetness,
                                                               "workload": 4.0,
                                                               "agent_inventory": self.inventory,
                                                               "discharge": self.discharge,
                                                               "stored_temperature": self.stored_temperature}}})
        readings, quality = {}, {}
        for position, power in zip(("top", "bottom"), self.power(self.tick), strict=True):
            for kind, value in (("power", power), ("proximity", self.presence), ("humidity", self.humidity),
                                ("temperature", self.temperature), ("smoke", self.smoke), ("gas_agent", self.gas_agent),
                                ("oxygen", self.oxygen), ("co2", self.co2)):
                name = f"rack1-{position}-{kind}"
                readings[name] = value
                good = (self.tick, name) not in self.stale
                quality[name] = {"status": "good" if good else "stale",
                                 "sample_tick": self.tick if good else self.tick - 1}
        if self.neighbour is not None:
            for name, value in tuple(readings.items()):
                other = name.replace("rack1-", "rack2-", 1)
                kind = name.rsplit("-", 1)[-1]
                if self.neighbour.get(kind, value) is not None:
                    readings[other] = self.neighbour.get(kind, value)
                    quality[other] = {"status": "good", "sample_tick": self.tick}
        return json_response({"readings": readings, "quality": quality, "version": self.version,
                              "timestamp": str(self.tick), "merkle_root": "upstream-merkle-root"})


class VerificationTest(unittest.TestCase):
    def setUp(self):
        self.plant = PlantFixture()
        self.gateway = Gateway(("controller", 6060), "test-token", 1, 2, 30, False)
        self.heartbeat = self.gateway.heartbeat
        self.heartbeat.wait_after = lambda *_: self.tick()
        patcher = patch("gateway.send_to_datacenter", self.plant.exchange)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.heartbeat.collect()

    def tick(self):
        self.plant.advance()
        self.heartbeat.collect()

    def command(self, kind, value=1, *, http_sequence=None):
        return json.loads(self.gateway.handle(
            "POST", f"/actuator/rack1-{kind}/command", (("Authorization", "Bearer test-token"),),
            json.dumps({"value": value}).encode(), datacenter=("controller", 6060), timeout=35,
            http_sequence=http_sequence,
        ).body)

    def run_ticks(self, count):
        self.gateway.verify_cycle()
        for _ in range(count):
            self.tick()
            self.gateway.verify_cycle()

    def queue(self, kind, **options):
        if kind == "sprinkler":
            self.plant.fire = "flaming"
            self.heartbeat.collect()
        self.assertEqual(self.command(kind, **options)["status"], "queued")

    def verify_suppression(self, kind, **options):
        self.queue(kind, **options)
        name = f"rack1-{kind}"
        self.gateway.verify_cycle()
        for _ in range(20):
            watch = self.gateway.suppression_watches.get(name)
            if watch is not None and watch.activation is None and watch.stop is None:
                return
            self.tick()
            self.gateway.verify_cycle()
        self.fail(f"{name} did not verify")

    def test_independent_response_precedes_physical_verification(self):
        self.assertEqual(self.command("alarm")["effective_value"], 0)
        self.assertEqual(self.plant.tick, 0)
        job = self.gateway.pending["rack1-alarm"]
        self.assertIsNone(self.gateway.advance(job, self.heartbeat.current()))
        self.tick()
        self.assertTrue(self.gateway.advance(job, self.heartbeat.current()))

    def test_trace_links_internal_actions_and_background_verification_to_http(self):
        events = []
        self.gateway.trace = self.heartbeat.trace = lambda event, **data: events.append((event, data))
        self.verify_suppression("sprinkler", http_sequence=12)
        sent = [row for event, row in events if event == "controller_command_finished"]
        self.assertEqual([(row["http_sequence"], row["internal"], row["target"]) for row in sent], [
            (12, True, "/actuator/rack1-power_breaker/command"),
            (12, False, "/actuator/rack1-sprinkler/command"),
        ])

        self.command("alarm", http_sequence=13)
        job = self.gateway.pending["rack1-alarm"]
        self.tick()
        self.assertTrue(self.gateway.advance(job, self.heartbeat.current()))
        event, verified = events[-1]
        self.assertEqual((event, verified["action_id"], verified["http_sequence"], verified["outcome"]),
                         ("verification_finished", job.id, 13, "verified"))
        self.assertIn(verified["frame"], [row["frame"] for event, row in events if event == "heartbeat_snapshot"])

    def test_new_setpoint_replaces_pending_action_even_before_next_poll(self):
        self.command("alarm")
        self.command("alarm", 0)
        self.assertEqual([value for _, _, value in self.plant.posts], [1, 0])
        self.assertEqual(self.gateway.pending["rack1-alarm"].command.value, 0)

    def test_sprinkler_waits_for_breaker_two_valid_low_readings_and_own_effect(self):
        self.plant.power = lambda tick: (0.2, 0.5) if tick == 3 else ((4.0, 4.0) if tick < 3 else (0.2, 0.2))
        self.plant.stale.add((4, "rack1-top-power"))
        self.queue("sprinkler")
        self.assertEqual(self.plant.posts, [])
        self.run_ticks(8)
        self.assertIsNotNone(self.gateway.suppression_watches["rack1-sprinkler"].activation)
        self.run_ticks(1)
        self.assertEqual(self.plant.posts, [(0, "rack1-power_breaker", 1), (6, "rack1-sprinkler", 1)])
        self.assertEqual(self.plant.tick, 9)
        self.assertIsNone(self.gateway.suppression_watches["rack1-sprinkler"].activation)

    def test_sprinkler_rejects_no_fire_before_any_preconditioning(self):
        for phase in ("none", "suppressed", "burnt_out", None):
            with self.subTest(phase=phase):
                self.plant.fire = phase
                self.heartbeat.collect()
                self.assertIn("confirmed active fire", self.command("sprinkler")["reason"])
                self.assertEqual(self.plant.posts, [])

    def test_fire_going_out_cancels_queued_water_after_the_cut(self):
        self.queue("sprinkler")
        self.run_ticks(2)
        self.plant.fire = "suppressed"
        self.run_ticks(5)
        self.assertNotIn("rack1-sprinkler", self.gateway.suppression_orders)
        self.assertEqual(self.plant.posts, [(0, "rack1-power_breaker", 1)])

    def test_off_cancels_queued_water_and_its_breaker_retries(self):
        self.plant.ignored.add("rack1-power_breaker")
        self.queue("sprinkler")
        self.run_ticks(0)
        self.assertEqual(self.command("sprinkler", 0)["status"], "no_change")
        self.run_ticks(8)
        self.assertNotIn("rack1-sprinkler", self.gateway.suppression_orders)
        self.assertEqual(self.plant.posts, [(0, "rack1-power_breaker", 1)])

    def test_same_rack_command_can_run_while_water_is_queued(self):
        self.queue("sprinkler")
        self.run_ticks(0)
        self.assertEqual(self.command("alarm")["status"], "applied")
        self.assertEqual(self.plant.tick, 0)
        self.assertEqual(self.plant.posts, [(0, "rack1-power_breaker", 1), (0, "rack1-alarm", 1)])

    def test_water_waits_for_a_reserve_below_the_damage_threshold(self):
        self.plant.power = lambda _: (0.44, 0.44)
        self.queue("sprinkler")
        self.run_ticks(4)
        self.assertEqual(self.plant.posts, [(0, "rack1-power_breaker", 1)])
        self.plant.power = lambda _: (0.35, 0.35)
        self.run_ticks(2)
        self.assertEqual(self.plant.posts[-1], (6, "rack1-sprinkler", 1))

    def test_failed_breaker_is_requeued_twice_and_water_never_sent(self):
        self.plant.ignored.add("rack1-power_breaker")
        self.queue("sprinkler")
        self.run_ticks(7)
        self.assertNotIn("rack1-sprinkler", self.gateway.suppression_orders)
        self.assertEqual(self.plant.posts, [(0, "rack1-power_breaker", 1), (2, "rack1-power_breaker", 1),
                                            (4, "rack1-power_breaker", 1)])

    def test_sprinkler_adopts_an_in_flight_breaker_command(self):
        self.assertEqual(self.command("power_breaker")["status"], "applied")
        self.verify_suppression("sprinkler")
        self.assertEqual([name for _, name, _ in self.plant.posts], ["rack1-power_breaker", "rack1-sprinkler"])

    def test_lost_breaker_ack_is_reconciled_before_any_resend(self):
        self.plant.drop_ack.add("rack1-power_breaker")
        self.verify_suppression("sprinkler")
        self.assertEqual([name for _, name, _ in self.plant.posts], ["rack1-power_breaker", "rack1-sprinkler"])

    def test_occupied_rack_requires_working_light_before_automatic_cut(self):
        self.plant.presence = 1
        self.heartbeat.collect()
        self.verify_suppression("sprinkler")
        self.assertEqual(self.plant.posts[:2], [(0, "rack1-evac_light", 1), (1, "rack1-power_breaker", 1)])

    def test_occupied_rack_does_not_cut_power_when_light_fails(self):
        self.plant.presence = 1
        self.plant.ignored.add("rack1-evac_light")
        self.heartbeat.collect()
        self.assertEqual(self.command("power_breaker")["status"], "blocked")
        self.assertEqual({name for _, name, _ in self.plant.posts}, {"rack1-evac_light"})

    def test_breaker_fault_during_sprinkler_ramp_requests_shutdown(self):
        self.plant.fault_at["rack1-power_breaker"] = 5
        self.queue("sprinkler")
        self.run_ticks(5)
        self.assertEqual(self.plant.posts[-1], (5, "rack1-sprinkler", 0))

    def test_breaker_drift_after_sprinkler_verification_stops_water_before_restore(self):
        events = []
        self.gateway.trace = lambda event, **data: events.append((event, data))
        self.verify_suppression("sprinkler", http_sequence=12)
        self.plant.power = lambda _: (0.2, 0.51)
        self.tick()
        # An unrelated, blocking request can hold the rack lock during the safety stop.
        with self.gateway.rack_locks[1]:
            self.gateway.check_suppressions()
        self.assertEqual(self.plant.posts[-1], (self.plant.tick, "rack1-sprinkler", 0))
        self.assertEqual(self.plant.details["rack1-power_breaker"]["commanded"], 1)
        self.assertEqual(self.plant.details["rack1-sprinkler"]["effective"], 1)
        self.assertEqual(self.command("sprinkler")["status"], "blocked")
        self.assertEqual(self.command("power_breaker", 0)["status"], "blocked")
        for _ in range(3):
            self.tick()
            self.gateway.check_suppressions()
        self.assertNotIn("rack1-sprinkler", self.gateway.suppression_watches)
        confirmed, = [row for event, row in events if event == "suppression_stop_confirmed"]
        self.assertEqual(confirmed["activation_http_sequence"], 12)
        self.assertEqual(self.command("power_breaker", 0)["status"], "applied")
        self.assertEqual([value for _, name, value in self.plant.posts if name == "rack1-sprinkler"], [1, 0])

    def test_missing_telemetry_requests_a_stop_and_waits_for_physical_confirmation(self):
        self.verify_suppression("sprinkler")
        self.heartbeat.last_tick_at -= 3 * self.heartbeat.interval
        self.plant.drop_ack.add("rack1-sprinkler")
        self.gateway.check_suppressions()
        self.assertEqual(self.plant.posts[-1], (self.plant.tick, "rack1-sprinkler", 0))
        self.gateway.check_suppressions()
        self.assertIn("rack1-sprinkler", self.gateway.suppression_watches)
        self.assertEqual(self.command("power_breaker", 0)["status"], "blocked")
        for _ in range(3):
            self.tick()
            self.gateway.check_suppressions()
        self.assertNotIn("rack1-sprinkler", self.gateway.suppression_watches)
        self.assertEqual([value for _, name, value in self.plant.posts if name == "rack1-sprinkler"], [1, 0])

    def test_safety_stop_retries_when_fresh_telemetry_still_shows_water_on(self):
        self.verify_suppression("sprinkler")
        self.plant.ignored.add("rack1-sprinkler")
        self.plant.power = lambda _: (0.7, 0.7)
        self.tick()
        self.gateway.check_suppressions()
        self.plant.ignored.clear()
        for _ in range(12):
            self.tick()
            self.gateway.check_suppressions()
        self.assertEqual([value for _, name, value in self.plant.posts if name == "rack1-sprinkler"], [1, 0, 0])
        self.assertNotIn("rack1-sprinkler", self.gateway.suppression_watches)

    def test_safety_stop_uses_an_existing_off_command(self):
        self.verify_suppression("sprinkler")
        off_at = self.plant.tick
        self.assertEqual(self.command("sprinkler", 0)["status"], "applied")
        self.plant.power = lambda _: (0.8, 0.8)
        self.tick()
        self.gateway.check_suppressions()
        self.assertEqual(self.command("sprinkler", 0)["status"], "no_change")
        self.assertEqual([value for _, name, value in self.plant.posts if name == "rack1-sprinkler"], [1, 0])
        self.assertEqual(self.command("power_breaker", 0)["status"], "blocked")
        self.run_ticks(2)
        self.assertEqual(self.command("power_breaker", 0)["status"], "applied")
        self.assertEqual(self.plant.posts[-1], (off_at + 3, "rack1-power_breaker", 0))

    def test_missing_breaker_details_do_not_bypass_restore_interlock(self):
        self.verify_suppression("sprinkler")
        self.plant.details.pop("rack1-power_breaker")
        self.plant.targets.pop("rack1-power_breaker")
        self.tick()
        self.assertEqual(self.command("power_breaker", 0)["status"], "blocked")
        self.gateway.check_suppressions()
        self.assertEqual(self.plant.posts[-1], (self.plant.tick, "rack1-sprinkler", 0))

    def test_gas_stops_when_the_rack_becomes_occupied_after_verification(self):
        self.verify_suppression("gas_pump")
        self.plant.presence = 0.6
        self.tick()
        self.gateway.check_suppressions()
        self.assertEqual(self.plant.posts[-1], (self.plant.tick, "rack1-gas_pump", 0))
        self.assertEqual(self.command("exhaust_fan")["status"], "blocked")
        self.tick()
        self.gateway.check_suppressions()
        self.assertNotIn("rack1-gas_pump", self.gateway.suppression_watches)
        self.assertEqual(self.command("exhaust_fan")["status"], "applied")

    def test_gas_blocks_before_preconditioning_when_neighbour_is_occupied_or_unknown(self):
        self.heartbeat.capabilities["racks"] = [1, 2]
        for proximity in (0.7, None):
            with self.subTest(proximity=proximity):
                self.plant.neighbour = {"proximity": proximity}
                self.tick()
                self.assertIn("neighbouring rack 2", self.command("gas_pump")["reason"])
                self.assertEqual(self.plant.posts, [])

    def test_gas_stops_when_neighbour_becomes_occupied_after_verification(self):
        self.plant.neighbour = {"proximity": 0}
        self.heartbeat.capabilities["racks"] = [1, 2]
        self.tick()
        self.verify_suppression("gas_pump")
        self.plant.neighbour["proximity"] = 0.6
        self.tick()
        self.gateway.check_suppressions()
        self.assertEqual(self.plant.posts[-1], (self.plant.tick, "rack1-gas_pump", 0))
        self.assertTrue(all(name.startswith("rack1-") for _, name, _ in self.plant.posts))

    def test_gas_blocks_empty_inventory_without_preconditioning(self):
        self.plant.inventory = 0
        self.heartbeat.collect()
        self.assertIn("inventory", self.command("gas_pump")["reason"])
        self.assertEqual(self.plant.posts, [])

    def test_new_alarm_off_cancels_queued_gas_even_if_alarm_is_already_off(self):
        self.queue("gas_pump")
        self.assertEqual(self.command("alarm", 0)["status"], "no_change")
        self.run_ticks(5)
        self.assertNotIn("rack1-gas_pump", self.gateway.suppression_orders)
        self.assertEqual(self.plant.posts, [])

    def test_gas_without_discharge_never_verifies_and_is_stopped(self):
        self.plant.delivers_gas = False
        self.queue("gas_pump")
        self.run_ticks(5)
        self.assertEqual(self.plant.details["rack1-gas_pump"]["effective"], 1)
        self.assertIsNotNone(self.gateway.suppression_watches["rack1-gas_pump"].activation)
        self.run_ticks(30)
        self.assertNotIn("rack1-gas_pump", self.gateway.suppression_watches)
        self.assertEqual([value for _, name, value in self.plant.posts if name == "rack1-gas_pump"], [1, 0])

    def test_failed_safety_stop_resumes_when_the_controller_recovers(self):
        self.verify_suppression("gas_pump")
        self.plant.ignored.add("rack1-gas_pump")
        self.plant.presence = 1
        self.run_ticks(1)
        watch = self.gateway.suppression_watches["rack1-gas_pump"]
        with self.assertLogs("gateway", level="WARNING"):
            for _ in range(40):
                self.run_ticks(1)
                if watch.stop_failed:
                    break
        self.assertTrue(watch.stop_failed)
        self.plant.ignored.clear()
        self.run_ticks(8)
        self.assertNotIn("rack1-gas_pump", self.gateway.suppression_watches)
        self.assertEqual(self.plant.details["rack1-gas_pump"]["effective"], 0)

    def test_power_restore_requires_dry_rack_after_verified_water_stop(self):
        self.plant.details["rack1-power_breaker"].update(commanded=1, effective=1)
        for wetness in (0.4, 0.5, None):
            with self.subTest(wetness=wetness):
                self.plant.wetness = wetness
                self.tick()
                self.assertIn("dry rack", self.command("power_breaker", 0)["reason"])
        self.assertEqual(self.plant.posts, [])
        self.plant.wetness = 0.399
        self.tick()
        self.assertEqual(self.command("power_breaker", 0)["status"], "applied")

    def test_restore_rechecks_hvac_policy_before_it_can_resume(self):
        self.plant.details["rack1-power_breaker"].update(commanded=1, effective=1)
        self.plant.details["rack1-hvac"].update(commanded=1, effective=1)
        self.plant.smoke = 25
        self.tick()
        self.assertIn("resume HVAC", self.command("power_breaker", 0)["reason"])
        self.assertEqual(self.plant.posts, [])
        # An ACK for HVAC off alone does not establish that the fan has stopped.
        self.assertEqual(self.command("hvac", 0)["status"], "applied")
        self.assertIn("resume HVAC", self.command("power_breaker", 0)["reason"])
        self.tick()
        self.assertEqual(self.command("power_breaker", 0)["status"], "applied")

    def test_last_egress_signal_stays_on_while_neighbour_has_an_unsafe_atmosphere(self):
        self.plant.neighbour = {"gas_agent": 11}
        self.heartbeat.capabilities["racks"] = [1, 2]
        for kind in ("alarm", "evac_light"):
            self.plant.details[f"rack1-{kind}"].update(commanded=1, effective=1)
        self.tick()
        self.assertEqual(self.command("alarm", 0)["status"], "applied")
        # The cached alarm is still effective, but its OFF has already been sent.
        self.assertIn("rack 2", self.command("evac_light", 0)["reason"])
        self.assertEqual([name for _, name, _ in self.plant.posts], ["rack1-alarm"])
        self.plant.neighbour["gas_agent"] = 0
        self.tick()
        self.assertEqual(self.command("evac_light", 0)["status"], "applied")

    def test_cached_breaker_on_cannot_hide_pending_restore(self):
        self.plant.details["rack1-power_breaker"].update(commanded=1, effective=1)
        self.plant.power = lambda _: (0.2, 0.2)
        self.tick()
        self.tick()
        self.command("power_breaker", 0)
        self.queue("sprinkler")
        self.run_ticks(5)
        self.assertEqual(self.plant.posts, [(2, "rack1-power_breaker", 0)])

    def test_no_power_restore_while_sprinkler_is_still_effective(self):
        self.plant.details["rack1-sprinkler"].update(commanded=1, effective=0.7)
        self.heartbeat.collect()
        self.assertEqual(self.command("power_breaker", 0)["status"], "blocked")
        self.assertEqual(self.plant.posts, [])

    def test_power_restore_replies_immediately_during_sprinkler_stop(self):
        self.plant.details["rack1-power_breaker"].update(commanded=1, effective=1)
        self.plant.details["rack1-sprinkler"].update(commanded=1, effective=0.7)
        self.heartbeat.collect()
        self.command("sprinkler", 0)
        self.assertEqual(self.command("power_breaker", 0)["status"], "blocked")
        self.assertEqual(self.plant.tick, 0)
        self.run_ticks(3)
        self.assertEqual(self.command("power_breaker", 0)["status"], "applied")
        self.assertEqual(self.plant.posts, [(0, "rack1-sprinkler", 0), (3, "rack1-power_breaker", 0)])

    def test_gas_waits_for_egress_before_stopping_exhaust_and_discharging(self):
        self.plant.details["rack1-door_lock"].update(commanded=1, effective=1)
        self.plant.details["rack1-exhaust_fan"].update(commanded=1, effective=1)
        self.plant.presence = 1
        self.plant.presence_at[5] = 0
        self.plant.fire = "flaming"
        self.heartbeat.collect()
        self.verify_suppression("gas_pump")
        self.assertEqual(self.plant.posts, [(0, "rack1-door_lock", 0), (1, "rack1-alarm", 1),
                                            (2, "rack1-evac_light", 1), (6, "rack1-exhaust_fan", 0),
                                            (7, "rack1-gas_pump", 1)])

    def test_gas_keeps_exhaust_running_while_occupancy_is_unconfirmed(self):
        self.plant.presence = 1
        self.plant.details["rack1-exhaust_fan"].update(commanded=1, effective=1)
        self.heartbeat.collect()
        self.queue("gas_pump")
        self.run_ticks(5)
        self.gateway.suppression_orders["rack1-gas_pump"].deadline = 0
        self.gateway.verify_cycle()
        self.assertNotIn("rack1-gas_pump", self.gateway.suppression_orders)
        self.assertEqual([name for _, name, _ in self.plant.posts], ["rack1-alarm", "rack1-evac_light"])

    def test_exhaust_blocks_active_gas_and_hot_dry_residue(self):
        self.plant.details["rack1-gas_pump"].update(commanded=1, effective=1)
        self.heartbeat.collect()
        self.assertIn("gas_pump has not been physically confirmed off", self.command("exhaust_fan")["reason"])
        self.plant.details["rack1-gas_pump"].update(commanded=0, effective=0)
        self.plant.fire = "suppressed"
        self.plant.stored_temperature = 90
        self.heartbeat.collect()
        self.assertIn("cool or wet", self.command("exhaust_fan")["reason"])
        self.assertEqual(self.plant.posts, [])
        self.plant.wetness = 0.4
        self.heartbeat.collect()
        self.assertEqual(self.command("exhaust_fan")["status"], "applied")

    def test_hvac_and_egress_shutdown_enforce_fresh_sensor_thresholds(self):
        self.plant.smoke = 25
        self.heartbeat.collect()
        self.assertIn("smoke", self.command("hvac")["reason"])
        self.plant.smoke = 0
        self.plant.gas_agent = 0.25
        self.heartbeat.collect()
        self.assertIn("gas_agent", self.command("hvac")["reason"])
        self.plant.details["rack1-alarm"].update(commanded=1, effective=1)
        self.plant.oxygen = 13.9
        self.heartbeat.collect()
        self.assertIn("oxygen", self.command("alarm", 0)["reason"])
        self.assertEqual(self.plant.posts, [])
        self.plant.oxygen = 14
        self.heartbeat.collect()
        self.assertEqual(self.command("alarm", 0)["status"], "applied")

    def test_recommendations_are_returned_with_a_successful_command(self):
        self.plant.fire = "flaming"
        self.heartbeat.collect()
        result = self.command("hvac")
        self.assertEqual(result["status"], "applied")
        self.assertIn("active or unverified fire", result["reason"])

    def test_heartbeat_ignores_mixed_versions(self):
        read = self.heartbeat.plant.read

        def bump_version(path):
            if path == "/actuators":
                self.plant.advance()
            return read(path)

        with patch.object(self.heartbeat.plant, "read", bump_version):
            self.heartbeat.collect()
        self.assertEqual(self.heartbeat.current().tick, 0)
        self.heartbeat.collect()
        self.assertEqual(self.heartbeat.current().tick, 1)

    def test_heartbeat_retries_a_mixed_version_before_the_next_poll(self):
        with (patch.object(self.heartbeat, "collect", side_effect=[False, True]) as collect,
              patch.object(self.heartbeat.stopped, "is_set", side_effect=[False, True]),
              patch.object(self.heartbeat.stopped, "wait", return_value=False) as wait):
            self.heartbeat.run()
        self.assertEqual(collect.call_count, 2)
        self.assertLess(wait.call_args_list[0].args[0], self.heartbeat.interval)

    def test_filter_changes_isolated_outlier_but_preserves_fire_rise_and_power(self):
        for _ in range(3):
            self.tick()
        self.plant.humidity = 85
        self.plant.temperature = 120
        self.plant.power = lambda _: (5, 5)
        self.tick()
        raw = deepcopy(self.heartbeat.current().sensors)
        response = filtered_readings("/sensors/readings?rack_id=1", self.heartbeat.frames())
        payload = json.loads(response.body)
        self.assertEqual(payload["readings"]["rack1-top-humidity"], 45)
        self.assertEqual(payload["readings"]["rack1-top-temperature"], 120)
        self.assertEqual(payload["readings"]["rack1-top-power"], 5)
        self.assertEqual(set(payload["smoothed_sensors"]), {"rack1-top-humidity", "rack1-bottom-humidity"})
        self.assertEqual(self.heartbeat.current().sensors, raw)
        self.assertNotIn("merkle_root", payload)

    def test_open_gateway_smooths_agent_reads_by_default(self):
        with (patch.object(Heartbeat, "run"),
              open_gateway(datacenter=("controller", 6060), token="test-token", tick_hz=1,
                           timeout=2, verification_timeout=30) as handler):
            heartbeat = handler.__self__.heartbeat
            for _ in range(4):
                heartbeat.collect()
                self.plant.advance()
            self.plant.humidity = 85
            heartbeat.collect()
            result = handler("GET", "/sensors/readings?rack_id=1", (("Authorization", "Bearer test-token"),),
                             b"", datacenter=("controller", 6060), timeout=35)
            readings = json.loads(result.body)
            self.assertEqual(readings["readings"]["rack1-top-humidity"], 45)
            self.assertEqual(heartbeat.current().sensor("rack1-top-humidity"), 85)


if __name__ == "__main__":
    unittest.main()
