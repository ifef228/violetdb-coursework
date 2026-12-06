import unittest
from unittest.mock import patch

from violetdb_sim.model import Config, Simulation, _Job


class RequestRouteTests(unittest.TestCase):
    def test_demo_launches_one_selected_request_and_ends_without_an_idle_deadline(self):
        for request_type in ("read", "write"):
            with self.subTest(request_type=request_type):
                simulation = Simulation(Config(mode="pair", demo_requests=request_type))
                while not simulation.finished:
                    simulation.step()

                (route,) = simulation.summary()["request_routes"]
                self.assertEqual(route["read"], request_type == "read")
                self.assertIn("success", [event["stage"] for event in route["events"]])
                self.assertLess(simulation.now, 2)

    def test_demo_keeps_late_write_events_after_client_deadline(self):
        simulation = Simulation(Config(
            mode="pair", demo_requests="write", net_latency_ms=1100, disk_queue_limit=0,
        ))
        while not simulation.finished:
            simulation.step()

        (route,) = simulation.summary()["request_routes"]
        stages = [event["stage"] for event in route["events"]]
        self.assertLess(stages.index("timeout"), stages.index("commit"))
        self.assertGreater(simulation.now, 2)

    def test_disk_admission_on_read_only_applies_to_cache_misses(self):
        for cache_draw, outcome in ((0.1, "success"), (0.9, "overloaded")):
            with self.subTest(outcome=outcome):
                simulation = Simulation(Config(mode="pair", demo_requests="read", disk_queue_limit=0))
                disk = simulation._nodes[1].disk
                disk.submit(_Job("flush", 2, 0, lambda _completed: None, byte_count=16 * 1024**2))
                with patch.object(simulation._cache_rng, "random", return_value=cache_draw):
                    while not simulation.finished:
                        simulation.step()

                summary = simulation.summary()
                (route,) = summary["request_routes"]
                stages = [event["stage"] for event in route["events"]]
                self.assertIn(outcome, stages)
                self.assertNotIn("disk_wait", stages)
                self.assertEqual(summary["shards"][0]["overload_rejections"], int(outcome == "overloaded"))
                self.assertEqual(summary["shards"][0]["timeouts"], 0)

    def test_pair_mode_only_creates_one_read_and_one_write(self):
        simulation = Simulation(Config(mode="pair", rate=10_000, trace=True))
        while not simulation.finished:
            simulation.step()

        arrivals = [event for event in simulation.trace if event["event"] == "arrival"]
        self.assertEqual([(event["request_id"], event["read"]) for event in arrivals], [(1, True), (2, False)])
        routes = simulation.summary()["request_routes"]
        self.assertEqual([route["id"] for route in routes], [1, 2])
        self.assertTrue(all(any(event["stage"] == "success" for event in route["events"]) for route in routes))

    def test_routes_show_write_quorum_and_read_barrier(self):
        simulation = Simulation(Config(rate=200, duration_s=1, seed=17))
        while not simulation.finished:
            simulation.step()

        routes = simulation.summary()["request_routes"]
        self.assertLessEqual(len(routes), 24)
        for read, path in (
            (False, ("arrival", "gateway_done", "disk_started", "wal_saved",
                     "replication_send", "replication_deliver", "ack", "commit", "apply", "success")),
            (True, ("arrival", "gateway_done", "read_probe", "read_probe_deliver",
                    "read_ack", "read_barrier", "success")),
        ):
            route = next(route for route in routes if route["read"] is read)
            remaining = iter(event["stage"] for event in route["events"])
            for expected in path:
                self.assertIn(expected, remaining)
            times = [event["time_s"] for event in route["events"]]
            self.assertEqual(times, sorted(times))

    def test_first_write_route_is_retained_and_shows_commit_after_timeout(self):
        simulation = Simulation(Config(
            rate=20,
            read_fraction=0,
            shard_weights=(1, 0, 0),
            net_latency_ms=1100,
            duration_s=4,
            seed=17,
        ))
        simulation.step()
        first_snapshot = simulation.snapshot()["request_routes"][0]
        self.assertEqual(first_snapshot["id"], 1)
        while not simulation.finished:
            simulation.step()

        routes = simulation.summary()["request_routes"]
        self.assertGreater(len(routes), 1)
        self.assertLessEqual(len(routes), 4)
        self.assertEqual(routes[0]["id"], first_snapshot["id"])
        final_stages = [event["stage"] for event in routes[0]["events"]]
        self.assertLess(final_stages.index("timeout"), final_stages.index("commit"))
        self.assertNotIn("success", final_stages)
        self.assertNotIn("timeout", [event["stage"] for event in first_snapshot["events"]])
