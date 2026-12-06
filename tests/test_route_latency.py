import unittest
from collections import defaultdict
from statistics import median, quantiles
from unittest.mock import patch

from violetdb_sim.model import Config, Simulation


class RouteLatencyTests(unittest.TestCase):
    def assert_tail_percentiles(self, stats, samples):
        self.assertEqual(stats["count"], len(samples))
        percentiles = quantiles(samples, n=1000, method="inclusive") if len(samples) > 1 else None
        for name, per_mille in (("p95_ms", 950), ("p99_ms", 990), ("p999_ms", 999)):
            if not samples:
                self.assertIsNone(stats[name])
            else:
                expected = percentiles[per_mille - 1] if percentiles else samples[0]
                self.assertAlmostEqual(stats[name], expected)

    def test_percentiles_use_the_route_stage_boundaries(self):
        config = Config(mode="pair", fsync_mean_ms=20)
        simulation = Simulation(config)
        with patch.object(simulation._cache_rng, "random", return_value=0.9):
            while not simulation.finished:
                simulation.step()

        snapshot = simulation.summary()
        rows = {
            row["request_type"]: row["stages"]
            for row in snapshot["route_latency"]
            if row["shard_id"] == 1
        }
        for route in snapshot["request_routes"]:
            stages = rows["read" if route["read"] else "write"]
            events = route["events"]
            routing = next(event["time_s"] for event in events if event["stage"] == "gateway_start")
            dispatch = next(event["time_s"] for event in events if event["stage"] == "gateway_done")
            response = next(event["time_s"] for event in events if event["stage"] == "success")
            self.assertEqual(stages["N1"], {"p50_ms": None, "count": 0})
            disk_kind = "read" if route["read"] else "fsync"
            leader_disk = [
                event for event in events
                if event["to_id"] == "N1" and event.get("detail") == disk_kind
            ]
            disk_enqueue = next(event["time_s"] for event in leader_disk
                                if event["stage"] in {"disk_wait", "disk_started"})
            disk_start = next(event["time_s"] for event in leader_disk if event["stage"] == "disk_started")
            disk_done = next(event["time_s"] for event in leader_disk if event["stage"] == "disk_done")
            for stage, duration_ms in (
                ("gateway", (dispatch - route["created_s"]) * 1000),
                ("leader_disk", (disk_done - disk_enqueue) * 1000),
                ("client", (response - route["created_s"]) * 1000),
            ):
                self.assertEqual(stages[stage]["count"], 1)
                for percentile in ("p50_ms", "p95_ms", "p99_ms", "p999_ms"):
                    self.assertAlmostEqual(stages[stage][percentile], duration_ms)
            self.assertAlmostEqual(stages["gateway"]["p50_wait_ms"], (routing - route["created_s"]) * 1000)
            self.assertAlmostEqual(stages["gateway"]["p50_service_ms"], (dispatch - routing) * 1000)
            self.assertAlmostEqual(stages["leader_disk"]["p50_wait_ms"], (disk_start - disk_enqueue) * 1000)
            self.assertAlmostEqual(stages["leader_disk"]["p50_service_ms"], (disk_done - disk_start) * 1000)
            if route["read"]:
                self.assertGreater(disk_start, disk_enqueue)

            for peer in ("N2", "N3"):
                if route["read"]:
                    received = next(event["time_s"] for event in events
                                    if event["stage"] == "read_probe_deliver" and event["to_id"] == peer)
                    started = next(event["time_s"] for event in events
                                   if event["stage"] == "read_ack_send" and event["from_id"] == peer)
                    acknowledged = next(event["time_s"] for event in events
                                        if event["stage"] == "read_ack" and event["from_id"] == peer)
                    completed = acknowledged - config.net_latency_ms / 1000
                else:
                    received = next(event["time_s"] for event in events
                                    if event["stage"] == "replication_deliver" and event["to_id"] == peer)
                    started = next(event["time_s"] for event in events
                                   if event["stage"] == "disk_started" and event["to_id"] == peer)
                    completed = next(event["time_s"] for event in events
                                     if event["stage"] == "wal_saved" and event["to_id"] == peer)
                self.assertAlmostEqual(stages[peer]["p50_wait_ms"], (started - received) * 1000)
                self.assertAlmostEqual(stages[peer]["p50_service_ms"], (completed - started) * 1000)
                self.assertEqual(stages[peer]["count"], 1)
                for percentile in ("p50_ms", "p95_ms", "p99_ms", "p999_ms"):
                    self.assertAlmostEqual(stages[peer][percentile], (completed - received) * 1000)

    def test_read_cache_hits_have_no_leader_disk_sample(self):
        simulation = Simulation(Config(mode="pair", demo_requests="read"))
        with patch.object(simulation._cache_rng, "random", return_value=0.1):
            while not simulation.finished:
                simulation.step()
        stages = next(
            row["stages"] for row in simulation.summary()["route_latency"]
            if row["shard_id"] == 1 and row["request_type"] == "read"
        )
        self.assertEqual(stages["leader_disk"], {"p50_ms": None, "count": 0})
        self.assertEqual(stages["client"]["count"], 1)

    def test_client_percentiles_cover_all_matching_completions_in_rolling_window(self):
        simulation = Simulation(Config(rate=80, warmup_s=1, duration_s=15.5, trace=True))
        while not simulation.finished:
            simulation.step()

        snapshot = simulation.summary()
        self.assertEqual(snapshot["route_latency_window_s"], 10)
        arrivals = {
            event["request_id"]: event
            for event in simulation.trace
            if event["event"] == "arrival"
        }
        completions = [
            event for event in simulation.trace
            if event["event"] == "client_success" and 5.5 <= event["time_s"] < 15.5
        ]
        self.assertGreater(len(completions), len(snapshot["request_routes"]))
        for row in snapshot["route_latency"]:
            samples = []
            for completion in completions:
                arrival = arrivals[completion["request_id"]]
                if arrival["shard_id"] == row["shard_id"] and arrival["read"] == (row["request_type"] == "read"):
                    samples.append((completion["time_s"] - arrival["time_s"]) * 1000)
            client = row["stages"]["client"]
            self.assert_tail_percentiles(client, samples)
            self.assertAlmostEqual(client["p50_ms"], median(samples))

    def test_client_latency_history_matches_responses_in_each_full_second(self):
        simulation = Simulation(Config(rate=80, warmup_s=1.5, duration_s=15.5, trace=True))
        while not simulation.finished:
            simulation.step()

        arrivals = {}
        samples = defaultdict(list)
        for event in simulation.trace:
            if event["event"] == "arrival":
                arrivals[event["request_id"]] = event
            elif event["event"] == "client_success" and 2 <= event["time_s"] < 15:
                arrival = arrivals[event["request_id"]]
                if arrival["time_s"] >= 1.5:
                    request_type = "read" if arrival["read"] else "write"
                    key = (arrival["shard_id"], request_type, int(event["time_s"]))
                    samples[key].append((event["time_s"] - arrival["time_s"]) * 1000)

        rows = simulation.summary()["client_latency_by_second"]
        self.assertEqual(
            {(row["shard_id"], row["request_type"]) for row in rows},
            {(shard, request_type) for shard in (1, 2, 3) for request_type in ("read", "write")},
        )
        for row in rows:
            self.assertEqual([point["second"] for point in row["points"]], list(range(2, 15)))
            for point in row["points"]:
                key = (row["shard_id"], row["request_type"], point["second"])
                self.assert_tail_percentiles(point, samples[key])

    def test_client_latency_history_keeps_a_completed_second_followed_by_idle_seconds(self):
        simulation = Simulation(Config(rate=0, duration_s=3))
        simulation._arrive_request(1, False)
        while not simulation.finished:
            simulation.step()

        write_latency = next(
            row for row in simulation.summary()["client_latency_by_second"]
            if row["shard_id"] == 1 and row["request_type"] == "write"
        )
        self.assertEqual(
            [(point["second"], point["count"]) for point in write_latency["points"]],
            [(0, 1), (1, 0), (2, 0)],
        )
        for point in write_latency["points"][1:]:
            self.assert_tail_percentiles(point, [])
