import unittest

from violetdb_sim.model import Config, Simulation, _COMPLETION, _Job, _SECOND


class ModelTests(unittest.TestCase):
    def test_equal_time_events_run_in_priority_and_fifo_order(self):
        simulation = Simulation(Config(rate=0, duration_s=1))
        observed = []
        simulation._schedule(1, 3, observed.append, "arrival")
        simulation._schedule(1, 2, observed.append, "deadline")
        simulation._schedule(1, 1, observed.append, "first response")
        simulation._schedule(1, 1, observed.append, "second response")
        simulation.step()
        self.assertEqual(observed, ["first response", "second response", "deadline", "arrival"])

    def test_utilization_counts_channel_seconds_inside_observation_window(self):
        simulation = Simulation(Config(rate=0, duration_s=4, warmup_s=1))
        gateway = simulation._gateway
        simulation._duration = lambda _job: 2 * _SECOND
        for start in (0, _SECOND):
            job = _Job("route", 1, start, lambda _finished: None)
            simulation._schedule(start, _COMPLETION, gateway.submit, job)
        while not simulation.finished:
            simulation.step()

        snapshot = simulation.summary()
        self.assertEqual(snapshot["observation"], {"start_s": 1, "end_s": 4, "elapsed_s": 3})
        self.assertEqual(snapshot["gateway"]["busy_channel_s"], 3)
        self.assertEqual(snapshot["gateway"]["capacity_channel_s"], 6)
        self.assertEqual(snapshot["gateway"]["utilization"], 0.5)

    def test_traffic_points_use_actual_events_in_complete_seconds(self):
        simulation = Simulation(Config(rate=100, duration_s=3.25, trace=True))
        while not simulation.finished:
            simulation.step()

        points = simulation.summary()["traffic_by_second"]
        self.assertEqual([point["second"] for point in points], [0, 1, 2])
        for point in points:
            second = point["second"]
            for field, event_name in (("arrived", "arrival"), ("successful", "client_success")):
                expected = [0, 0, 0]
                for event in simulation.trace:
                    if event["event"] == event_name and second <= event["time_s"] < second + 1:
                        expected[event["shard_id"] - 1] += 1
                self.assertEqual(point[field], expected)

    def test_writes_answer_after_quorum_and_horizon_stops_arrivals(self):
        simulation = Simulation(Config(rate=1000, duration_s=0.2, read_fraction=0, trace=True))
        while not simulation.finished:
            simulation.step()

        committed = set()
        successful = set()
        for event in simulation.trace:
            if event["event"] == "commit":
                self.assertGreaterEqual(event["copies"], 2)
                committed.add(event["request_id"])
            if event["event"] == "client_success":
                request = event["request_id"]
                self.assertIn(request, committed)
                self.assertNotIn(request, successful)
                successful.add(request)
            if event["event"] == "arrival":
                self.assertLess(event["time_s"], 0.2)
        self.assertGreater(len(successful), 10)

    def test_shared_disk_keeps_active_completion_and_updates_next_service(self):
        simulation = Simulation(Config(
            rate=900,
            read_fraction=0,
            duration_s=1.5,
            memtable_mib=4 / 1024,
            disk_bandwidth_mib_s=0.25,
            trace=True,
        ))
        disk = simulation._nodes[1].disk
        while not simulation.finished:
            simulation.step()
            if disk.current and disk.current.kind == "compaction":
                break
        self.assertFalse(simulation.finished, "compaction must start during the arrival window")
        active = disk.current
        before = disk.snapshot()["current"]
        paused_at = simulation.now
        simulation.patch({"disk_bandwidth_mib_s": 0.5})
        self.assertEqual(simulation.now, paused_at)
        self.assertIs(disk.current, active)
        self.assertEqual(disk.snapshot()["current"]["finish_s"], before["finish_s"])
        while not simulation.finished:
            simulation.step()

        start, finish = before["start_s"], before["finish_s"]
        self.assertAlmostEqual(finish - start, 0.125)
        self.assertTrue(any(
            event["event"] == "disk_start" and event["node_id"] == 2
            and event["start_s"] < finish and event["finish_s"] > start
            for event in simulation.trace
        ), "N2 should serve operations while N1 is compacting")
        self.assertTrue(any(
            event["event"] == "disk_done" and event["node_id"] == 1
            and event["kind"] == "fsync" and event["shard_id"] != before["shard_id"]
            and event["start_s"] >= finish
            and event["start_s"] - event["wait_ms"] / 1000 < finish
            for event in simulation.trace
        ), "the compaction should hold up another replica on N1")
        following = next(
            event for event in simulation.trace
            if event["event"] == "disk_start" and event["node_id"] == 1
            and event["kind"] == "compaction" and event["start_s"] > start
        )
        self.assertAlmostEqual(following["finish_s"] - following["start_s"], 0.0625)

    def test_disk_admission_rejects_excess_writes_before_assigning_log_indexes(self):
        simulation = Simulation(Config(
            rate=4000,
            read_fraction=0,
            shard_weights=(1, 0, 0),
            duration_s=0.05,
            fsync_mean_ms=5,
            disk_queue_limit=2,
            trace=True,
        ))
        disk = simulation._nodes[1].disk
        while not simulation.finished:
            simulation.step()
            self.assertLessEqual(disk.snapshot()["queued"], 2)

        shard = simulation.summary()["shards"][0]
        rejections = {
            event["request_id"] for event in simulation.trace if event["event"] == "client_overloaded"
        }
        commits = [event for event in simulation.trace if event["event"] == "commit"]
        self.assertGreater(len(rejections), 0)
        self.assertGreater(len(commits), 0)
        self.assertEqual(shard["overload_rejections"], len(rejections))
        self.assertEqual(shard["observed_overload_rejections"], len(rejections))
        self.assertEqual(shard["successful"], len(commits))
        self.assertEqual(shard["arrived"], shard["successful"] + len(rejections))
        self.assertEqual((shard["timeouts"], shard["unknown"]), (0, 0))
        self.assertTrue(rejections.isdisjoint(event["request_id"] for event in commits))
        self.assertEqual([event["index"] for event in commits], list(range(1, len(commits) + 1)))

    def test_flush_and_compaction_report_queue_service_and_completion_separately(self):
        simulation = Simulation(Config(rate=0, duration_s=2))
        node = simulation._nodes[1]
        replica = simulation._shards[1].replicas[1]
        disk = node.disk
        memtable_bytes = simulation._memtable_bytes
        replica.frozen_bytes = memtable_bytes
        disk.submit(_Job("fsync", 2, 0, lambda _finished: None))
        simulation._enqueue_flush(replica, memtable_bytes)

        def replica_snapshot():
            return simulation._disk_snapshot(node)["replicas"][0]

        queued = replica_snapshot()["operations"]["flush"]
        self.assertEqual((queued["queued"], queued["active"], queued["completed"]), (1, 0, 0))
        simulation.step()
        active = replica_snapshot()["operations"]["flush"]
        self.assertEqual((active["queued"], active["active"], active["completed"]), (0, 1, 0))
        simulation.step()

        after_flush = replica_snapshot()
        self.assertEqual(after_flush["operations"]["flush"]["completed"], 1)
        self.assertEqual(after_flush["frozen_bytes"], 0)
        self.assertEqual(after_flush["operations"]["compaction"]["active"], 1)
        self.assertEqual(after_flush["l0_files"], 4)
        simulation.step()
        after_compaction = replica_snapshot()
        self.assertEqual(after_compaction["operations"]["compaction"]["completed"], 1)
        self.assertEqual(after_compaction["l0_files"], 0)


if __name__ == "__main__":
    unittest.main()
