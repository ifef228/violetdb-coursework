import json
import unittest
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory

from violetdb_sim.model import Config, Simulation
from violetdb_sim.worker import RunController, _restore_simulation


class PersistenceTests(unittest.TestCase):
    def test_restore_uses_patches_at_the_saved_event_boundaries(self):
        config = Config(rate=200, duration_s=1, seed=542)
        sim = Simulation(config)
        for _ in range(10):
            sim.step()
        patches = [{"time_s": sim.now, "event_count": sim.event_count, "parameters": {"rate": 400}}]
        sim.patch(patches[0]["parameters"])
        for _ in range(10):
            sim.step()
        checkpoint = {"time_s": sim.now, "event_count": sim.event_count, "patches": patches}
        restored = _restore_simulation(config, checkpoint)
        self.assertEqual(restored.snapshot(), sim.snapshot())
        sim.step()
        restored.step()
        self.assertEqual(restored.snapshot(), sim.snapshot())

    def test_cached_active_run_can_be_stopped_without_replaying(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / "state.json"
            config = Config(rate=200, duration_s=1)
            sim = Simulation(config)
            sim.step()
            run_id = "a" * 32
            checkpoint = {
                "run_id": run_id,
                "created_at": "2026-11-22T00:00:00Z",
                "config": asdict(config),
                "patches": [],
                "state": "running",
                "time_s": sim.now,
                "event_count": sim.event_count,
                "speed": 1,
            }
            report = {
                "run_id": run_id,
                "state": "running",
                "speed": 1,
                "config": asdict(config),
                "snapshot": sim.snapshot(),
                "journal": f"runs/{run_id}.json",
            }
            path.write_text(json.dumps({
                "version": 1,
                "preferences": {"tab": "route"},
                "run": {"report": report, "checkpoint": checkpoint},
            }), encoding="utf-8")
            controller = RunController(root / "runs", state_path=path)
            self.addCleanup(controller.close)
            self.assertEqual(controller.preferences(), {"tab": "route"})
            self.assertEqual(controller.command("status")["state"], "paused")
            stopped = controller.command("stop")
            self.assertEqual(stopped["state"], "stopped")
            self.assertEqual(stopped["snapshot"]["event_count"], sim.event_count)
            self.assertIsNone(controller.process)
            self.assertEqual(json.loads(path.read_text())["run"]["checkpoint"]["state"], "stopped")
            journal = root / stopped["journal"]
            self.assertEqual(json.loads(journal.read_text())["event_count"], sim.event_count)

    def test_corrupt_state_is_preserved_on_load_and_on_first_write(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / "state.json"
            malformed = b'{"version": 1,'
            path.write_bytes(malformed)
            controller = RunController(root / "runs", state_path=path)
            self.addCleanup(controller.close)
            self.assertEqual(controller.command("status")["state"], "idle")
            self.assertEqual(path.read_bytes(), malformed)
            self.assertEqual(list(root.glob("state.json.invalid-*")), [])
            controller.save_preferences({"tab": "route"})
            backup, = root.glob("state.json.invalid-*")
            self.assertEqual(backup.read_bytes(), malformed)
            self.assertEqual(json.loads(path.read_text())["preferences"], {"tab": "route"})
