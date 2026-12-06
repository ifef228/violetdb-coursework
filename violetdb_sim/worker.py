"""Own the interactive simulation in a single subprocess."""

from dataclasses import asdict
from datetime import datetime, timezone
import json
from logging import getLogger
from math import inf
from multiprocessing import get_context
from os import fsync
from pathlib import Path
from shutil import copy2
from tempfile import NamedTemporaryFile
from threading import Event, Lock, Thread
from time import monotonic
from uuid import uuid4

from .model import Config, Simulation


_ACTIVE = {"running", "paused"}
_TERMINAL = {"finished", "stopped"}
_IDLE = {"state": "idle", "config": None, "snapshot": None, "speed": 1}
_LOGGER = getLogger(__name__)


class RunConflict(Exception):
    """A command does not apply in the current state."""


def _save_journal(path, journal):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(journal, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    temporary.replace(path)


def _checkpoint_time(value):
    return type(value) in {int, float} and 0 <= value < inf


def _checkpoint_count(value):
    return type(value) is int and value >= 0


def _reject_constant(value):
    raise ValueError(f"недопустимое значение JSON: {value}")


def _read_state(path):
    try:
        document = json.loads(path.read_text(encoding="utf-8"), parse_constant=_reject_constant)
        if type(document.get("version")) is not int or document["version"] != 1:
            raise ValueError("неподдерживаемая версия")
        preferences = document["preferences"]
        if not isinstance(preferences, dict):
            raise ValueError("некорректные настройки")
        run = document["run"]
        if run is None:
            return preferences, None, False
        report, checkpoint = run["report"], run["checkpoint"]
        run_id = checkpoint["run_id"]
        if not isinstance(run_id, str) or len(run_id) != 32 or any(
            character not in "0123456789abcdef" for character in run_id
        ):
            raise ValueError("некорректный идентификатор прогона")
        state = checkpoint["state"]
        speed = checkpoint["speed"]
        snapshot = report["snapshot"]
        if (
            state not in _ACTIVE | _TERMINAL
            or report["state"] != state
            or report["run_id"] != run_id
            or type(speed) is bool
            or speed not in (0.001, 0.01, 0.1, 1, 10, "max")
            or report["speed"] != speed
            or not _checkpoint_time(checkpoint["time_s"])
            or not _checkpoint_count(checkpoint["event_count"])
            or snapshot["time_s"] != checkpoint["time_s"]
            or snapshot["event_count"] != checkpoint["event_count"]
            or snapshot["finished"] is not (state == "finished")
            or not isinstance(checkpoint["created_at"], str)
        ):
            raise ValueError("несовместимые данные прогона")
        Config(**checkpoint["config"])
        if Config(**report["config"]) != Config(**snapshot["config"]):
            raise ValueError("параметры сводки отличаются от сохранённого снимка")
        if not isinstance(checkpoint["patches"], list):
            raise ValueError("некорректный журнал правок")
        previous_step = 0
        previous_time = 0
        for patch in checkpoint["patches"]:
            event_count, time_s = patch["event_count"], patch["time_s"]
            if (
                not _checkpoint_count(event_count)
                or not previous_step <= event_count <= checkpoint["event_count"]
                or not _checkpoint_time(time_s)
                or not previous_time <= time_s <= checkpoint["time_s"]
                or not isinstance(patch["parameters"], dict)
            ):
                raise ValueError("некорректная правка в журнале")
            previous_step, previous_time = event_count, time_s
        return preferences, run, False
    except FileNotFoundError:
        return {}, None, False
    except (OSError, ValueError, AttributeError, KeyError, TypeError, OverflowError) as exc:
        _LOGGER.warning("Сохранённое состояние не загружено: %s", exc)
        return {}, None, True


def _write_state(path, preferences, run):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=f".{path.name}.", delete=False
        ) as output:
            temporary = Path(output.name)
            json.dump(
                {"version": 1, "preferences": preferences, "run": run},
                output,
                ensure_ascii=False,
                allow_nan=False,
            )
            output.write("\n")
            output.flush()
            fsync(output.fileno())
        temporary.replace(path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _restore_simulation(config, checkpoint):
    sim = Simulation(config)
    patches = iter(checkpoint["patches"])
    patch = next(patches, None)
    boundary = checkpoint["event_count"]
    while sim.event_count <= boundary:
        while patch is not None and patch["event_count"] == sim.event_count:
            if sim.now != patch["time_s"]:
                raise ValueError("Модельное время правки не совпало с сохранённым.")
            sim.patch(patch["parameters"])
            patch = next(patches, None)
        if sim.event_count == boundary or sim.finished:
            break
        sim.step()
    if sim.event_count != boundary or sim.now != checkpoint["time_s"] or sim.finished or patch is not None:
        raise ValueError("Не удалось восстановить точную границу сохранённого прогона.")
    return sim


def _serve_run(connection, config, speed, run_id, journal_path, checkpoint):
    if checkpoint is None:
        sim = Simulation(config)
        state = "running"
        journal = {
            "run_id": run_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "config": asdict(config),
            "patches": [],
        }
    else:
        sim = _restore_simulation(config, checkpoint)
        state = "paused"
        journal = dict(checkpoint)
    anchor_wall, anchor_model = monotonic(), sim.now

    def record():
        journal.update(state=state, time_s=sim.now, event_count=sim.event_count, speed=speed)
        _save_journal(journal_path, journal)

    def report():
        snapshot = sim.summary() if sim.finished else sim.snapshot()
        return {
            "run_id": run_id,
            "state": state,
            "speed": speed,
            "config": snapshot["config"],
            "snapshot": snapshot,
            "journal": str(Path("runs") / journal_path.name),
        }

    def reply():
        boundary = {**journal, "state": state, "time_s": sim.now, "event_count": sim.event_count, "speed": speed}
        connection.send(("ok", (report(), boundary)))

    record()
    reply()
    while True:
        if state == "running":
            delay = 0.0
            if speed != "max":
                delay = anchor_wall + (sim.next_time - anchor_model) / speed - monotonic()
            if not connection.poll(max(0.0, min(delay, 0.25))):
                if delay > 0.25:
                    continue
                sim.step()
                if sim.finished:
                    state = "finished"
                    record()
                continue
        action, value = connection.recv()
        try:
            if action == "suspend":
                if state in _ACTIVE:
                    state = "paused"
                    record()
                reply()
                return
            if action == "pause":
                if state != "running":
                    raise RunConflict("Пауза доступна во время прогона.")
                state = "paused"
                record()
            elif action == "resume":
                if state != "paused":
                    raise RunConflict("Сначала поставьте прогон на паузу.")
                speed = speed if value is None else value
                anchor_wall, anchor_model = monotonic(), sim.now
                state = "running"
                record()
            elif action == "stop":
                if state not in _ACTIVE:
                    raise RunConflict("Активного прогона нет.")
                state = "stopped"
                record()
            elif action == "patch":
                if state != "paused":
                    raise RunConflict("Параметры можно изменить на паузе.")
                sim.patch(value)
                journal["patches"].append(
                    {"time_s": sim.now, "event_count": sim.event_count, "parameters": value}
                )
                record()
            reply()
        except RunConflict as exc:
            connection.send(("conflict", str(exc)))
        except ValueError as exc:
            connection.send(("invalid", str(exc)))


def run_worker(connection, config, speed, run_id, journal_path, checkpoint=None):
    try:
        _serve_run(connection, config, speed, run_id, journal_path, checkpoint)
    except (BrokenPipeError, EOFError):
        pass
    except Exception as exc:
        connection.send(("error", f"{type(exc).__name__}: {exc}"))
        raise
    finally:
        connection.close()


class RunController:
    def __init__(self, directory, *, state_path=None):
        self.directory = Path(directory)
        self.state_path = Path(state_path) if state_path is not None else None
        self.context = get_context("spawn")
        self.lock = Lock()
        self.connection = None
        self.process = None
        self.current = dict(_IDLE)
        self._preferences, self._latest_run, self._state_invalid = (
            _read_state(self.state_path) if self.state_path else ({}, None, False)
        )
        self._saved_checkpoint = self._latest_run["checkpoint"] if self._latest_run else None
        self._saved_at = monotonic()
        self._shutdown = Event()
        self._save_thread = None
        if self._latest_run:
            self.current = dict(self._latest_run["report"])
            if self.current["state"] in _ACTIVE:
                self.current["state"] = "paused"

    def preferences(self):
        with self.lock:
            return dict(self._preferences)

    def save_preferences(self, values):
        if not isinstance(values, dict):
            raise ValueError("Настройки должны быть объектом.")
        with self.lock:
            if self.state_path is not None:
                self._write_current(values)
                self._saved_checkpoint = self._latest_run["checkpoint"] if self._latest_run else None
                self._saved_at = monotonic()
            self._preferences = dict(values)
            return dict(self._preferences)

    def _write_current(self, preferences):
        if self._state_invalid:
            backup = self.state_path.with_name(f"{self.state_path.name}.invalid-{uuid4().hex}")
            try:
                copy2(self.state_path, backup)
            except FileNotFoundError:
                if self.state_path.exists():
                    raise
            except OSError:
                backup.unlink(missing_ok=True)
                raise
            else:
                _LOGGER.warning("Исходный файл состояния сохранён в %s", backup)
            self._state_invalid = False
        _write_state(self.state_path, preferences, self._latest_run)

    def _save_checkpoint(self, *, force=False):
        if self.state_path is None:
            return
        checkpoint = self._latest_run["checkpoint"]
        if not force and (
            checkpoint == self._saved_checkpoint or monotonic() - self._saved_at < 1.0
        ):
            return
        self._write_current(self._preferences)
        self._saved_checkpoint = checkpoint
        self._saved_at = monotonic()

    def _save_current(self, *, force=False):
        try:
            self._save_checkpoint(force=force)
        except OSError as exc:
            _LOGGER.warning("Не удалось записать состояние прогона: %s", exc)
            self.current = {**self.current, "persistence_error": str(exc)}

    def _checkpoint_running(self):
        while not self._shutdown.wait(1.0):
            with self.lock:
                if (
                    self.connection is not None
                    and self.current["state"] == "running"
                    and monotonic() - self._saved_at >= 1.0
                ):
                    try:
                        self._exchange("status")
                    except (EOFError, OSError, RuntimeError) as exc:
                        self._failed(exc)

    def _start_checkpoints(self):
        if self.state_path is not None and self._save_thread is None:
            self._shutdown.clear()
            self._save_thread = Thread(target=self._checkpoint_running, daemon=True)
            self._save_thread.start()

    def _disconnect(self):
        if self.connection is not None:
            self.connection.close()
            self.connection = None
        if self.process is not None:
            self.process.join(timeout=1)
            if self.process.is_alive():
                self.process.terminate()
                self.process.join(timeout=2)
            self.process.close()
            self.process = None

    def close(self):
        self._shutdown.set()
        with self.lock:
            if self.connection is not None and self.current["state"] in _ACTIVE:
                try:
                    self._exchange("suspend")
                except (EOFError, OSError, RuntimeError) as exc:
                    _LOGGER.warning("Не удалось сохранить прогон при выключении: %s", exc)
            self._disconnect()
        if self._save_thread is not None:
            self._save_thread.join()
            self._save_thread = None

    def _receive(self, *, timeout=10, persist=True, force=False):
        if not self.connection.poll(timeout):
            raise RuntimeError("Симулятор не ответил за 10 секунд.")
        status, data = self.connection.recv()
        if status == "conflict":
            raise RunConflict(data)
        if status == "invalid":
            raise ValueError(data)
        if status == "error":
            raise RuntimeError(data)
        report, checkpoint = data
        state_changed = self.current["state"] != report["state"]
        self.current = report
        self._latest_run = {"report": report, "checkpoint": checkpoint}
        if persist:
            self._save_current(force=force or state_changed)
        return self.current

    def _exchange(self, action, value=None, *, persist=True):
        self.connection.send((action, value))
        return self._receive(persist=persist, force=action != "status")

    def _failed(self, exc):
        self.current = {**self.current, "state": "error", "error": str(exc) or "Симулятор завершился."}
        self._disconnect()
        return self.current

    def _launch(self, config, speed, run_id, checkpoint=None):
        self.directory.mkdir(parents=True, exist_ok=True)
        parent, child = self.context.Pipe()
        self.connection = parent
        self.process = self.context.Process(
            target=run_worker,
            args=(child, config, speed, run_id, self.directory / f"{run_id}.json", checkpoint),
        )
        try:
            self.process.start()
        except (OSError, RuntimeError):
            parent.close()
            self.connection = None
            self.process = None
            raise
        finally:
            child.close()
        # A saved boundary can require more than one worker request timeout to replay.
        return self._receive(
            timeout=10 if checkpoint is None else None,
            persist=checkpoint is None,
            force=True,
        )

    def start(self, config: Config, speed):
        with self.lock:
            if self.current["state"] in _ACTIVE and self.connection is not None:
                try:
                    self._exchange("status")
                except (EOFError, OSError, RuntimeError) as exc:
                    self._failed(exc)
            if self.current["state"] in _ACTIVE:
                raise RunConflict("Сначала завершите активный прогон.")
            self._disconnect()
            try:
                result = self._launch(config, speed, uuid4().hex)
            except (EOFError, OSError, RuntimeError) as exc:
                return self._failed(exc)
            self._start_checkpoints()
            return result

    def _stop_restored(self):
        checkpoint = {**self._latest_run["checkpoint"], "state": "stopped"}
        report = {**self.current, "state": "stopped"}
        self.directory.mkdir(parents=True, exist_ok=True)
        _save_journal(self.directory / f'{checkpoint["run_id"]}.json', checkpoint)
        self.current = report
        self._latest_run = {"report": report, "checkpoint": checkpoint}
        self._save_current(force=True)
        return self.current

    def command(self, action, value=None):
        with self.lock:
            if action == "status" and (
                self.connection is None or self.current["state"] in _TERMINAL | {"error"}
            ):
                return self.current
            try:
                if self.connection is None:
                    if self.current["state"] != "paused" or self._latest_run is None:
                        raise RunConflict("Активного прогона нет.")
                    if action == "stop":
                        return self._stop_restored()
                    if action not in {"resume", "patch"}:
                        raise RunConflict("Сохранённый прогон уже на паузе.")
                    checkpoint = self._latest_run["checkpoint"]
                    self._launch(
                        Config(**checkpoint["config"]), checkpoint["speed"], checkpoint["run_id"], checkpoint
                    )
                    self._start_checkpoints()
                return self._exchange(action, value)
            except (EOFError, OSError, RuntimeError) as exc:
                return self._failed(exc)
