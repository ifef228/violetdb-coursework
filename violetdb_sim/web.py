"""Local web panel and its control endpoints."""

from contextlib import asynccontextmanager
from hashlib import blake2s
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field

from .model import DEFAULT_DISK_QUEUE_LIMIT, Config
from .worker import RunConflict, RunController

Speed = Literal[0.001, 0.01, 0.1, 1, 10, "max"]
DiskQueueLimit = Annotated[int, Field(strict=True, ge=0)] | None
STATIC = Path(__file__).parent / "static"
PROJECT = STATIC.resolve().parent.parent
PreferenceField = Literal[
    "rate", "read_fraction", "weight_1", "weight_2", "weight_3",
    "net_latency_ms", "net_bandwidth_mib_s", "fsync_mean_ms",
    "disk_read_mean_ms", "disk_bandwidth_mib_s", "disk_queue_limit",
    "gateway_channels", "duration_s", "seed", "speed",
]


class RunParameters(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rate: float = 10_000
    read_fraction: float = 0.7
    shard_weights: tuple[float, float, float] = (0.8, 0.1, 0.1)
    net_latency_ms: float = 1
    net_bandwidth_mib_s: float = 100
    fsync_mean_ms: float = 0.5
    disk_read_mean_ms: float = 1
    disk_bandwidth_mib_s: float = 200
    disk_queue_limit: DiskQueueLimit = DEFAULT_DISK_QUEUE_LIMIT


class RunStart(RunParameters):
    mode: Literal["pair", "load"] = "load"
    demo_requests: Literal["read", "write", "both"] = "both"
    gateway_channels: Literal[1, 2] = 2
    duration_s: float = 30
    warmup_s: float = 0
    seed: int = 42
    speed: Speed = 1


class RunPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rate: float | None = None
    read_fraction: float | None = None
    shard_weights: tuple[float, float, float] | None = None
    net_latency_ms: float | None = None
    net_bandwidth_mib_s: float | None = None
    fsync_mean_ms: float | None = None
    disk_read_mean_ms: float | None = None
    disk_bandwidth_mib_s: float | None = None
    disk_queue_limit: DiskQueueLimit = None


class RunResume(BaseModel):
    model_config = ConfigDict(extra="forbid")

    speed: Speed | None = None


class Preferences(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: Literal["pair", "load"]
    demo_focus: Literal["read", "write"]
    fields: dict[PreferenceField, Annotated[str, Field(max_length=100)]]
    speeds: dict[Literal["pair", "load"], Literal["0.001", "0.01", "0.1", "1", "10", "max"]]
    draft_run_id: Annotated[str, Field(max_length=64)] | None = None


def create_app(runs_directory: Path = PROJECT / "runs"):
    directory = runs_directory.resolve()
    controller = RunController(directory, state_path=directory.parent / "state.json")

    @asynccontextmanager
    async def lifespan(_app):
        yield
        controller.close()

    app = FastAPI(title="VioletDB Simulator", lifespan=lifespan)
    app.mount("/static", StaticFiles(directory=STATIC), name="static")

    def command(action, value=None):
        try:
            return controller.command(action, value)
        except RunConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.get("/", include_in_schema=False)
    def index():
        html = (STATIC / "index.html").read_text(encoding="utf-8")
        for name in ("styles.css", "routes.js", "app.js"):
            version = blake2s((STATIC / name).read_bytes(), digest_size=8).hexdigest()
            url = f"/static/{name}"
            html = html.replace(f'"{url}"', f'"{url}?v={version}"')
        return HTMLResponse(html, headers={"Cache-Control": "no-store"})

    @app.get("/api/run")
    def status():
        return command("status")

    @app.get("/api/health")
    def health():
        return {"app": "violetdb-sim"}

    @app.get("/api/preferences")
    def preferences():
        return controller.preferences()

    @app.put("/api/preferences")
    def save_preferences(request: Preferences):
        try:
            return controller.save_preferences(request.model_dump())
        except (OSError, RuntimeError) as exc:
            raise HTTPException(503, str(exc)) from exc

    @app.post("/api/run")
    def start(request: RunStart):
        try:
            return controller.start(Config(**request.model_dump(exclude={"speed"})), request.speed)
        except RunConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        except (OSError, RuntimeError) as exc:
            raise HTTPException(503, str(exc)) from exc

    @app.post("/api/run/pause")
    def pause():
        return command("pause")

    @app.post("/api/run/resume")
    def resume(request: RunResume | None = None):
        return command("resume", request.speed if request else None)

    @app.post("/api/run/stop")
    def stop():
        return command("stop")

    @app.patch("/api/run/parameters")
    def parameters(request: RunPatch):
        values = request.model_dump(exclude_unset=True)
        if not values or any(value is None for name, value in values.items() if name != "disk_queue_limit"):
            raise HTTPException(422, "Передайте значения изменяемых параметров.")
        return command("patch", values)

    return app
