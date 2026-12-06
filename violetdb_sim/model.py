"""Discrete-event VioletDB prototype with fixed leaders and node-local resources."""

from __future__ import annotations

from array import array
from bisect import bisect_left
from collections import defaultdict, deque
from dataclasses import asdict, dataclass, field, replace
from functools import lru_cache, partial
from math import inf, isfinite, log, log1p, sqrt
from random import Random
from typing import Callable, Literal

import numpy as np
import simpy


DEFAULT_DISK_QUEUE_LIMIT = 128

_SECOND = 1_000_000_000
_MILLISECOND = 1_000_000
_MIB = 1024 * 1024
_WRITE_BYTES = 1024
_CONTROL_BYTES = 64
_DISK_KINDS = ("fsync", "read", "flush", "compaction")
_DEADLINE = 2 * _SECOND
_LIVE_SECONDS = 10
_TRAFFIC_SECONDS = 180
_ROUTE_SAMPLE_INTERVAL = 750_000_000
_ROUTES_PER_GROUP = 4
_NODE_ACTORS = ("", "N1", "N2", "N3")
_LATENCY_STAGES = ("client", "gateway", "leader_disk", *_NODE_ACTORS[1:])
_TAIL_PERCENTILES = (95, 99, 99.9)

_BOUNDARY = 0
_COMPLETION = 1
_CLIENT_DEADLINE = 2
_ARRIVAL = 3
_BACKGROUND = 4

_EDITABLE = frozenset(
    {
        "rate",
        "read_fraction",
        "shard_weights",
        "net_latency_ms",
        "net_bandwidth_mib_s",
        "fsync_mean_ms",
        "disk_read_mean_ms",
        "disk_bandwidth_mib_s",
        "disk_queue_limit",
    }
)
_TRAFFIC_FIELDS = frozenset({"rate", "read_fraction", "shard_weights"})


def _number(name: str, value: object, low: float, high: float) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not low <= value <= high
        or not isfinite(value)
    ):
        raise ValueError(f"{name} must be a finite number in [{low}, {high}]")
    return float(value)


@dataclass(frozen=True, slots=True)
class Config:
    rate: float = 10_000
    read_fraction: float = 0.7
    shard_weights: tuple[float, float, float] = (1 / 3, 1 / 3, 1 / 3)
    gateway_channels: int = 2
    net_latency_ms: float = 1.0
    net_bandwidth_mib_s: float = 100.0
    fsync_mean_ms: float = 0.5
    disk_read_mean_ms: float = 1.0
    disk_bandwidth_mib_s: float = 200.0
    duration_s: float = 30.0
    warmup_s: float = 0.0
    seed: int = 42
    trace: bool = False
    memtable_mib: float = 16.0
    mode: str = "load"
    demo_requests: str = "both"
    disk_queue_limit: int | None = None

    def __post_init__(self) -> None:
        if self.mode not in ("load", "pair"):
            raise ValueError("mode must be load or pair")
        if self.demo_requests not in ("read", "write", "both"):
            raise ValueError("demo_requests must be read, write, or both")
        if self.mode == "pair":
            object.__setattr__(self, "rate", 0.0)
            object.__setattr__(self, "read_fraction", 0.5)
            object.__setattr__(self, "shard_weights", (1.0, 0.0, 0.0))
            object.__setattr__(self, "warmup_s", 0.0)
            object.__setattr__(self, "duration_s", _DEADLINE / _SECOND)
        for name, low, high in (
            ("rate", 0, 10_000_000),
            ("read_fraction", 0, 1),
            ("net_latency_ms", 0, 60_000),
            ("net_bandwidth_mib_s", 0.000001, 1_000_000),
            ("fsync_mean_ms", 0.000001, 60_000),
            ("disk_read_mean_ms", 0.000001, 60_000),
            ("disk_bandwidth_mib_s", 0.000001, 1_000_000),
            ("duration_s", 0.000001, 86_400),
            ("warmup_s", 0, 86_400),
            ("memtable_mib", 0.000001, 4096),
        ):
            _number(name, getattr(self, name), low, high)
        if round(self.warmup_s * _SECOND) >= round(self.duration_s * _SECOND):
            raise ValueError("warmup_s must be earlier than duration_s")
        if type(self.gateway_channels) is not int or self.gateway_channels not in (1, 2):
            raise ValueError("gateway_channels must be 1 or 2")
        if type(self.seed) is not int or not 0 <= self.seed < 2**64:
            raise ValueError("seed must be an integer in [0, 2**64)")
        if type(self.trace) is not bool:
            raise ValueError("trace must be a boolean")
        if self.disk_queue_limit is not None and (
            type(self.disk_queue_limit) is not int or self.disk_queue_limit < 0
        ):
            raise ValueError("disk_queue_limit must be a nonnegative integer or null")
        if not isinstance(self.shard_weights, (list, tuple)) or len(self.shard_weights) != 3:
            raise ValueError("shard_weights must contain three weights")
        weights = tuple(_number("shard weight", weight, 0, 1e9) for weight in self.shard_weights)
        total = sum(weights)
        if total == 0:
            raise ValueError("at least one shard weight must be positive")
        if abs(total - 1.0) > 1e-12:
            weights = tuple(weight / total for weight in weights)
        object.__setattr__(self, "shard_weights", weights)


class _ScheduledEvent(simpy.Event):
    def __init__(self, environment, delay, priority, action, args):
        super().__init__(environment)
        self.delay = delay
        self.priority = priority
        self.action = action
        self.args = args
        self.callbacks.append(self._dispatch)
        self.succeed()

    def _dispatch(self, _event):
        self.action(*self.args)


class _Environment(simpy.Environment):
    def schedule(self, event, priority=simpy.events.NORMAL, delay=0):
        if isinstance(event, _ScheduledEvent):
            priority = event.priority
            delay = event.delay
        super().schedule(event, priority=priority, delay=delay)


@dataclass(slots=True)
class _Request:
    id: int
    shard_id: int
    is_read: bool
    created: int
    observed: bool
    terminal: bool = False
    barrier_complete: bool = False
    index: int = 0
    ack_mask: int = 0


@dataclass(frozen=True, slots=True)
class _RouteStep:
    request_id: int
    stage: str
    from_id: str
    to_id: str
    detail: str | None = None


@dataclass(slots=True)
class _RequestRoute:
    id: int
    shard_id: int
    leader: int
    read: bool
    created: int
    index: int = 0
    events: list[dict] = field(default_factory=list)

    def snapshot(self) -> dict:
        return {
            "id": self.id,
            "shard_id": self.shard_id,
            "leader": self.leader,
            "read": self.read,
            "created_s": self.created / _SECOND,
            "events": list(self.events),
        }


@dataclass(slots=True)
class _Job:
    kind: str
    shard_id: int
    enqueued: int
    done: Callable[[_Job], None]
    byte_count: int = 0
    start: int = 0
    end: int = 0
    propagation: int = 0
    route_step: _RouteStep | None = None
    latency_follower: int = 0


@dataclass(slots=True)
class _OperationTotals:
    completed: int = 0
    wait: int = 0
    service: int = 0

    def snapshot(self):
        return {
            "completed": self.completed,
            "mean_wait_ms": self.wait / self.completed / _MILLISECOND if self.completed else None,
            "mean_service_ms": self.service / self.completed / _MILLISECOND if self.completed else None,
        }


class _Resource:
    def __init__(self, sim: Simulation, capacity: int, disk_node: int | None = None):
        self.sim = sim
        self.capacity = capacity
        self.disk_node = disk_node
        self.active = 0
        self.queue = deque()
        self.metric_tick = 0
        self.busy_ticks = 0
        self.queue_ticks = 0
        self.current = None
        self.disk_queued = defaultdict(int)
        self.operations = defaultdict(_OperationTotals)
        self.disk_busy = [0] * 4

    def _interval(self, tick: int) -> int:
        return max(0, min(tick, self.sim._stop) - max(self.metric_tick, self.sim._warmup))

    def _integrate(self, tick: int) -> None:
        interval = self._interval(tick)
        self.busy_ticks += self.active * interval
        self.queue_ticks += len(self.queue) * interval
        if self.current is not None:
            self.disk_busy[self.current.shard_id] += interval
        self.metric_tick = tick

    def submit(self, job: _Job) -> None:
        self._integrate(job.enqueued)
        if self.active < self.capacity:
            self._start(job)
            return
        self.queue.append(job)
        if self.disk_node:
            self.disk_queued[job.shard_id, job.kind] += 1
        if job.route_step is not None:
            if self.disk_node:
                self.sim._route_event(job.route_step, "disk_wait")
            elif job.kind == "route":
                self.sim._route_event(job.route_step, "gateway_wait")

    def _start(self, job: _Job) -> None:
        self.active += 1
        job.start = self.sim._env.now
        job.end = job.start + self.sim._duration(job)
        if job.route_step is not None:
            self.sim._route_event(job.route_step)
        if self.disk_node:
            self.current = job
            if self.sim.config.trace:
                self.sim._record(
                    "disk_start",
                    node_id=self.disk_node,
                    shard_id=job.shard_id,
                    kind=job.kind,
                    start_s=job.start / _SECOND,
                    finish_s=job.end / _SECOND,
                )
        self.sim._schedule(job.end, _COMPLETION, self._complete, job)

    def _complete(self, job: _Job) -> None:
        self._integrate(self.sim._env.now)
        self.active -= 1
        if self.disk_node:
            self.current = None
            if job.route_step is not None:
                self.sim._route_event(job.route_step, "disk_done")
            totals = self.operations[job.shard_id, job.kind]
            totals.completed += 1
            totals.wait += job.start - job.enqueued
            totals.service += job.end - job.start
            if self.sim.config.trace:
                self.sim._record(
                    "disk_done",
                    node_id=self.disk_node,
                    shard_id=job.shard_id,
                    kind=job.kind,
                    start_s=job.start / _SECOND,
                    finish_s=job.end / _SECOND,
                    wait_ms=(job.start - job.enqueued) / _MILLISECOND,
                )
        if self.queue:
            following = self.queue.popleft()
            if self.disk_node:
                self.disk_queued[following.shard_id, following.kind] -= 1
            self._start(following)
        job.done(job)

    def snapshot(self):
        tick = self.sim._env.now
        visible_ticks = max(0, min(tick, self.sim._stop) - self.sim._warmup)
        latest_interval = self._interval(tick)
        busy = self.busy_ticks + self.active * latest_interval
        queue = self.queue_ticks + len(self.queue) * latest_interval
        available = visible_ticks * self.capacity
        row = {
            "queued": len(self.queue),
            "active": self.active,
            "capacity": self.capacity,
            "utilization": busy / available if available else 0.0,
            "busy_channel_s": busy / _SECOND,
            "capacity_channel_s": available / _SECOND,
            "mean_queue": queue / visible_ticks if visible_ticks else 0.0,
        }
        if self.disk_node:
            job = self.current
            row["current"] = (
                {
                    "shard_id": job.shard_id,
                    "replica_id": _replica_id(job.shard_id, self.disk_node),
                    "kind": job.kind,
                    "start_s": job.start / _SECOND,
                    "finish_s": job.end / _SECOND,
                }
                if job
                else None
            )
            row["replicas"] = [
                {
                    "shard_id": shard_id,
                    "replica_id": _replica_id(shard_id, self.disk_node),
                    "queued": sum(self.disk_queued[shard_id, kind] for kind in _DISK_KINDS),
                    "busy_s": (
                        self.disk_busy[shard_id]
                        + (latest_interval if job and job.shard_id == shard_id else 0)
                    ) / _SECOND,
                    "operations": {
                        kind: {
                            **self.operations[shard_id, kind].snapshot(),
                            "queued": self.disk_queued[shard_id, kind],
                            "active": int(job is not None and job.shard_id == shard_id and job.kind == kind),
                        }
                        for kind in _DISK_KINDS
                    },
                }
                for shard_id in (1, 2, 3)
            ]
        return row


def _replica_id(shard_id: int, node_id: int) -> str:
    return f"S{shard_id}/N{node_id}"


@dataclass(slots=True)
class _LatencyBucket:
    second: int
    arrived: int = 0
    admitted: int = 0
    successful: int = 0
    read: array = field(default_factory=lambda: array("d"))
    write: array = field(default_factory=lambda: array("d"))


@dataclass(slots=True)
class _ShardMetrics:
    arrived: int = 0
    admitted: int = 0
    successful: int = 0
    timeouts: int = 0
    unknown: int = 0
    overload_rejections: int = 0
    observed_arrived: int = 0
    observed_admitted: int = 0
    observed_timeouts: int = 0
    observed_unknown: int = 0
    observed_overload_rejections: int = 0
    observed_replies: int = 0
    read: array = field(default_factory=lambda: array("d"))
    write: array = field(default_factory=lambda: array("d"))
    buckets: deque = field(default_factory=lambda: deque(maxlen=_LIVE_SECONDS))
    traffic_history: deque[tuple[int, int, int]] = field(default_factory=lambda: deque(maxlen=_TRAFFIC_SECONDS))

    def bucket(self, tick: int) -> _LatencyBucket:
        second = tick // _SECOND
        if not self.buckets:
            self.buckets.append(_LatencyBucket(second))
        elif (previous := self.buckets[-1]).second != second:
            self.traffic_history.append((previous.second, previous.arrived, previous.successful))
            self.buckets.append(_LatencyBucket(second))
        return self.buckets[-1]


@dataclass(slots=True)
class _PhaseBucket:
    second: int
    ticks: array = field(default_factory=lambda: array("q"))
    durations: array = field(default_factory=lambda: array("q"))
    service: array = field(default_factory=lambda: array("q"))


@dataclass(slots=True)
class _PhaseLatency:
    # A window can cover the end of one second through the start of the eleventh.
    buckets: deque[_PhaseBucket] = field(default_factory=lambda: deque(maxlen=_LIVE_SECONDS + 1))
    history: deque[dict] | None = None

    def add(self, tick: int, duration: int, service: int | None) -> None:
        second = tick // _SECOND
        if not self.buckets or self.buckets[-1].second != second:
            self._remember_second()
            while self.buckets and self.buckets[0].second < second - _LIVE_SECONDS:
                self.buckets.popleft()
            self.buckets.append(_PhaseBucket(second))
        current = self.buckets[-1]
        current.ticks.append(tick)
        current.durations.append(duration)
        if service is not None:
            current.service.append(service)

    def _remember_second(self) -> None:
        if self.history is None or not self.buckets:
            return
        bucket = self.buckets[-1]
        if self.history and self.history[-1]["second"] == bucket.second:
            return
        values = np.frombuffer(bucket.durations, dtype=np.int64)
        p95, p99, p999 = np.percentile(values, _TAIL_PERCENTILES, method="linear")
        self.history.append({
            "second": bucket.second,
            "count": int(values.size),
            "p95_ms": float(p95) / _MILLISECOND,
            "p99_ms": float(p99) / _MILLISECOND,
            "p999_ms": float(p999) / _MILLISECOND,
        })

    def by_second(self, first: int, end: int) -> list[dict]:
        # An idle period can complete the last bucket before the next sample arrives.
        if self.buckets and self.buckets[-1].second < end:
            self._remember_second()
        completed = {point["second"]: point for point in (self.history or ())}
        points = []
        for second in range(first, end):
            point = completed.get(second)
            points.append(dict(point) if point else {
                "second": second, "count": 0, "p95_ms": None, "p99_ms": None, "p999_ms": None,
            })
        return points

    def snapshot(self, from_tick: int) -> dict:
        durations = []
        service_times = []
        first_second = from_tick // _SECOND
        for bucket in self.buckets:
            if bucket.second < first_second:
                continue
            start = bisect_left(bucket.ticks, from_tick) if bucket.second == first_second else 0
            if start < len(bucket.ticks):
                durations.append(np.frombuffer(bucket.durations, dtype=np.int64)[start:])
                if bucket.service:
                    service_times.append(np.frombuffer(bucket.service, dtype=np.int64)[start:])
        if not durations:
            return {"p50_ms": None, "count": 0}
        values = durations[0] if len(durations) == 1 else np.concatenate(durations)
        p50, p95, p99, p999 = np.percentile(values, (50, *_TAIL_PERCENTILES), method="linear")
        stats = {
            "p50_ms": float(p50) / _MILLISECOND,
            "p95_ms": float(p95) / _MILLISECOND,
            "p99_ms": float(p99) / _MILLISECOND,
            "p999_ms": float(p999) / _MILLISECOND,
            "count": int(values.size),
        }
        if service_times:
            service = service_times[0] if len(service_times) == 1 else np.concatenate(service_times)
            stats["p50_wait_ms"] = float(np.median(values - service)) / _MILLISECOND
            stats["p50_service_ms"] = float(np.median(service)) / _MILLISECOND
        return stats


@dataclass(slots=True)
class _Replica:
    shard_id: int
    node_id: int
    queued_log_index: int = 0
    durable_index: int = 0
    known_commit: int = 0
    applied_index: int = 0
    apply_active: bool = False
    memtable_bytes: int = 0
    frozen_bytes: int = 0
    l0_files: int = 3
    compacting: bool = False
    pending_log: dict[int, int | None] = field(default_factory=dict)
    read_waiters: deque = field(default_factory=deque)


@dataclass(slots=True)
class _Shard:
    id: int
    leader: int
    replicas: dict[int, _Replica]
    last_index: int = 0
    commit_index: int = 0
    writes: dict[int, _Request] = field(default_factory=dict)
    metrics: _ShardMetrics = field(default_factory=_ShardMetrics)


@dataclass(slots=True)
class _Node:
    id: int
    cpu: _Resource
    disk: _Resource
    network: dict[int, _Resource]


def _lognormal(random: Random, mu: float, sigma: float) -> int:
    return max(1, round(random.lognormvariate(mu, sigma) * _MILLISECOND))


@lru_cache(maxsize=128)
def _lognormal_params(mean_ms: float, cv: float) -> tuple[float, float]:
    variance = log1p(cv * cv)
    return log(mean_ms) - variance / 2, sqrt(variance)


def _percentile(samples: array) -> float | None:
    if not samples:
        return None
    return float(np.percentile(np.frombuffer(samples, dtype=np.float64), 95))


def _window_percentile(buckets, field: str) -> float | None:
    samples = [np.frombuffer(getattr(bucket, field), dtype=np.float64) for bucket in buckets]
    if samples and any(sample.size for sample in samples):
        return float(np.percentile(np.concatenate(samples), 95))
    return None


class Simulation:
    def __init__(self, config: Config | None = None):
        self.config = config or Config()
        self._env = _Environment()
        self._warmup = round(self.config.warmup_s * _SECOND)
        self._stop = round(self.config.duration_s * _SECOND)
        self._memtable_bytes = max(_WRITE_BYTES, round(self.config.memtable_mib * _MIB))
        streams = np.random.SeedSequence(self.config.seed).spawn(5)
        self._arrivals_rng, self._traffic_rng, self._cpu_rng, self._disk_rng, self._cache_rng = (
            Random(int(seed.generate_state(1, np.uint64)[0])) for seed in streams
        )
        self._route_cpu = _lognormal_params(0.15, 0.3)
        self._node_cpu = _lognormal_params(0.20, 0.3)
        self._refresh_parameters()
        self._gateway = _Resource(self, self.config.gateway_channels)
        self._nodes = {
            i: _Node(
                i,
                _Resource(self, 2),
                _Resource(self, 1, disk_node=i),
                {j: _Resource(self, 1) for j in (1, 2, 3) if i != j},
            )
            for i in (1, 2, 3)
        }
        self._shards = {
            i: _Shard(i, i, {j: _Replica(i, j) for j in self._nodes}) for i in (1, 2, 3)
        }
        self._arrival_generation = 0
        self._horizon_reached = False
        self._outstanding = 0
        self._demo_pending_work = 0 if self.config.mode == "pair" else None
        self._next_id = 1
        self.finished = False
        self.event_count = 0
        self.trace: list[dict] = []
        self.patch_history: list[dict] = []
        self._route_groups: dict[tuple[int, bool], list[_RequestRoute]] = defaultdict(list)
        self._request_routes: dict[int, _RequestRoute] = {}
        self._write_routes: dict[tuple[int, int], _RequestRoute] = {}
        self._phase_latencies: dict[tuple[int, bool, str], _PhaseLatency] = defaultdict(_PhaseLatency)
        if self.config.mode == "load":
            for shard_id in self._shards:
                for is_read in (True, False):
                    self._phase_latencies[shard_id, is_read, "client"] = _PhaseLatency(
                        history=deque(maxlen=_TRAFFIC_SECONDS)
                    )
        self._schedule(self._stop, _BOUNDARY, self._horizon)
        if self.config.mode == "pair":
            if self.config.demo_requests in ("read", "both"):
                self._schedule(0, _ARRIVAL, self._arrive_request, 1, True)
            if self.config.demo_requests in ("write", "both"):
                self._schedule(0, _ARRIVAL, self._arrive_request, 1, False)
        else:
            self._next_arrival()

    @property
    def now(self) -> float:
        return self._env.now / _SECOND

    @property
    def next_time(self) -> float:
        return self._env.peek() / _SECOND if not self.finished else inf

    def step(self) -> None:
        if self.finished:
            return
        tick = self._env.peek()
        if tick == inf:
            raise RuntimeError("event calendar emptied before the observation window closed")
        while self._env.peek() == tick:
            self._env.step()
            self.event_count += 1
        if self._demo_pending_work is not None:
            self.finished = self._demo_pending_work == 0 and self._outstanding == 0
        else:
            self.finished = self._horizon_reached and self._outstanding == 0

    def patch(self, changes: dict) -> None:
        if not isinstance(changes, dict):
            raise ValueError("parameter changes must be an object")
        if self._horizon_reached:
            raise ValueError("parameters are locked after arrivals stop")
        unsupported = set(changes) - _EDITABLE
        if self.config.mode == "pair":
            unsupported.update(_TRAFFIC_FIELDS.intersection(changes))
        if unsupported:
            raise ValueError(f"parameters cannot be edited: {', '.join(sorted(unsupported))}")
        updated = replace(self.config, **changes)
        applied = {
            key: getattr(updated, key)
            for key in changes
            if getattr(updated, key) != getattr(self.config, key)
        }
        if not applied:
            return
        self.config = updated
        self._refresh_parameters()
        entry = {"time_s": self.now, "changes": applied}
        self.patch_history.append(entry)
        if self.config.trace:
            self._record("parameters", changes=applied)
        if "rate" in applied:
            self._arrival_generation += 1
            self._next_arrival()

    def _refresh_parameters(self) -> None:
        self._fsync = _lognormal_params(self.config.fsync_mean_ms, 0.5)
        self._disk_read = _lognormal_params(self.config.disk_read_mean_ms, 0.5)
        self._net_ticks_per_byte = _SECOND / (self.config.net_bandwidth_mib_s * _MIB)
        self._disk_ticks_per_byte = _SECOND / (self.config.disk_bandwidth_mib_s * _MIB)
        self._propagation = round(self.config.net_latency_ms * _MILLISECOND)
        first, second, _ = self.config.shard_weights
        self._shard_cutoffs = first, first + second

    def _schedule(self, tick, priority, action, *args):
        event = _ScheduledEvent(self._env, tick - self._env.now, priority, action, args)
        if self._demo_pending_work is not None and priority not in (_BOUNDARY, _CLIENT_DEADLINE):
            self._demo_pending_work += 1
            event.callbacks.append(self._demo_work_finished)

    def _demo_work_finished(self, _event) -> None:
        self._demo_pending_work -= 1

    def _record(self, event: str, **fields) -> None:
        self.trace.append({"time_s": self.now, "event": event, **fields})

    def _record_phase(
        self, shard_id: int, is_read: bool, stage: str, started: int, *, service: int | None = None,
    ) -> None:
        tick = self._env.now
        if self._warmup <= tick < self._stop:
            self._phase_latencies[shard_id, is_read, stage].add(tick, tick - started, service)

    def _sample_route(self, req: _Request, leader: int) -> None:
        group = self._route_groups[req.shard_id, req.is_read]
        if group and req.created - group[-1].created < _ROUTE_SAMPLE_INTERVAL:
            return
        if len(group) == _ROUTES_PER_GROUP:
            # Retain the first request to show protocols that outlast their deadline.
            evicted = group.pop(1)
            del self._request_routes[evicted.id]
            if evicted.index:
                del self._write_routes[evicted.shard_id, evicted.index]
        route = _RequestRoute(req.id, req.shard_id, leader, req.is_read, req.created)
        self._request_routes[req.id] = route
        group.append(route)
        self._record_route(req.id, "arrival", "client", "gateway")

    def _track_step(
        self, request_id: int, stage: str, from_id: str, to_id: str, detail: str | None = None
    ) -> _RouteStep | None:
        if request_id in self._request_routes:
            return _RouteStep(request_id, stage, from_id, to_id, detail)
        return None

    def _route_event(self, step: _RouteStep, stage: str | None = None) -> None:
        self._record_route(step.request_id, stage or step.stage, step.from_id, step.to_id, step.detail)

    def _record_route(
        self, request_id: int, stage: str, from_id: str, to_id: str, detail: str | None = None
    ) -> None:
        route = self._request_routes.get(request_id)
        if route is None:
            return
        event = {"time_s": self.now, "stage": stage, "from_id": from_id, "to_id": to_id}
        if detail is not None:
            event["detail"] = detail
        route.events.append(event)

    def _disk_step(self, request_id: int, node_id: int, kind: str) -> _RouteStep | None:
        actor = _NODE_ACTORS[node_id]
        return self._track_step(request_id, "disk_started", actor, actor, kind)

    def _record_write_route(
        self, shard_id: int, index: int, stage: str, from_id: str, to_id: str, detail: str | None = None
    ) -> None:
        route = self._write_routes.get((shard_id, index))
        if route is not None:
            self._record_route(route.id, stage, from_id, to_id, detail)

    def _duration(self, job: _Job) -> int:
        match job.kind:
            case "send":
                job.propagation = self._propagation
                return max(1, round(job.byte_count * self._net_ticks_per_byte))
            case "fsync":
                return _lognormal(self._disk_rng, *self._fsync)
            case "read":
                return _lognormal(self._disk_rng, *self._disk_read)
            case "flush" | "compaction":
                return max(1, round(job.byte_count * self._disk_ticks_per_byte))
            case "route":
                return _lognormal(self._cpu_rng, *self._route_cpu)
            case "cpu":
                return _lognormal(self._cpu_rng, *self._node_cpu)
            case _:
                raise ValueError(f"unknown operation kind {job.kind}")

    def _next_arrival(self) -> None:
        if self.config.rate == 0 or self._horizon_reached:
            return
        remaining_s = (self._stop - self._env.now) / _SECOND
        wait_s = self._arrivals_rng.expovariate(self.config.rate)
        if wait_s < remaining_s:
            tick = self._env.now + max(1, round(wait_s * _SECOND))
            if tick < self._stop:
                self._schedule(tick, _ARRIVAL, self._arrival, self._arrival_generation)

    def _horizon(self) -> None:
        self._horizon_reached = True
        if self.config.trace:
            self._record("horizon")

    def _arrival(self, generation: int) -> None:
        if generation != self._arrival_generation or self._horizon_reached:
            return
        first, second = self._shard_cutoffs
        draw = self._traffic_rng.random()
        shard_id = 1 if draw < first else 2 if draw < second else 3
        self._arrive_request(shard_id, self._traffic_rng.random() < self.config.read_fraction)
        self._next_arrival()

    def _arrive_request(self, shard_id: int, is_read: bool) -> None:
        tick = self._env.now
        req = _Request(
            self._next_id,
            shard_id,
            is_read,
            tick,
            tick >= self._warmup,
        )
        self._next_id += 1
        shard = self._shards[shard_id]
        self._sample_route(req, shard.leader)
        metrics = shard.metrics
        metrics.arrived += 1
        metrics.bucket(tick).arrived += 1
        if req.observed:
            metrics.observed_arrived += 1
            self._outstanding += 1
        if self.config.trace:
            self._record("arrival", request_id=req.id, shard_id=shard_id, read=req.is_read)
        self._schedule(tick + _DEADLINE, _CLIENT_DEADLINE, self._finish_client, req, "timeout")
        self._gateway.submit(
            _Job(
                "route", shard_id, tick, partial(self._admit, req),
                route_step=self._track_step(req.id, "gateway_start", "gateway", "gateway"),
            )
        )

    def _admit(self, req: _Request, job: _Job) -> None:
        shard = self._shards[req.shard_id]
        leader = _NODE_ACTORS[shard.leader]
        self._record_route(req.id, "gateway_done", "gateway", leader)
        metrics = shard.metrics
        tick = self._env.now
        if req.observed:
            self._record_phase(shard.id, req.is_read, "gateway", job.enqueued, service=job.end - job.start)
        metrics.admitted += 1
        metrics.bucket(tick).admitted += 1
        if self._warmup <= tick < self._stop:
            metrics.observed_admitted += 1
        prepare = self._read_start if req.is_read else self._write_start
        self._nodes[shard.leader].cpu.submit(
            _Job(
                "cpu", shard.id, tick, partial(prepare, req),
                route_step=self._track_step(req.id, "leader_cpu", leader, leader),
            )
        )

    def _finish_client(self, req: _Request, outcome: Literal["success", "timeout", "overloaded"]) -> None:
        if req.terminal:
            return
        req.terminal = True
        if req.observed:
            self._outstanding -= 1
        shard = self._shards[req.shard_id]
        metrics = shard.metrics
        tick = self._env.now
        unknown = outcome == "timeout" and not req.is_read
        if outcome == "success":
            leader = _NODE_ACTORS[shard.leader]
            self._record_route(req.id, "success", leader, "client")
            metrics.successful += 1
            if self._warmup <= tick < self._stop:
                metrics.observed_replies += 1
            latency_ms = (tick - req.created) / _MILLISECOND
            bucket = metrics.bucket(tick)
            bucket.successful += 1
            (bucket.read if req.is_read else bucket.write).append(latency_ms)
            if req.observed:
                (metrics.read if req.is_read else metrics.write).append(latency_ms)
                self._record_phase(req.shard_id, req.is_read, "client", req.created)
        elif outcome == "timeout":
            self._record_route(req.id, "timeout", "client", "client", "unknown" if unknown else "deadline")
            metrics.timeouts += 1
            metrics.unknown += int(unknown)
            if req.observed:
                metrics.observed_timeouts += 1
                metrics.observed_unknown += int(unknown)
        else:
            leader = _NODE_ACTORS[shard.leader]
            self._record_route(req.id, "overloaded", leader, "client")
            metrics.overload_rejections += 1
            if req.observed:
                metrics.observed_overload_rejections += 1
        if self.config.trace:
            self._record(
                f"client_{outcome}",
                request_id=req.id,
                shard_id=req.shard_id,
                unknown=unknown,
            )

    def _send(
        self, sender: int, target: int, shard_id: int, size: int, action, *args,
        route_step=None, observe_read_ack=False,
    ):
        job = _Job(
            "send",
            shard_id,
            self._env.now,
            partial(self._transmitted, action, args),
            byte_count=size,
            route_step=route_step,
            latency_follower=sender if observe_read_ack else 0,
        )
        self._nodes[sender].network[target].submit(job)

    def _transmitted(self, action, args, job: _Job) -> None:
        if job.latency_follower:
            # The ACK was queued at probe delivery. Propagation starts after this serialization.
            self._record_phase(
                job.shard_id, True, _NODE_ACTORS[job.latency_follower], job.enqueued,
                service=job.end - job.start,
            )
        self._schedule(job.end + job.propagation, _COMPLETION, action, *args)

    def _read_start(self, req: _Request, _job: _Job) -> None:
        if req.terminal:
            return
        shard = self._shards[req.shard_id]
        for node_id in self._nodes:
            if node_id != shard.leader:
                self._send(
                    shard.leader, node_id, shard.id, _CONTROL_BYTES, self._read_probe, req, node_id,
                    route_step=self._track_step(
                        req.id, "read_probe", _NODE_ACTORS[shard.leader], _NODE_ACTORS[node_id],
                    ),
                )

    def _read_probe(self, req: _Request, node_id: int) -> None:
        shard = self._shards[req.shard_id]
        self._record_route(
            req.id, "read_probe_deliver", _NODE_ACTORS[shard.leader], _NODE_ACTORS[node_id]
        )
        self._send(
            node_id, shard.leader, shard.id, _CONTROL_BYTES, self._read_ack, req, node_id,
            route_step=self._track_step(req.id, "read_ack_send", _NODE_ACTORS[node_id], _NODE_ACTORS[shard.leader]),
            observe_read_ack=req.observed,
        )

    def _read_ack(self, req: _Request, node_id: int) -> None:
        shard = self._shards[req.shard_id]
        leader = _NODE_ACTORS[shard.leader]
        sender = _NODE_ACTORS[node_id]
        if req.terminal:
            self._record_route(req.id, "read_ack", sender, leader, "late")
            return
        if req.barrier_complete:
            self._record_route(req.id, "read_ack", sender, leader, "already_confirmed")
            return
        self._record_route(req.id, "read_ack", sender, leader, "accepted")
        self._record_route(req.id, "read_barrier", leader, leader)
        req.barrier_complete = True
        replica = shard.replicas[shard.leader]
        if replica.applied_index < shard.commit_index:
            replica.read_waiters.append((shard.commit_index, req))
            return
        self._read_data(replica, req)

    def _read_data(self, replica: _Replica, req: _Request) -> None:
        if req.terminal:
            return
        if self._cache_rng.random() < 0.8:
            actor = _NODE_ACTORS[replica.node_id]
            self._record_route(req.id, "read_memory", actor, actor)
            self._finish_client(req, "success")
            return
        disk = self._nodes[replica.node_id].disk
        if not self._admit_client_disk(req, disk):
            return
        disk.submit(
            _Job(
                "read", replica.shard_id, self._env.now, partial(self._read_done, req),
                route_step=self._disk_step(req.id, replica.node_id, "read"),
            )
        )

    def _read_done(self, req: _Request, job: _Job) -> None:
        if req.observed:
            self._record_phase(req.shard_id, True, "leader_disk", job.enqueued, service=job.end - job.start)
        self._finish_client(req, "success")

    def _admit_client_disk(self, req: _Request, disk: _Resource) -> bool:
        limit = self.config.disk_queue_limit
        if limit is None:
            return True
        if req.terminal:
            return False
        if disk.active == disk.capacity and len(disk.queue) >= limit:
            self._finish_client(req, "overloaded")
            return False
        return True

    def _write_start(self, req: _Request, _job: _Job) -> None:
        shard = self._shards[req.shard_id]
        disk = self._nodes[shard.leader].disk
        if not self._admit_client_disk(req, disk):
            return
        shard.last_index += 1
        req.index = shard.last_index
        shard.writes[req.index] = req
        route = self._request_routes.get(req.id)
        if route is not None:
            route.index = req.index
            self._write_routes[shard.id, req.index] = route
        disk.submit(
            _Job(
                "fsync", shard.id, self._env.now, partial(self._leader_durable, req),
                route_step=self._disk_step(req.id, shard.leader, "fsync"),
            )
        )

    def _leader_durable(self, req: _Request, job: _Job) -> None:
        shard = self._shards[req.shard_id]
        leader = _NODE_ACTORS[shard.leader]
        if req.observed:
            self._record_phase(shard.id, False, "leader_disk", job.enqueued, service=job.end - job.start)
        self._record_route(req.id, "wal_saved", leader, leader, "leader")
        shard.replicas[shard.leader].durable_index = req.index
        req.ack_mask = 1 << shard.leader
        for node_id, replica in shard.replicas.items():
            if node_id != shard.leader:
                self._send(
                    shard.leader, node_id, shard.id, _WRITE_BYTES, self._follower_receive,
                    replica, req.index, req.observed,
                    route_step=self._track_step(req.id, "replication_send", leader, _NODE_ACTORS[node_id]),
                )

    def _follower_receive(self, replica: _Replica, index: int, observed: bool) -> None:
        shard = self._shards[replica.shard_id]
        self._record_write_route(
            replica.shard_id, index, "replication_deliver",
            _NODE_ACTORS[shard.leader], _NODE_ACTORS[replica.node_id],
        )
        replica.pending_log.setdefault(index, self._env.now if observed else None)
        following = replica.queued_log_index + 1
        disk = self._nodes[replica.node_id].disk
        while following in replica.pending_log:
            delivered = replica.pending_log.pop(following)
            replica.queued_log_index = following
            route = self._write_routes.get((replica.shard_id, following))
            disk.submit(
                _Job(
                    "fsync", replica.shard_id, self._env.now,
                    partial(self._follower_durable, replica, following, delivered),
                    route_step=self._disk_step(route.id, replica.node_id, "fsync") if route else None,
                )
            )
            following += 1

    def _follower_durable(self, replica: _Replica, index: int, delivered: int | None, job: _Job) -> None:
        actor = _NODE_ACTORS[replica.node_id]
        if delivered is not None:
            self._record_phase(replica.shard_id, False, actor, delivered, service=job.end - job.start)
        self._record_write_route(replica.shard_id, index, "wal_saved", actor, actor, "follower")
        replica.durable_index = index
        shard = self._shards[replica.shard_id]
        route = self._write_routes.get((shard.id, index))
        self._send(
            replica.node_id, shard.leader, shard.id, _CONTROL_BYTES, self._write_ack, shard, index, replica.node_id,
            route_step=_RouteStep(route.id, "ack_send", actor, _NODE_ACTORS[shard.leader]) if route else None,
        )
        self._maybe_apply(replica)

    def _write_ack(self, shard: _Shard, index: int, node_id: int) -> None:
        req = shard.writes.get(index)
        leader = _NODE_ACTORS[shard.leader]
        if node_id != shard.leader:
            self._record_write_route(
                shard.id, index, "ack", _NODE_ACTORS[node_id], leader,
                "already_committed" if index <= shard.commit_index else "accepted",
            )
        if req is None or index <= shard.commit_index or node_id == shard.leader:
            return
        req.ack_mask |= 1 << node_id
        while candidate := shard.writes.get(shard.commit_index + 1):
            if candidate.ack_mask.bit_count() < 2:
                return
            shard.commit_index += 1
            self._record_route(candidate.id, "commit", leader, leader)
            if self.config.trace:
                self._record(
                    "commit",
                    shard_id=shard.id,
                    request_id=candidate.id,
                    node_id=shard.leader,
                    index=shard.commit_index,
                    copies=candidate.ack_mask.bit_count(),
                )
            replica = shard.replicas[shard.leader]
            replica.known_commit = shard.commit_index
            self._maybe_apply(replica)
            for follower_id, follower in shard.replicas.items():
                if follower_id != shard.leader:
                    self._send(
                        shard.leader,
                        follower_id,
                        shard.id,
                        _CONTROL_BYTES,
                        self._follower_commit,
                        follower,
                        shard.commit_index,
                    )

    def _follower_commit(self, replica: _Replica, index: int) -> None:
        replica.known_commit = max(index, replica.known_commit)
        self._maybe_apply(replica)

    def _maybe_apply(self, replica: _Replica) -> None:
        if replica.apply_active or replica.applied_index >= min(replica.durable_index, replica.known_commit):
            return
        replica.apply_active = True
        self._nodes[replica.node_id].cpu.submit(
            _Job("cpu", replica.shard_id, self._env.now, partial(self._applied, replica))
        )

    def _applied(self, replica: _Replica, _job: _Job) -> None:
        replica.apply_active = False
        replica.applied_index += 1
        actor = _NODE_ACTORS[replica.node_id]
        role = "leader" if replica.node_id == self._shards[replica.shard_id].leader else "follower"
        self._record_write_route(replica.shard_id, replica.applied_index, "apply", actor, actor, role)
        replica.memtable_bytes += _WRITE_BYTES
        if replica.memtable_bytes >= self._memtable_bytes:
            bytes_to_flush = replica.memtable_bytes
            replica.memtable_bytes = 0
            replica.frozen_bytes += bytes_to_flush
            self._schedule(self._env.now, _BACKGROUND, self._enqueue_flush, replica, bytes_to_flush)
        shard = self._shards[replica.shard_id]
        if replica.node_id == shard.leader:
            req = shard.writes.pop(replica.applied_index)
            self._finish_client(req, "success")
            while replica.read_waiters and replica.read_waiters[0][0] <= replica.applied_index:
                _, waiting = replica.read_waiters.popleft()
                self._read_data(replica, waiting)
        self._maybe_apply(replica)

    def _enqueue_flush(self, replica: _Replica, byte_count: int) -> None:
        self._nodes[replica.node_id].disk.submit(
            _Job("flush", replica.shard_id, self._env.now, partial(self._flush_done, replica), byte_count)
        )

    def _flush_done(self, replica: _Replica, job: _Job) -> None:
        replica.frozen_bytes -= job.byte_count
        replica.l0_files += 1
        if replica.l0_files >= 4 and not replica.compacting:
            self._schedule(self._env.now, _BACKGROUND, self._enqueue_compaction, replica)

    def _enqueue_compaction(self, replica: _Replica) -> None:
        replica.compacting = True
        self._nodes[replica.node_id].disk.submit(
            _Job("compaction", replica.shard_id, self._env.now, partial(self._compaction_done, replica), 8 * self._memtable_bytes)
        )

    def _compaction_done(self, replica: _Replica, _job: _Job) -> None:
        replica.l0_files -= 4
        replica.compacting = False
        if replica.l0_files >= 4:
            self._schedule(self._env.now, _BACKGROUND, self._enqueue_compaction, replica)

    def _shard_snapshot(self, shard: _Shard, final: bool):
        metrics = shard.metrics
        observed_s = max(0, min(self._env.now, self._stop) - self._warmup) / _SECOND
        now_s = self.now
        left = max(0, int(now_s) - _LIVE_SECONDS + 1)
        buckets = [bucket for bucket in metrics.buckets if bucket.second >= left]
        live_s = now_s - left
        row = {
            "id": shard.id,
            "leader": shard.leader,
            "arrived": metrics.arrived,
            "admitted": metrics.admitted,
            "successful": metrics.successful,
            "timeouts": metrics.timeouts,
            "unknown": metrics.unknown,
            "overload_rejections": metrics.overload_rejections,
            "commit_index": shard.commit_index,
            "observed_arrived": metrics.observed_arrived,
            "observed_admitted": metrics.observed_admitted,
            "observed_replies": metrics.observed_replies,
            "observed_timeouts": metrics.observed_timeouts,
            "observed_unknown": metrics.observed_unknown,
            "observed_overload_rejections": metrics.observed_overload_rejections,
            "timeout_fraction": (
                metrics.observed_timeouts / metrics.observed_arrived if metrics.observed_arrived else None
            ),
        }
        if final:
            row.update(
                in_rate=metrics.observed_arrived / observed_s if observed_s else 0.0,
                admission_rate=metrics.observed_admitted / observed_s if observed_s else 0.0,
                success_rate=metrics.observed_replies / observed_s if observed_s else 0.0,
                p95_read_ms=_percentile(metrics.read),
                p95_write_ms=_percentile(metrics.write),
            )
        else:
            row.update(
                in_rate=sum(bucket.arrived for bucket in buckets) / live_s if live_s else 0.0,
                admission_rate=sum(bucket.admitted for bucket in buckets) / live_s if live_s else 0.0,
                success_rate=sum(bucket.successful for bucket in buckets) / live_s if live_s else 0.0,
                p95_read_ms=_window_percentile(buckets, "read"),
                p95_write_ms=_window_percentile(buckets, "write"),
            )
        return row

    def _traffic_by_second(self) -> list[dict]:
        last_boundary = min(self._env.now, self._stop) // _SECOND
        first_second = max(0, last_boundary - _TRAFFIC_SECONDS)
        counts_by_shard = []
        for shard in self._shards.values():
            metrics = shard.metrics
            counts = {second: (arrived, successful) for second, arrived, successful in metrics.traffic_history}
            if metrics.buckets:
                last = metrics.buckets[-1]
                counts[last.second] = (last.arrived, last.successful)
            counts_by_shard.append(counts)
        result = []
        for second in range(first_second, last_boundary):
            counts = [shard.get(second, (0, 0)) for shard in counts_by_shard]
            result.append({
                "second": second,
                "arrived": [arrived for arrived, _successful in counts],
                "successful": [successful for _arrived, successful in counts],
            })
        return result

    def _route_latency(self, from_tick: int) -> list[dict]:
        rows = []
        for shard in self._shards.values():
            for request_type, is_read in (("read", True), ("write", False)):
                stages = {}
                for name in _LATENCY_STAGES:
                    samples = self._phase_latencies.get((shard.id, is_read, name))
                    stages[name] = (
                        samples.snapshot(from_tick) if samples else {"p50_ms": None, "count": 0}
                    )
                rows.append({
                    "shard_id": shard.id,
                    "leader": shard.leader,
                    "request_type": request_type,
                    "stages": stages,
                })
        return rows

    def _client_latency_by_second(self, observation_end: int) -> list[dict]:
        if self.config.mode != "load":
            return []
        end = observation_end // _SECOND
        first = max((self._warmup + _SECOND - 1) // _SECOND, end - _TRAFFIC_SECONDS)
        return [
            {
                "shard_id": shard_id,
                "request_type": request_type,
                "points": self._phase_latencies[shard_id, is_read, "client"].by_second(first, end),
            }
            for shard_id in self._shards
            for request_type, is_read in (("read", True), ("write", False))
        ]

    def _snapshot(self, final: bool) -> dict:
        observation_end = max(self._warmup, min(self._env.now, self._stop))
        latency_from = max(self._warmup, observation_end - _LIVE_SECONDS * _SECOND)
        return {
            "time_s": self.now,
            "finished": self.finished,
            "event_count": self.event_count,
            "config": asdict(self.config),
            "observation": {
                "start_s": self._warmup / _SECOND,
                "end_s": observation_end / _SECOND,
                "elapsed_s": (observation_end - self._warmup) / _SECOND,
            },
            "client_deadline_ms": _DEADLINE / _MILLISECOND,
            "request_routes": [route.snapshot() for route in self._request_routes.values()],
            "route_latency": self._route_latency(latency_from),
            "route_latency_window_s": (observation_end - latency_from) / _SECOND,
            "traffic_by_second": self._traffic_by_second() if self.config.mode == "load" else [],
            "client_latency_by_second": self._client_latency_by_second(observation_end),
            "gateway": self._gateway.snapshot(),
            "shards": [self._shard_snapshot(shard, final) for shard in self._shards.values()],
            "nodes": [
                {
                    "id": node.id,
                    "cpu": node.cpu.snapshot(),
                    "disk": self._disk_snapshot(node),
                    "network": [
                        {"peer": peer, **resource.snapshot()}
                        for peer, resource in node.network.items()
                    ],
                }
                for node in self._nodes.values()
            ],
        }

    def _disk_snapshot(self, node: _Node) -> dict:
        row = node.disk.snapshot()
        row["memtable_threshold_bytes"] = self._memtable_bytes
        for observations in row["replicas"]:
            shard = self._shards[observations["shard_id"]]
            replica = shard.replicas[node.id]
            observations.update(
                memtable_bytes=replica.memtable_bytes,
                frozen_bytes=replica.frozen_bytes,
                l0_files=replica.l0_files,
                compacting=replica.compacting,
                durable_index=replica.durable_index,
                applied_index=replica.applied_index,
                apply_lag=shard.commit_index - replica.applied_index,
            )
        return row

    def snapshot(self) -> dict:
        return self._snapshot(final=self.finished)

    def summary(self) -> dict:
        return self._snapshot(final=True)
