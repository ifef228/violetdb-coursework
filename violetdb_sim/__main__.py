"""Run a scenario, replay an interactive journal, or serve the control panel."""

from argparse import ArgumentParser
import csv
from dataclasses import replace
import json
from pathlib import Path
import resource
import sys
from time import perf_counter

from .model import DEFAULT_DISK_QUEUE_LIMIT, Config, Simulation

SCENARIOS = {"uniform": (1 / 3,) * 3, "hot": (0.8, 0.1, 0.1)}


def write_shards(destination, summary, config):
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", encoding="utf-8", newline="") as output:
        rows = [
            {
                "seed": config.seed,
                "offered_rate": config.rate,
                "gateway_channels": config.gateway_channels,
                "time_s": summary["time_s"],
                **shard,
            }
            for shard in summary["shards"]
        ]
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def run(args):
    patches = []
    stop_at = None
    if args.replay:
        journal = json.loads(args.replay.read_text(encoding="utf-8"))
        config = replace(Config(**journal["config"]), trace=args.trace is not None)
        patches = journal["patches"]
        if journal["state"] == "stopped":
            stop_at = journal["event_count"]
    else:
        config = Config(
            rate=args.rate,
            shard_weights=SCENARIOS[args.scenario],
            duration_s=args.seconds,
            warmup_s=args.warmup,
            gateway_channels=args.gateway_slots,
            disk_queue_limit=args.disk_queue_limit,
            seed=args.seed,
            trace=args.trace is not None,
        )

    started = perf_counter()
    sim = Simulation(config)
    patch_index = 0
    while True:
        while patch_index < len(patches) and patches[patch_index]["event_count"] == sim.event_count:
            patch = patches[patch_index]
            if sim.now != patch["time_s"]:
                raise ValueError("Модельное время отличается от записанного в журнале.")
            sim.patch(patch["parameters"])
            patch_index += 1
        if sim.finished or sim.event_count == stop_at:
            break
        sim.step()
    if patch_index != len(patches):
        raise ValueError("Прогон завершился до применения всех записанных правок.")
    summary = sim.summary() if sim.finished else sim.snapshot()
    seconds = perf_counter() - started
    peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_rss_mib = peak_rss / (1024**2 if sys.platform == "darwin" else 1024)
    if args.output:
        write_shards(args.output, summary, config)
    if args.trace:
        args.trace.parent.mkdir(parents=True, exist_ok=True)
        with args.trace.open("w", encoding="utf-8") as output:
            for event in sim.trace:
                output.write(json.dumps(event, ensure_ascii=False) + "\n")
    print(json.dumps({
        **summary,
        "wall_seconds": seconds,
        "events_per_second": sim.event_count / seconds,
        "peak_rss_mib": peak_rss_mib,
    }, ensure_ascii=False, indent=2, allow_nan=False))


def main():
    parser = ArgumentParser(description="VioletDB · дискретно-событийный симулятор")
    subparsers = parser.add_subparsers(dest="command", required=True)
    runner = subparsers.add_parser("run", help="пакетный прогон")
    runner.add_argument("--seconds", type=float, default=30)
    runner.add_argument("--warmup", type=float, default=0)
    runner.add_argument("--rate", type=float, default=10_000)
    runner.add_argument("--scenario", choices=SCENARIOS, default="hot")
    runner.add_argument("--gateway-slots", type=int, choices=(1, 2), default=2)
    disk_limits = runner.add_mutually_exclusive_group()
    disk_limits.add_argument(
        "--disk-queue-limit", type=int, default=DEFAULT_DISK_QUEUE_LIMIT,
        help="порог очереди диска для новых клиентских операций",
    )
    disk_limits.add_argument(
        "--unbounded-disk-queue", action="store_const", const=None, dest="disk_queue_limit",
        help="сценарий РК1 с неограниченным допуском к диску",
    )
    runner.add_argument("--seed", type=int, default=42)
    runner.add_argument("--output", type=Path, help="CSV со сводкой по шардам")
    runner.add_argument("--trace", type=Path, help="полная трасса NDJSON для коротких прогонов")
    runner.add_argument("--replay", type=Path, help="воспроизвести журнал панели")
    server = subparsers.add_parser("serve", help="локальная панель")
    server.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    if args.command == "serve":
        import uvicorn

        from .web import create_app

        uvicorn.run(create_app(), host="127.0.0.1", port=args.port, workers=1, access_log=False)
    else:
        try:
            run(args)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))


if __name__ == "__main__":
    main()
