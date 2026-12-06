from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
import json
import platform
from statistics import mean, stdev
import sys
from time import perf_counter

sys.path.insert(0, str(Path.cwd()))

from violetdb_sim.model import Config, Simulation


OUT = Path(__file__).parent
SEEDS = (42, 43, 44, 45, 46)
BASE = dict(rate=10_000, read_fraction=0.7, fsync_mean_ms=0.5,
            disk_read_mean_ms=0.5, net_latency_ms=1.0, net_bandwidth_mib_s=100,
            disk_bandwidth_mib_s=200, duration_s=30, warmup_s=0, mode="load")
SCENARIOS = {
    "A": dict(shard_weights=(1 / 3,) * 3, gateway_channels=2, disk_queue_limit=128),
    "B": dict(shard_weights=(0.8, 0.1, 0.1), gateway_channels=2, disk_queue_limit=None),
    "C": dict(shard_weights=(0.8, 0.1, 0.1), gateway_channels=2, disk_queue_limit=128),
    "D": dict(shard_weights=(0.8, 0.1, 0.1), gateway_channels=1, disk_queue_limit=128),
}
T_975 = {1: 12.706204736, 2: 4.30265273, 3: 3.182446305, 4: 2.776445105}


def save(file, value):
    temp = file.with_suffix(file.suffix + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    temp.replace(file)


def collect(scenario, seed):
    config = Config(**BASE, **SCENARIOS[scenario], seed=seed)
    start = perf_counter()
    sim = Simulation(config)
    while not sim.finished:
        sim.step()
    summary = sim.summary()
    elapsed_wall_s = perf_counter() - start
    save(OUT / f"{scenario}-{seed}.json", summary)
    shards = summary["shards"]
    arrivals = sum(row["observed_arrived"] for row in shards)
    replies = sum(row["observed_replies"] for row in shards)
    timeout = sum(row["observed_timeouts"] for row in shards)
    rejected = sum(row["observed_overload_rejections"] for row in shards)
    observed_s = summary["observation"]["elapsed_s"]
    gateway = summary["gateway"]
    return {
        "scenario": scenario,
        "seed": seed,
        "observation_s": observed_s,
        "final_model_s": summary["time_s"],
        "event_count": summary["event_count"],
        "elapsed_wall_s_parallel_collection": elapsed_wall_s,
        "in_rps": arrivals / observed_s,
        "s1_in_rps": shards[0]["in_rate"],
        "success_rps": replies / observed_s,
        "s1_success_rps": shards[0]["success_rate"],
        "s2_success_rps": shards[1]["success_rate"],
        "s3_success_rps": shards[2]["success_rate"],
        "arrivals_count": arrivals,
        "successful_responses_in_window_count": replies,
        "timeout_count": timeout,
        "overload_rejected_count": rejected,
        "timeouts_pct": timeout / arrivals * 100,
        "overload_rejections_pct": rejected / arrivals * 100,
        "s1_timeouts_pct": shards[0]["observed_timeouts"] / shards[0]["observed_arrived"] * 100,
        "s1_overload_rejections_pct": shards[0]["observed_overload_rejections"] / shards[0]["observed_arrived"] * 100,
        "s1_write_p95_ms": shards[0]["p95_write_ms"],
        "s1_read_p95_ms": shards[0]["p95_read_ms"],
        "n1_disk_busy_pct": summary["nodes"][0]["disk"]["utilization"] * 100,
        "n1_disk_mean_queue": summary["nodes"][0]["disk"]["mean_queue"],
        "n2_disk_busy_pct": summary["nodes"][1]["disk"]["utilization"] * 100,
        "n3_disk_busy_pct": summary["nodes"][2]["disk"]["utilization"] * 100,
        "gateway_admission_rps": sum(row["observed_admitted"] for row in shards) / observed_s,
        "gateway_busy_pct": gateway["utilization"] * 100,
        "gateway_mean_queue": gateway["mean_queue"],
    }


def interval(values):
    if not values:
        return {"n": 0, "mean": None, "standard_deviation": None, "ci95": None}
    center = mean(values)
    count = len(values)
    deviation = stdev(values) if count > 1 else None
    half_width = T_975[count - 1] * deviation / count**0.5 if deviation is not None else None
    return {
        "n": count,
        "mean": center,
        "standard_deviation": deviation,
        "ci95": [center - half_width, center + half_width] if half_width is not None else None,
    }


def main():
    rows = []
    with ProcessPoolExecutor(max_workers=3) as pool:
        jobs = {pool.submit(collect, scenario, seed): (scenario, seed)
                for seed in SEEDS for scenario in SCENARIOS}
        for job in as_completed(jobs):
            row = job.result()
            rows.append(row)
            save(OUT / "replications.json", sorted(rows, key=lambda x: (x["scenario"], x["seed"])))
            print(f"{row['scenario']}-{row['seed']} completed", flush=True)
    by_scenario = {case: {row["seed"]: row for row in rows if row["scenario"] == case}
                   for case in SCENARIOS}
    metrics = [k for k in rows[0] if k not in {"scenario", "seed"}]
    aggregated = {
        case: {key: interval([row[key] for row in per_seed.values() if row[key] is not None])
               for key in metrics}
        for case, per_seed in by_scenario.items()
    }
    paired = {}
    for lhs, rhs in (("C", "A"), ("C", "B"), ("C", "D")):
        paired[f"{lhs}-{rhs}"] = {
            key: interval([
                by_scenario[lhs][seed][key] - by_scenario[rhs][seed][key]
                for seed in SEEDS
                if by_scenario[lhs][seed][key] is not None and by_scenario[rhs][seed][key] is not None
            ])
            for key in metrics
        }
    save(OUT / "summary.json", {
        "python_version": platform.python_version(),
        "seeds": SEEDS,
        "base": BASE,
        "scenario_definitions": SCENARIOS,
        "confidence_intervals": "two-sided 95% Student t intervals over independent per-seed estimates; paired differences use same seed",
        "scenarios": aggregated,
        "paired": paired,
    })


if __name__ == "__main__":
    main()
