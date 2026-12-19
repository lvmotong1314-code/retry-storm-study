import asyncio

from dataclasses import asdict
from pathlib import Path

from retry_storm.calibration import (
    candidate_rates,
    run_calibration,
)
from retry_storm.day6_demo import write_csv
from retry_storm.models import ExperimentConfig


async def main():
    config = ExperimentConfig(
        worker_count=4,
        queue_capacity=16,
        service_time_seconds=0.05,
        attempt_timeout_seconds=0.5,
        request_deadline_budget_seconds=1.0,
    )

    rates = candidate_rates(config)

    max_pending = 100

    rows = []

    for i, rate in enumerate(rates, start=1):
        print(
            f"[{i}/{len(rates)}] rate={rate:g}/s",
            flush=True,
        )

        stats = await run_calibration(
            config,
            rate=rate,
            warmup_s=2.0,
            measure_s=8.0,
            max_pending=max_pending,
        )

        row = {
            **asdict(config),
            "max_pending": max_pending,
            **stats,
        }

        rows.append(row)

        print(
            f"  sent/s={row['sent_per_s']:.3f} "
            f"goodput/s={row['goodput_per_s']:.3f} "
            f"drops={row['all_generator_drops']} "
            f"expired_before_send={row['all_expired_before_send']} "
            f"rejected={row['all_rejected']}"
        )

    folder = (
        Path(__file__).resolve().parents[2]
        / "results"
    )

    folder.mkdir(exist_ok=True)

    path = folder / "baseline_calibration.csv"

    write_csv(path, rows)

    print(f"Saved {len(rows)} rows to {path}")


if __name__ == "__main__":
    asyncio.run(main())