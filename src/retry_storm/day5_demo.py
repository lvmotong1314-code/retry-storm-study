import asyncio
import csv
from collections import Counter
from math import ceil
from pathlib import Path
from statistics import mean, median

from retry_storm.generator import (
    build_schedule,
    run_open_loop,
)
from retry_storm.models import (
    ExperimentConfig,
    monotonic_now,
)
from retry_storm.service import AsyncService


RATE = 20
COUNT = 40
WINDOW = COUNT / RATE


async def run_case(name, service_time, writer):
    """Run one open-loop experiment condition."""

    config = ExperimentConfig(
        worker_count=1,
        queue_capacity=1,
        service_time_seconds=service_time,
        attempt_timeout_seconds=0.5,
        request_deadline_budget_seconds=1.0,
    )

    service = AsyncService(config)

    await service.start()

    try:
        start = monotonic_now() + 0.05

        schedule = build_schedule(
            start_at=start,
            rate_per_second=RATE,
            count=COUNT,
            deadline_budget_seconds=(
                config.request_deadline_budget_seconds
            ),
        )

        result = await run_open_loop(
            service,
            schedule,
            attempt_timeout=(
                config.attempt_timeout_seconds
            ),
            max_pending=10,
        )

    finally:
        await service.stop()

    # Check request counts.
    sent = len(result.attempts)
    drops = len(result.dropped_original_ids)

    expired = result.expired_before_send_ids

    assert (
        len(result.samples)
        == COUNT
        == sent + drops + len(expired)
    )

    assert sent == (
        len(service.accepted_attempt_ids)
        + len(service.rejected_attempt_ids)
    )

    # Map each original request to its client outcome.
    outcomes = {
        a.original_id: a.outcome.value
        for a in result.attempts
    }

    outcomes.update(
        dict.fromkeys(
            expired,
            "expired_before_send",
        )
    )

    counts = Counter(outcomes.values())

    in_window = 0
    drifts = []

    for s in result.samples:
        actual = s.actual_sent_at
        drift_ms = None

        if actual is not None:
            if start <= actual < start + WINDOW:
                in_window += 1

            drift_ms = s.send_drift * 1000
            drifts.append(drift_ms)

        writer.writerow([
            name,
            s.original_id,
            s.scheduled_at - start,
            s.woke_at - start,
            None if actual is None else actual - start,
            s.event_loop_lag * 1000,
            drift_ms,
            outcomes.get(
                s.original_id,
                "generator_drop",
            ),
        ])

    # Print summary statistics.
    print(
        f"{name}: sent={sent}/{COUNT}, "
        f"drops={drops} ({drops/COUNT:.1%})"
    )

    print(
        f"in_window={in_window}, "
        f"rate={in_window/WINDOW:.2f}/s"
    )

    print(dict(counts))

    if drifts:
        drifts.sort()

        p95 = drifts[
            ceil(0.95 * len(drifts)) - 1
        ]

        print(
            f"drift ms: mean={mean(drifts):.3f}, "
            f"p50={median(drifts):.3f}, "
            f"p95={p95:.3f}, "
            f"max={max(drifts):.3f}"
        )


async def main():
    path = (
        Path(__file__).resolve().parents[2]
        / "results"
        / "day5_arrivals.csv"
    )

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with path.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as file:
        writer = csv.writer(
            file,
            lineterminator="\n",
        )

        writer.writerow([
            "condition",
            "original_id",
            "scheduled_s",
            "woke_s",
            "actual_sent_s",
            "event_loop_lag_ms",
            "send_drift_ms",
            "outcome",
        ])

        await run_case(
            "normal",
            0.005,
            writer,
        )

        await run_case(
            "slow",
            0.200,
            writer,
        )

    print(f"Saved: {path}")


if __name__ == "__main__":
    asyncio.run(main())