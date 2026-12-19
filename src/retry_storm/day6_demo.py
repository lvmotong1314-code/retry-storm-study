import asyncio
import csv

from collections import Counter
from dataclasses import asdict
from pathlib import Path

from retry_storm.generator import (
    build_schedule,
    run_open_loop,
)
from retry_storm.metrics import (
    load_counts,
    window_metrics,
)
from retry_storm.models import (
    ExperimentConfig,
    monotonic_now,
)
from retry_storm.service import AsyncService
from retry_storm.validation import validate_run


RATE = 20
COUNT = 20


async def run_case(
    name,
    service_time,
    timeout,
    budget,
):
    config = ExperimentConfig(
        worker_count=1,
        queue_capacity=1,
        service_time_seconds=service_time,
        attempt_timeout_seconds=timeout,
        request_deadline_budget_seconds=budget,
    )

    service = AsyncService(config)

    await service.start()

    try:
        start = monotonic_now() + 0.05

        end = start + COUNT / RATE

        schedule = build_schedule(
            start_at=start,
            rate_per_second=RATE,
            count=COUNT,
            deadline_budget_seconds=budget,
        )

        result = await run_open_loop(
            service,
            schedule,
            attempt_timeout=timeout,
            max_pending=10,
        )

    finally:
        await service.stop()

    # Validate the complete run before aggregation.
    validate_run(
        schedule,
        result,
        service,
    )

    attempts = result.attempts

    stats = window_metrics(
        schedule,
        attempts,
        start=start,
        end=end,
    )

    outcomes = Counter(
        a.outcome.value
        for a in attempts
    )

    late = set(
        service.late_completion_attempt_ids
    )

    summary = {
        "case": name,
        "start": start,
        "end": end,
        "service_s": service_time,
        "timeout_s": timeout,
        "budget_s": budget,

        **load_counts(schedule, result),

        "all_processed": len(
            service.processed_attempt_ids
        ),

        "all_late": len(late),

        **{
            f"all_{k}": outcomes[k]
            for k in (
                "success",
                "timeout",
                "expired",
                "rejected",
            )
        },

        **stats,
    }

    originals = {
        r.original_id: r
        for r in schedule
    }

    rows = []

    for a in attempts:
        r = originals[a.original_id]

        row = asdict(a)
        row.pop("wait_limit")

        rows.append({
            "case": name,

            **row,

            "outcome": a.outcome.value,

            "scheduled_at": r.scheduled_at,

            "request_deadline": r.request_deadline,

            "cutoff": a.effective_limit[0],

            "failure_reason": a.failure_reason,

            "late_completion": (
                a.attempt_id in late
            ),
        })

    return summary, rows


def write_csv(path, rows):
    if not rows:
        raise ValueError(
            f"No rows for {path.name}"
        )

    with path.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0]),
            lineterminator="\n",
        )

        writer.writeheader()
        writer.writerows(rows)


async def main():
    cases = [
        ("normal", 0.005, 0.5, 1.0),
        ("slow", 0.2, 0.5, 1.0),
        ("timeout", 0.2, 0.05, 1.0),
        ("expired", 0.2, 0.5, 0.05),
    ]

    summaries = []
    details = []

    for case in cases:
        summary, rows = await run_case(*case)

        summaries.append(summary)
        details.extend(rows)

        print(summary)

    folder = (
        Path(__file__).resolve().parents[2]
        / "results"
    )

    folder.mkdir(exist_ok=True)

    write_csv(
        folder / "day6_attempts.csv",
        details,
    )

    write_csv(
        folder / "day6_summary.csv",
        summaries,
    )


if __name__ == "__main__":
    asyncio.run(main())