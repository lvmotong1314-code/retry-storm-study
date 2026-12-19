import asyncio

from retry_storm.calibration import run_calibration
from retry_storm.models import ExperimentConfig


def baseline_issues(row):
    """Check whether a no-trigger baseline appears healthy."""

    issues = []

    rate = row["rate_per_s"]

    tolerance = 1 / row["measure_s"]

    if (
        row["all_generator_drops"]
        or row["all_expired_before_send"]
        or abs(row["sent_per_s"] - rate) > tolerance
    ):
        issues.append("input")

    if (
        row["all_retries"]
        or row["all_success"] != row["all_planned"]
    ):
        issues.append("outcomes")

    if abs(row["goodput_per_s"] - rate) > tolerance:
        issues.append("goodput")

    queue_ms = row["mean_queue_ms"]

    if queue_ms is None or queue_ms > 5.0:
        issues.append("queue")

    return issues


async def main():
    config = ExperimentConfig(
        worker_count=4,
        queue_capacity=16,
        service_time_seconds=0.05,
        attempt_timeout_seconds=0.5,
        request_deadline_budget_seconds=1.0,
    )

    passed = True

    for rate in (48, 68, 68, 48):
        row = await run_calibration(
            config,
            rate=rate,
            warmup_s=2,
            measure_s=8,
            max_pending=100,
        )

        issues = baseline_issues(row)

        if issues:
            passed = False

        print(
            f"rate={rate} "
            f"sent={row['sent_per_s']} "
            f"goodput={row['goodput_per_s']} "
            f"success={row['all_success']}/"
            f"{row['all_planned']} "
            f"queue_ms={row['mean_queue_ms']} "
            f"issues={issues}"
        )

    if not passed:
        raise SystemExit(
            "Review baseline results"
        )


if __name__ == "__main__":
    asyncio.run(main())