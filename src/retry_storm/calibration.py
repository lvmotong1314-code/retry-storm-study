from collections import Counter
from math import ceil, isfinite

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


def nominal_capacity(
    config: ExperimentConfig,
) -> float:
    """Estimate attempts per second with all workers busy."""

    workers = config.worker_count
    seconds = config.service_time_seconds

    if workers < 1:
        raise ValueError(
            "worker_count must be positive"
        )

    if not isfinite(seconds) or seconds <= 0:
        raise ValueError(
            "invalid service_time_seconds"
        )

    return workers / seconds


def candidate_rates(
    config: ExperimentConfig,
) -> list[float]:
    """Return planned original requests per second for calibration."""

    capacity = nominal_capacity(config)

    ratios = (
        0.40,
        0.60,
        0.85,
        0.95,
        1.00,
        1.10,
        1.25,
    )

    return [
        capacity * ratio
        for ratio in ratios
    ]

async def run_calibration(
    config: ExperimentConfig,
    *,
    rate: float,
    warmup_s: float = 2.0,
    measure_s: float = 8.0,
    max_pending: int = 100,
) -> dict:
    """Run one no-trigger, no-retry calibration experiment."""

    capacity = nominal_capacity(config)

    if not isfinite(rate) or rate <= 0:
        raise ValueError("invalid rate")

    if not isfinite(warmup_s) or warmup_s < 0:
        raise ValueError("invalid warmup_s")

    if not isfinite(measure_s) or measure_s <= 0:
        raise ValueError("invalid measure_s")

    count = ceil(
        rate * (warmup_s + measure_s)
    )

    service = AsyncService(config)

    await service.start()

    try:
        start = monotonic_now() + 0.05

        measure_start = start + warmup_s
        measure_end = measure_start + measure_s

        schedule = build_schedule(
            start_at=start,
            rate_per_second=rate,
            count=count,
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
            max_pending=max_pending,
        )

    finally:
        await service.stop()

    validate_run(
        schedule,
        result,
        service,
    )

    stats = window_metrics(
        schedule,
        result.attempts,
        start=measure_start,
        end=measure_end,
    )

    sent = sum(
        measure_start <= a.sent_at < measure_end
        for a in result.attempts
        if a.attempt_number == 1
    )

    max_drift_ms = max(
        (
            (s.actual_sent_at - s.scheduled_at) * 1000
            for s in result.samples
            if s.actual_sent_at is not None
        ),
        default=None,
    )

    counts = load_counts(
        schedule,
        result,
    )

    outcomes = Counter(
        a.outcome.value
        for a in result.attempts
    )

    return {
        "rate_per_s": rate,
        "nominal_capacity": capacity,
        "warmup_s": warmup_s,
        "measure_s": measure_s,

        "sent_per_s": sent / measure_s,
        "all_max_send_drift_ms": max_drift_ms,

        **stats,

        **{
            f"all_{k}": v
            for k, v in counts.items()
        },

        "all_success": outcomes["success"],
        "all_rejected": outcomes["rejected"],
        "all_timeout": outcomes["timeout"],
        "all_expired": outcomes["expired"],

        "all_processed": len(
            service.processed_attempt_ids
        ),
    }