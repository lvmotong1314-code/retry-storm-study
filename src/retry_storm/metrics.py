from statistics import mean

from retry_storm.client import attempt_wait_limit
from retry_storm.generator import GeneratorResult
from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    OriginalRequest,
)


def load_counts(
    schedule: list[OriginalRequest],
    result: GeneratorResult,
) -> dict:
    """Calculate request and attempt counts for one run."""

    attempts = result.attempts

    submitted = len({
        a.original_id
        for a in attempts
    })

    return {
        "planned": len(schedule),

        "submitted": submitted,

        "generator_drops": len(
            result.dropped_original_ids
        ),

        "expired_before_send": len(
            result.expired_before_send_ids
        ),

        "budget_denied": result.budget_denied,

        "attempts": len(attempts),

        "retries": sum(
            a.attempt_number > 1
            for a in attempts
        ),

        "amplification": (
            len(attempts) / submitted
            if submitted
            else None
        ),
    }

def first_successes(
    schedule: list[OriginalRequest],
    attempts: list[Attempt],
) -> dict[str, float]:
    """Find the earliest valid receipt for each original request."""

    originals = {
        r.original_id: r
        for r in schedule
    }

    first: dict[str, float] = {}

    for a in attempts:
        received = a.client_received_at

        if (
            a.outcome != AttemptOutcome.SUCCESS
            or received is None
        ):
            continue

        key = a.original_id

        cutoff, _ = attempt_wait_limit(
            originals[key],
            a,
        )

        if received >= cutoff:
            continue

        if key not in first or received < first[key]:
            first[key] = received

    return first

def window_metrics(
    schedule: list[OriginalRequest],
    attempts: list[Attempt],
    *,
    start: float,
    end: float,
) -> dict:
    """Calculate system metrics within a time window."""

    if end <= start:
        raise ValueError(
            "end must be later than start"
        )

    duration = end - start

    first = first_successes(
        schedule,
        attempts,
    )

    scheduled = {
        r.original_id: r.scheduled_at
        for r in schedule
    }

    latencies = [
        (received - scheduled[key]) * 1000
        for key, received in first.items()
        if start <= received < end
    ]

    completed = 0
    queue_times = []

    for a in attempts:
        finished = a.service_finished_at

        if (
            finished is not None
            and start <= finished < end
        ):
            completed += 1

        began = a.service_started_at

        if (
            began is not None
            and start <= began < end
        ):
            if a.accepted_at is None:
                raise ValueError(
                    f"Missing accepted_at: {a.attempt_id}"
                )

            queue_times.append(
                (began - a.accepted_at) * 1000
            )

    return {
        "completed_attempts": completed,

        "successful_originals": len(latencies),

        "throughput_per_s": completed / duration,

        "goodput_per_s": len(latencies) / duration,

        "mean_latency_ms": (
            mean(latencies)
            if latencies
            else None
        ),

        "mean_queue_ms": (
            mean(queue_times)
            if queue_times
            else None
        ),
    }