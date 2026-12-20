import asyncio

from collections import Counter
from dataclasses import asdict
from datetime import datetime
from itertools import product
from pathlib import Path

from statistics import mean

from retry_storm.retry_policy import FullJitter

from retry_storm.day6_demo import write_csv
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
from retry_storm.trigger import TemporarySlowdown
from retry_storm.validation import validate_run


CONFIG = ExperimentConfig(
    worker_count=4,
    queue_capacity=16,
    service_time_seconds=0.05,
    attempt_timeout_seconds=0.5,
    request_deadline_budget_seconds=1.0,
)

DURATION = 10

ON, OFF = 3, 4

SLOW = 0.15

MAX_PENDING = 100

JITTER = FullJitter(
    retry_seed=42,
    base_s=0.05,
    cap_s=0.2,
)

BUDGET_LIMIT = 8
BUDGET_WINDOW_S = 1.0

POLICIES = {
    "no_retry": (1, None, None),
    "immediate": (2, None, None),
    "full_jitter": (2, JITTER, None),
    "retry_budget": (2, JITTER, BUDGET_LIMIT),
}

async def run_case(rate, enabled, policy):
    cap, jitter, limit = POLICIES[policy]

    run_id = f"r{rate}-t{int(enabled)}-{policy}"

    print(run_id, flush=True)

    start = monotonic_now() + 0.1

    schedule = build_schedule(
        start_at=start,
        rate_per_second=rate,
        count=rate * DURATION,
        deadline_budget_seconds=(
            CONFIG.request_deadline_budget_seconds
        ),
    )

    trigger = None

    if enabled:
        trigger = TemporarySlowdown(
            start + ON,
            start + OFF,
            SLOW,
        )

    service = AsyncService(CONFIG, trigger)

    await service.start()

    try:
        result = await run_open_loop(
            service,
            schedule,
            attempt_timeout=(
                CONFIG.attempt_timeout_seconds
            ),
            max_pending=MAX_PENDING,
            max_attempts=cap,
            jitter=jitter,
            budget_limit=limit,
            budget_window_s=BUDGET_WINDOW_S,
        )

    finally:
        await service.stop()

    validate_run(
        schedule,
        result,
        service,
    )

    attempts = result.attempts

    outcomes = Counter(
        a.outcome.value
        for a in attempts
    )

    reasons = Counter(
        a.retry_trigger
        for a in attempts
        if a.attempt_number > 1
    )

    late = set(
        service.late_completion_attempt_ids
    )

    counts = load_counts(
        schedule,
        result,
    )

    if counts["retries"] != (
        reasons["timeout"] + reasons["503"]
    ):
        raise ValueError(
            f"Missing retry trigger in {run_id}"
        )

    summary = {
        "run_id": run_id,
        "rate": rate,
        "trigger": enabled,
        "policy": policy,
        "max_attempts": cap,

        "budget_limit": limit,

        "budget_window_s": (
            BUDGET_WINDOW_S
            if limit is not None
            else None
        ),

        "start": start,

        **asdict(CONFIG),

        "max_pending": MAX_PENDING,
        "duration_s": DURATION,
        "on_s": ON,
        "off_s": OFF,
        "slow_s": SLOW,

        **counts,

        "success": outcomes["success"],
        "timeout": outcomes["timeout"],
        "rejected": outcomes["rejected"],
        "expired": outcomes["expired"],

        "retry_timeout": reasons["timeout"],
        "retry_503": reasons["503"],

        "accepted_retries": sum(
            a.attempt_number > 1
            and a.accepted_at is not None
            for a in attempts
        ),

        "processed": len(
            service.processed_attempt_ids
        ),

        "late": len(late),

        "max_drift_ms": max(
            (
                s.send_drift * 1000
                for s in result.samples
                if s.send_drift is not None
            ),
            default=None,
        ),
    }

    originals = {
        r.original_id: r
        for r in schedule
    }

    details = []

    for a in attempts:
        r = originals[a.original_id]

        row = asdict(a)

        row.pop("wait_limit")

        details.append({
            "run_id": run_id,

            **row,

            "outcome": a.outcome.value,

            "scheduled_at": r.scheduled_at,

            "request_deadline": r.request_deadline,

            "cutoff": a.effective_limit[0],

            "late": a.attempt_id in late,
        })

    windows = []

    for sec in range(DURATION):
        lo = start + sec
        hi = start + sec + 1

        sent = [
            a
            for a in attempts
            if lo <= a.sent_at < hi
        ]

        windows.append({
            "run_id": run_id,

            "second": sec,

            "trigger_on": (
                enabled and ON <= sec < OFF
            ),

            "originals_sent": sum(
                a.attempt_number == 1
                for a in sent
            ),

            "attempts_sent": len(sent),

            "retries_sent": sum(
                a.attempt_number > 1
                for a in sent
            ),

            **window_metrics(
                schedule,
                attempts,
                start=lo,
                end=hi,
            ),
        })

    if any(
        a.attempt_number > cap
        for a in attempts
    ):
        raise ValueError(
            f"Attempt cap exceeded in {run_id}"
        )

    first_done = {
        a.original_id: a.client_done_at
        for a in attempts
        if a.attempt_number == 1
    }

    retries = [
        a
        for a in attempts
        if a.attempt_number > 1
    ]

    if limit is not None:
        times = sorted(
            a.sent_at
            for a in retries
        )

        for i in range(limit, len(times)):
            if (
                times[i] - times[i - limit]
                < BUDGET_WINDOW_S
            ):
                raise ValueError(
                    f"Budget exceeded in {run_id}"
                )

    gaps = [
        (
            a.sent_at
            - first_done[a.original_id]
        ) * 1000
        for a in retries
    ]

    summary.update(
        retry_seed=(
            jitter.retry_seed if jitter else None
        ),

        base_s=(
            jitter.base_s if jitter else None
        ),

        cap_s=(
            jitter.cap_s if jitter else None
        ),

        mean_retry_gap_ms=(
            mean(gaps) if gaps else None
        ),

        retry_success=sum(
            a.outcome.value == "success"
            for a in retries
        ),

        goodput_per_s=sum(
            w["successful_originals"]
            for w in windows
        ) / DURATION,
    )

    return summary, details, windows

async def main():
    root = (
        Path(__file__).resolve().parents[2]
        / "results"
        / "pilot"
    )

    batch = datetime.now().strftime(
        "%Y%m%d_%H%M%S_%f"
    )

    folder = root / batch

    folder.mkdir(parents=True)

    summaries = []
    details = []
    windows = []

    for rate, enabled, policy in product(
        (48, 68),
        (False, True),
        POLICIES,
    ):
        summary, rows, bins = await run_case(
            rate,
            enabled,
            policy,
        )

        summaries.append(summary)
        details.extend(rows)
        windows.extend(bins)

    write_csv(
        folder / "day10_summary.csv",
        summaries,
    )

    write_csv(
        folder / "day10_attempts.csv",
        details,
    )

    write_csv(
        folder / "day10_windows.csv",
        windows,
    )

    with (root / "pilot_log.md").open(
        "a",
        encoding="utf-8",
    ) as log:
        log.write(
            f"\n## Day 10 · {batch}\n\n"
            f"- Rates 48 and 68/s, "
            f"{DURATION}s each, "
            f"max_pending {MAX_PENDING}\n"
            f"- Slowdown off or [{ON}, {OFF})s "
            f"at {SLOW}s\n"
            f"- {CONFIG}\n"
            f"- {JITTER}\n"
            f"- Shared budget of {BUDGET_LIMIT} "
            f"retries per rolling "
            f"{BUDGET_WINDOW_S}s "
            "in retry_budget only\n\n"
        )

        for s in summaries:
            log.write(
                f"- {s['run_id']} | "
                f"goodput {s['goodput_per_s']:.1f}/s | "
                f"retries {s['retries']} | "
                f"denied {s['budget_denied']} | "
                f"accepted retries "
                f"{s['accepted_retries']} | "
                f"successful retries "
                f"{s['retry_success']}\n"
            )

    print(folder)


if __name__ == "__main__":
    asyncio.run(main())