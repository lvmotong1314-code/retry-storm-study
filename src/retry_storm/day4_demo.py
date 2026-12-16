import asyncio
import csv
from pathlib import Path

from retry_storm.client import (
    wait_for_attempt_result,
)
from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    ExperimentConfig,
    monotonic_now,
)
from retry_storm.service import AsyncService
from retry_storm.trigger import TemporarySlowdown


NORMAL_SERVICE_TIME = 0.005
SLOW_SERVICE_TIME = 0.02

TRIGGER_START_OFFSET = 0.10
TRIGGER_END_OFFSET = 0.20

PHASES = (
    ("before", 0.00),
    ("during", 0.13),
    ("after", 0.23),
)


async def sleep_until(target_time: float) -> None:
    """Sleep until one monotonic target time."""

    remaining = target_time - monotonic_now()

    if remaining > 0:
        await asyncio.sleep(remaining)


def make_config() -> ExperimentConfig:
    return ExperimentConfig(
        worker_count=1,
        queue_capacity=5,
        service_time_seconds=NORMAL_SERVICE_TIME,
        attempt_timeout_seconds=0.5,
        request_deadline_budget_seconds=1.0,
    )


def make_attempt(
    condition: str,
    phase: str,
    number: int,
) -> Attempt:
    original_id = (
        f"{condition}-{phase}-request-{number}"
    )

    return Attempt(
        attempt_id=f"{original_id}-attempt-1",
        original_id=original_id,
        attempt_number=1,
        sent_at=monotonic_now(),
        attempt_timeout=0.5,
    )


async def run_condition(
    condition: str,
    *,
    with_trigger: bool,
) -> list[dict[str, object]]:
    run_started_at = monotonic_now()

    trigger_starts_at = (
        run_started_at + TRIGGER_START_OFFSET
    )
    trigger_ends_at = (
        run_started_at + TRIGGER_END_OFFSET
    )

    trigger = None

    if with_trigger:
        trigger = TemporarySlowdown(
            starts_at=trigger_starts_at,
            ends_at=trigger_ends_at,
            slow_service_time_seconds=(
                SLOW_SERVICE_TIME
            ),
        )

    service = AsyncService(
        make_config(),
        trigger=trigger,
    )

    phase_by_attempt_id: dict[str, str] = {}
    outcome_by_attempt_id: dict[
        str,
        AttemptOutcome,
    ] = {}

    await service.start()

    try:
        for number, (phase, offset) in enumerate(
            PHASES,
            start=1,
        ):
            await sleep_until(
                run_started_at + offset
            )

            attempt = make_attempt(
                condition=condition,
                phase=phase,
                number=number,
            )

            result_future = service.submit(attempt)

            if result_future is None:
                raise RuntimeError(
                    f"Unexpected rejection: "
                    f"{attempt.attempt_id}"
                )

            phase_by_attempt_id[
                attempt.attempt_id
            ] = phase

            outcome = await wait_for_attempt_result(
                attempt,
                result_future,
            )

            outcome_by_attempt_id[
                attempt.attempt_id
            ] = outcome

        await service.wait_until_idle()
    finally:
        await service.stop()

    rows: list[dict[str, object]] = []

    for sample in service.service_time_samples:
        rows.append(
            {
                "condition": condition,
                "phase": phase_by_attempt_id[
                    sample.attempt_id
                ],
                "attempt_id": sample.attempt_id,
                "selected_at_seconds": round(
                    sample.selected_at
                    - run_started_at,
                    6,
                ),
                "service_time_seconds": (
                    sample.service_time_seconds
                ),
                "trigger_active": (
                    sample.trigger_active
                ),
                "outcome": outcome_by_attempt_id[
                    sample.attempt_id
                ].value,
                "window_start_seconds": (
                    TRIGGER_START_OFFSET
                ),
                "window_end_seconds": (
                    TRIGGER_END_OFFSET
                ),
            }
        )

    return rows


def verify_rows(
    trigger_rows: list[dict[str, object]],
    control_rows: list[dict[str, object]],
) -> None:
    assert [
        row["phase"]
        for row in trigger_rows
    ] == [
        "before",
        "during",
        "after",
    ]

    assert [
        row["trigger_active"]
        for row in trigger_rows
    ] == [
        False,
        True,
        False,
    ]

    assert [
        row["service_time_seconds"]
        for row in trigger_rows
    ] == [
        NORMAL_SERVICE_TIME,
        SLOW_SERVICE_TIME,
        NORMAL_SERVICE_TIME,
    ]

    assert all(
        row["trigger_active"] is False
        for row in control_rows
    )

    assert all(
        row["service_time_seconds"]
        == NORMAL_SERVICE_TIME
        for row in control_rows
    )

    assert all(
        row["outcome"]
        == AttemptOutcome.SUCCESS.value
        for row in trigger_rows + control_rows
    )


def write_csv(
    rows: list[dict[str, object]],
) -> Path:
    project_root = (
        Path(__file__).resolve().parents[2]
    )

    results_directory = (
        project_root / "results"
    )
    results_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    output_path = (
        results_directory
        / "day4_trigger_comparison.csv"
    )

    fieldnames = [
        "condition",
        "phase",
        "attempt_id",
        "selected_at_seconds",
        "service_time_seconds",
        "trigger_active",
        "outcome",
        "window_start_seconds",
        "window_end_seconds",
    ]

    with output_path.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as csv_file:
        writer = csv.DictWriter(
            csv_file,
            fieldnames=fieldnames,
        )

        writer.writeheader()
        writer.writerows(rows)

    return output_path


async def main() -> None:
    trigger_rows = await run_condition(
        "trigger",
        with_trigger=True,
    )

    control_rows = await run_condition(
        "control",
        with_trigger=False,
    )

    verify_rows(
        trigger_rows,
        control_rows,
    )

    all_rows = trigger_rows + control_rows
    output_path = write_csv(all_rows)

    for row in all_rows:
        print(
            row["condition"],
            row["phase"],
            row["service_time_seconds"],
            row["trigger_active"],
        )

    print(f"Saved CSV: {output_path}")


if __name__ == "__main__":
    asyncio.run(main())