import asyncio
from dataclasses import replace

import pytest

from retry_storm.generator import run_open_loop
from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    ExperimentConfig,
    OriginalRequest,
    monotonic_now,
)
from retry_storm.service import AsyncService
from retry_storm.validation import (
    validate_attempts,
    validate_run,
)


def test_timeout_then_retry_succeeds():
    request = OriginalRequest("A", 0.0, 1.0)

    first = Attempt(
        "A1",
        "A",
        1,
        0.0,
        0.2,
        AttemptOutcome.TIMEOUT,
    )

    retry = Attempt(
        "A2",
        "A",
        2,
        0.3,
        0.5,
        AttemptOutcome.SUCCESS,
        client_received_at=0.6,
    )

    validate_attempts(
        [request],
        [first, retry],
    )


@pytest.mark.parametrize(
    "change, error",
    [
        ({"attempt_number": 3}, "attempt sequence"),

        ({"attempt_id": "A1"}, "invalid ID"),

        ({"sent_at": 1.0}, "sent too late"),

        ({"client_received_at": 1.0}, "invalid receipt"),

        ({"attempt_timeout": 0.25}, "invalid receipt"),
    ],
)
def test_invalid_retry(change, error):
    request = OriginalRequest("A", 0.0, 1.0)

    first = Attempt(
        "A1",
        "A",
        1,
        0.0,
        0.2,
        AttemptOutcome.TIMEOUT,
    )

    retry = Attempt(
        "A2",
        "A",
        2,
        0.25,
        1.0,
        AttemptOutcome.SUCCESS,
        client_received_at=0.5,
    )

    with pytest.raises(ValueError, match=error):
        validate_attempts(
            [request],
            [first, replace(retry, **change)],
        )


def test_duplicate_success():
    request = OriginalRequest("A", 0.0, 1.0)

    a = Attempt(
        "A1",
        "A",
        1,
        0.0,
        1.0,
        AttemptOutcome.SUCCESS,
        client_received_at=0.6,
    )

    b = replace(
        a,
        attempt_id="A2",
        attempt_number=2,
        sent_at=0.2,
        client_received_at=0.7,
    )

    with pytest.raises(
        ValueError,
        match="duplicate success",
    ):
        validate_attempts([request], [a, b])


def test_run_catches_wrong_id_with_same_count():
    async def scenario():
        service = AsyncService(
            ExperimentConfig(
                1, 2, 0.001, 1.0, 2.0
            )
        )

        await service.start()

        try:
            start = monotonic_now()

            schedule = [
                OriginalRequest(
                    k,
                    start,
                    start + 2,
                )
                for k in ("A", "B")
            ]

            result = await run_open_loop(
                service,
                schedule,
                attempt_timeout=1.0,
                max_pending=2,
            )

        finally:
            await service.stop()

        validate_run(schedule, result, service)

        bad = replace(
            result,
            samples=[result.samples[0]] * 2,
        )

        with pytest.raises(
            ValueError,
            match="arrival sample mismatch",
        ):
            validate_run(schedule, bad, service)

    asyncio.run(scenario())