import asyncio

import pytest

from retry_storm.client import (
    attempt_wait_limit,
    finish_request,
)
from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    ExperimentConfig,
    OriginalRequest,
    monotonic_now,
)
from retry_storm.service import AsyncService

from unittest.mock import Mock

import retry_storm.client as client

from retry_storm.retry_policy import FullJitter


@pytest.mark.parametrize("cap", [1, 2])
def test_timeout_keeps_backend_work(cap):
    async def scenario():
        service = AsyncService(
            ExperimentConfig(
                1, 1, 0.1, 0.01, 1.0
            )
        )

        await service.start()

        try:
            now = monotonic_now()

            original = OriginalRequest(
                "r",
                now,
                now + 1.0,
            )

            first = Attempt(
                "r-attempt-1",
                "r",
                1,
                now,
                0.01,
            )

            first.wait_limit = attempt_wait_limit(
                original,
                first,
            )

            future = service.submit(first)

            attempts = [first]

            outcome = await finish_request(
                service,
                original,
                first,
                future,
                attempts,
                max_attempts=cap,
            )

        finally:
            await service.stop()

        assert outcome == AttemptOutcome.TIMEOUT

        assert len(attempts) == cap

        assert len(
            service.processed_attempt_ids
        ) == cap

        assert len(
            service.late_completion_attempt_ids
        ) == cap

        if cap == 2:
            second = attempts[1]

            assert second.retry_trigger == "timeout"
            assert second.attempt_number == 2

            assert (
                second.sent_at
                < first.service_finished_at
            )

    asyncio.run(scenario())


def test_rejected_then_success():
    async def scenario():
        service = AsyncService(
            ExperimentConfig(
                1, 1, 0.01, 0.5, 1.0
            )
        )

        await service.start()

        try:
            now = monotonic_now()

            service.submit(
                Attempt(
                    "busy-1",
                    "busy",
                    1,
                    now,
                    0.5,
                )
            )

            original = OriginalRequest(
                "r",
                now,
                now + 1.0,
            )

            first = Attempt(
                "r-attempt-1",
                "r",
                1,
                now,
                0.5,
            )

            first.wait_limit = attempt_wait_limit(
                original,
                first,
            )

            future = service.submit(first)

            assert future is None

            attempts = [first]

            outcome = await finish_request(
                service,
                original,
                first,
                future,
                attempts,
                max_attempts=2,
            )

        finally:
            await service.stop()

        assert (
            first.outcome
            == AttemptOutcome.REJECTED
        )

        assert outcome == AttemptOutcome.SUCCESS

        assert len(attempts) == 2

        assert attempts[1].retry_trigger == "503"

    asyncio.run(scenario())

@pytest.mark.parametrize(
    "deadline, expected_sleeps, expected_attempts",
    [
        (1.000, 1, 2),
        (0.020, 0, 1),
        (0.025, 1, 1),
    ],
)
def test_jitter_retry_limits(
    monkeypatch,
    deadline,
    expected_sleeps,
    expected_attempts,
):
    now = 0.0
    sleeps = []

    async def fake_sleep(delay):
        nonlocal now

        sleeps.append(delay)
        now += delay + 0.010

    def reject(attempt):
        attempt.outcome = AttemptOutcome.REJECTED
        return None

    monkeypatch.setattr(
        client,
        "monotonic_now",
        lambda: now,
    )

    monkeypatch.setattr(
        client,
        "full_jitter_delay",
        lambda *a, **kw: 0.020,
    )

    monkeypatch.setattr(
        client.asyncio,
        "sleep",
        fake_sleep,
    )

    service = Mock(spec=AsyncService)
    service.submit.side_effect = reject

    original = OriginalRequest(
        "r",
        0.0,
        deadline,
    )

    first = Attempt(
        "r-attempt-1",
        "r",
        1,
        0.0,
        0.5,
    )

    future = service.submit(first)

    attempts = [first]

    outcome = asyncio.run(
        finish_request(
            service,
            original,
            first,
            future,
            attempts,
            max_attempts=2,
            jitter=FullJitter(retry_seed=42),
        )
    )

    assert sleeps == [0.020] * expected_sleeps
    assert service.submit.call_count == expected_attempts
    assert len(attempts) == expected_attempts
    assert outcome == AttemptOutcome.REJECTED