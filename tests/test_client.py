import asyncio

import pytest

from retry_storm.client import (
    attempt_wait_limit,
    wait_for_attempt_result,
)
from retry_storm.generator import run_open_loop
from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    ExperimentConfig,
    OriginalRequest,
    monotonic_now,
)
from retry_storm.service import AsyncService

@pytest.mark.parametrize(
    "sent_at, expected_cutoff, expected_reason",
    [
        (100.00, 100.50, AttemptOutcome.TIMEOUT),
        (100.75, 101.00, AttemptOutcome.EXPIRED),
        (100.50, 101.00, AttemptOutcome.EXPIRED),
    ],
)
def test_attempt_wait_limit(
    sent_at,
    expected_cutoff,
    expected_reason,
):
    original = OriginalRequest(
        original_id="req-001",
        scheduled_at=100.0,
        request_deadline=101.0,
    )

    attempt = Attempt(
        attempt_id="req-001-attempt-1",
        original_id=original.original_id,
        attempt_number=1,
        sent_at=sent_at,
        attempt_timeout=0.5,
    )

    cutoff, reason = attempt_wait_limit(
        original,
        attempt,
    )

    assert cutoff == pytest.approx(expected_cutoff)
    assert reason == expected_reason
    assert attempt.outcome == AttemptOutcome.PENDING

@pytest.mark.parametrize(
    "already_expired",
    [True, False],
)
def test_request_deadline(already_expired):
    async def scenario():
        config = ExperimentConfig(
            worker_count=1,
            queue_capacity=1,
            service_time_seconds=0.15,
            attempt_timeout_seconds=1.0,
            request_deadline_budget_seconds=0.05,
        )

        service = AsyncService(config)

        await service.start()

        try:
            start = monotonic_now() - (
                1.0 if already_expired else 0.0
            )

            original = OriginalRequest(
                original_id="req-1",
                scheduled_at=start,
                request_deadline=start + 0.05,
            )

            result = await run_open_loop(
                service,
                [original],
                attempt_timeout=1.0,
                max_pending=1,
            )

        finally:
            await service.stop()

        assert result.dropped_original_ids == []

        if already_expired:
            assert result.expired_before_send_ids == [
                "req-1"
            ]

            assert result.attempts == []

            assert (
                result.samples[0].actual_sent_at
                is None
            )

            assert service.accepted_attempt_ids == ()

        else:
            assert result.expired_before_send_ids == []

            attempt, = result.attempts

            assert (
                attempt.outcome
                == AttemptOutcome.EXPIRED
            )

            assert service.processed_attempt_ids == (
                attempt.attempt_id,
            )

            assert attempt.client_received_at is None

            assert (
                attempt.client_done_at
                <= attempt.service_finished_at
            )

            assert attempt.failure_reason == "expired"

            assert (
                service.late_completion_attempt_ids
                == (attempt.attempt_id,)
            )

    asyncio.run(scenario())

def test_receipt_at_cutoff_is_not_success(monkeypatch):
    async def scenario():
        original = OriginalRequest(
            "r",
            100.0,
            100.5,
        )

        attempt = Attempt(
            "a",
            "r",
            1,
            100.0,
            1.0,
        )

        attempt.wait_limit = attempt_wait_limit(
            original,
            attempt,
        )

        future = (
            asyncio.get_running_loop().create_future()
        )

        future.set_result("a")

        times = iter([100.4, 100.5])

        monkeypatch.setattr(
            "retry_storm.client.monotonic_now",
            lambda: next(times),
        )

        outcome = await wait_for_attempt_result(
            attempt,
            future,
        )

        assert outcome == AttemptOutcome.EXPIRED

        assert attempt.client_received_at == 100.5
        assert attempt.client_done_at == 100.5

        assert attempt.failure_reason == "expired"

    asyncio.run(scenario())


def test_client_starts_after_cutoff(monkeypatch):
    async def scenario():
        attempt = Attempt(
            "a",
            "r",
            1,
            100.0,
            0.5,
        )

        future = (
            asyncio.get_running_loop().create_future()
        )

        monkeypatch.setattr(
            "retry_storm.client.monotonic_now",
            lambda: 100.7,
        )

        outcome = await wait_for_attempt_result(
            attempt,
            future,
        )

        assert outcome == AttemptOutcome.TIMEOUT
        assert attempt.failure_reason == "timeout"

        assert attempt.client_received_at is None
        assert attempt.client_done_at == 100.7

        assert not future.done()

    asyncio.run(scenario())