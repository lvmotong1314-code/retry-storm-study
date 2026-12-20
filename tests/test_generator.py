import asyncio

import pytest

from retry_storm.generator import (
    build_schedule,
    run_open_loop,
)
from retry_storm.models import (
    AttemptOutcome,
    ExperimentConfig,
    monotonic_now,
)
from retry_storm.service import AsyncService

from retry_storm.metrics import (
    load_counts,
    window_metrics,
)
from retry_storm.validation import validate_run

from unittest.mock import Mock

from retry_storm.retry_policy import FullJitter


def test_schedule_at_twenty_requests_per_second():
    requests = build_schedule(
        start_at=100.0,
        rate_per_second=20,
        count=5,
        deadline_budget_seconds=1.0,
    )

    times = [
        r.scheduled_at
        for r in requests
    ]

    assert times == pytest.approx(
        [
            100.00,
            100.05,
            100.10,
            100.15,
            100.20,
        ]
    )

    assert len(
        {r.original_id for r in requests}
    ) == 5

    assert (
        requests[1].request_deadline
        == pytest.approx(101.05)
    )


def test_schedule_rejects_zero_rate():
    with pytest.raises(ValueError):
        build_schedule(
            start_at=100.0,
            rate_per_second=0,
            count=5,
            deadline_budget_seconds=1.0,
        )

def test_open_loop_sends_while_worker_is_busy():
    async def scenario() -> None:
        config = ExperimentConfig(
            worker_count=1,
            queue_capacity=2,
            service_time_seconds=0.2,
            attempt_timeout_seconds=1.0,
            request_deadline_budget_seconds=2.0,
        )

        service = AsyncService(config)

        await service.start()

        try:
            schedule = build_schedule(
                start_at=monotonic_now(),
                rate_per_second=20,
                count=2,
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
                max_pending=2,
            )

        finally:
            await service.stop()

        assert result.dropped_original_ids == []

        first, second = result.attempts

        assert first.outcome == AttemptOutcome.SUCCESS
        assert second.outcome == AttemptOutcome.SUCCESS

        first_sample = service.service_time_samples[0]

        assert (
            first_sample.selected_at
            <= second.sent_at
            < first_sample.selected_at
            + first_sample.service_time_seconds
        )

    asyncio.run(scenario())

@pytest.mark.parametrize(
    "timeout",
    [1.0, 0.01],
)
def test_max_pending_tracks_client_waiters(timeout):
    async def scenario() -> None:
        config = ExperimentConfig(
            worker_count=1,
            queue_capacity=2,
            service_time_seconds=0.2,
            attempt_timeout_seconds=timeout,
            request_deadline_budget_seconds=2.0,
        )

        service = AsyncService(config)

        await service.start()

        try:
            schedule = build_schedule(
                start_at=monotonic_now(),
                rate_per_second=20,
                count=2,
                deadline_budget_seconds=2.0,
            )

            result = await run_open_loop(
                service,
                schedule,
                attempt_timeout=timeout,
                max_pending=1,
            )

        finally:
            await service.stop()

        assert (
            len(result.attempts)
            + len(result.dropped_original_ids)
            == 2
        )

        assert service.rejected_attempt_ids == ()

        if timeout == 1.0:
            assert result.dropped_original_ids == [
                "req-002"
            ]

            assert service.accepted_attempt_ids == (
                "req-001-attempt-1",
            )

            assert (
                result.attempts[0].outcome
                == AttemptOutcome.SUCCESS
            )

        else:
            assert result.dropped_original_ids == []

            assert all(
                a.outcome == AttemptOutcome.TIMEOUT
                for a in result.attempts
            )

            assert (
                len(service.late_completion_attempt_ids)
                == 2
            )

    asyncio.run(scenario())

@pytest.mark.parametrize(
    "timeout",
    [1.0, 0.01],
)
def test_arrival_samples_with_pending_limit(timeout):
    async def scenario() -> None:
        config = ExperimentConfig(
            worker_count=1,
            queue_capacity=2,
            service_time_seconds=0.2,
            attempt_timeout_seconds=timeout,
            request_deadline_budget_seconds=2.0,
        )

        service = AsyncService(config)

        await service.start()

        try:
            schedule = build_schedule(
                start_at=monotonic_now(),
                rate_per_second=20,
                count=2,
                deadline_budget_seconds=2.0,
            )

            result = await run_open_loop(
                service,
                schedule,
                attempt_timeout=timeout,
                max_pending=1,
            )

        finally:
            await service.stop()

        first, second = result.samples

        assert (
            first.actual_sent_at
            == result.attempts[0].sent_at
        )

        assert (
            second.scheduled_at
            == schedule[1].scheduled_at
        )

        assert second.event_loop_lag >= 0

        assert service.rejected_attempt_ids == ()

        assert (
            len(result.attempts)
            + len(result.dropped_original_ids)
            == 2
        )

        if timeout == 1.0:
            assert result.dropped_original_ids == [
                "req-002"
            ]

            assert second.actual_sent_at is None
            assert second.send_drift is None

            assert (
                result.attempts[0].outcome
                == AttemptOutcome.SUCCESS
            )

        else:
            assert result.dropped_original_ids == []

            assert (
                second.actual_sent_at
                == result.attempts[1].sent_at
            )

            assert second.send_drift == pytest.approx(
                result.attempts[1].sent_at
                - schedule[1].scheduled_at
            )

            assert (
                len(service.late_completion_attempt_ids)
                == 2
            )

    asyncio.run(scenario())

@pytest.mark.parametrize("cap", [1, 2])
def test_retry_on_full_queue(cap):
    async def scenario():
        service = AsyncService(
            ExperimentConfig(
                1, 1, 0.2, 1.0, 2.0
            )
        )

        await service.start()

        try:
            start = monotonic_now() + 0.02

            schedule = build_schedule(
                start_at=start,
                rate_per_second=20,
                count=3,
                deadline_budget_seconds=2.0,
            )

            result = await run_open_loop(
                service,
                schedule,
                attempt_timeout=1.0,
                max_pending=3,
                max_attempts=cap,
            )

        finally:
            await service.stop()

        validate_run(
            schedule,
            result,
            service,
        )

        counts = load_counts(
            schedule,
            result,
        )

        stats = window_metrics(
            schedule,
            result.attempts,
            start=start,
            end=start + 1.0,
        )

        assert len(result.samples) == 3
        assert counts["submitted"] == 3

        assert counts["retries"] == cap - 1
        assert counts["attempts"] == 2 + cap

        assert counts["amplification"] == pytest.approx(
            (2 + cap) / 3
        )

        assert stats["successful_originals"] == 2
        assert stats["goodput_per_s"] == 2.0

        third = [
            a
            for a in result.attempts
            if a.original_id == "req-003"
        ]

        assert len(third) == cap

        assert all(
            a.outcome == AttemptOutcome.REJECTED
            for a in third
        )

        if cap == 2:
            assert third[1].retry_trigger == "503"

    asyncio.run(scenario())

def test_pending_slot_held_during_retry():
    async def scenario():
        service = AsyncService(
            ExperimentConfig(
                1, 1, 0.3, 0.1, 2.0
            )
        )

        await service.start()

        try:
            schedule = build_schedule(
                start_at=monotonic_now() + 0.02,
                rate_per_second=1 / 0.15,
                count=2,
                deadline_budget_seconds=2.0,
            )

            result = await run_open_loop(
                service,
                schedule,
                attempt_timeout=0.1,
                max_pending=1,
                max_attempts=2,
            )

        finally:
            await service.stop()

        validate_run(
            schedule,
            result,
            service,
        )

        first, retry = result.attempts

        assert retry.retry_trigger == "timeout"

        assert (
            first.original_id
            == retry.original_id
            == "req-001"
        )

        assert (
            retry.sent_at
            < result.samples[1].woke_at
            < retry.client_done_at
        )

        assert result.dropped_original_ids == [
            "req-002"
        ]

        assert (
            result.samples[1].actual_sent_at
            is None
        )

    asyncio.run(scenario())

def test_retry_budget_shared_and_reset():
    def reject(attempt):
        attempt.outcome = AttemptOutcome.REJECTED
        attempt.client_done_at = monotonic_now()
        return None

    async def scenario():
        for _ in range(2):
            service = Mock(spec=AsyncService)
            service.submit.side_effect = reject

            schedule = build_schedule(
                start_at=monotonic_now(),
                rate_per_second=1000,
                count=5,
                deadline_budget_seconds=5.0,
            )

            result = await run_open_loop(
                service,
                schedule,
                attempt_timeout=0.5,
                max_pending=5,
                max_attempts=2,
                jitter=FullJitter(retry_seed=42),
                budget_limit=2,
                budget_window_s=60.0,
            )

            counts = load_counts(
                schedule,
                result,
            )

            assert counts["submitted"] == 5
            assert counts["retries"] == 2
            assert counts["budget_denied"] == 3

            assert (
                counts["attempts"]
                == service.submit.call_count
                == 7
            )

    asyncio.run(scenario())