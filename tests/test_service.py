import asyncio

from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    ExperimentConfig,
)
from retry_storm.service import AsyncService


def make_config(
    *,
    worker_count: int = 2,
    queue_capacity: int = 10,
    service_time_seconds: float = 0.001,
) -> ExperimentConfig:
    return ExperimentConfig(
        worker_count=worker_count,
        queue_capacity=queue_capacity,
        service_time_seconds=service_time_seconds,
        attempt_timeout_seconds=0.1,
        request_deadline_budget_seconds=1.0,
    )


def make_attempt(number: int) -> Attempt:
    return Attempt(
        attempt_id=f"req-{number:03d}-attempt-1",
        original_id=f"req-{number:03d}",
        attempt_number=1,
        sent_at=0.0,
        attempt_timeout=0.1,
    )


def test_workers_process_twenty_attempts_without_loss():
    async def scenario() -> None:
        service = AsyncService(
            make_config(
                worker_count=4,
                queue_capacity=20,
            )
        )

        attempts = [
            make_attempt(number)
            for number in range(1, 21)
        ]

        await service.start()

        try:
            submission_results = [
                service.submit(attempt)
                for attempt in attempts
            ]

            await service.wait_until_idle()
        finally:
            await service.stop()

        expected_ids = {
            attempt.attempt_id
            for attempt in attempts
        }

        assert all(submission_results)
        assert set(service.accepted_attempt_ids) == expected_ids
        assert set(service.processed_attempt_ids) == expected_ids
        assert service.rejected_attempt_ids == ()
        assert service.queue_size == 0
        assert service.is_started is False
        assert service.worker_task_count == 0

    asyncio.run(scenario())


def test_full_queue_rejects_immediately():
    async def scenario() -> None:
        service = AsyncService(
            make_config(
                worker_count=1,
                queue_capacity=1,
                service_time_seconds=0.01,
            )
        )

        first = make_attempt(1)
        second = make_attempt(2)

        await service.start()

        try:
            first_result = service.submit(first)
            second_result = service.submit(second)

            await service.wait_until_idle()
        finally:
            await service.stop()

        assert first_result is True
        assert second_result is False

        assert service.accepted_attempt_ids == (
            first.attempt_id,
        )
        assert service.rejected_attempt_ids == (
            second.attempt_id,
        )
        assert service.processed_attempt_ids == (
            first.attempt_id,
        )

        assert first.outcome == AttemptOutcome.PENDING
        assert second.outcome == AttemptOutcome.REJECTED

    asyncio.run(scenario())


def test_stop_drains_accepted_work_before_shutdown():
    async def scenario() -> None:
        service = AsyncService(
            make_config(
                worker_count=2,
                queue_capacity=10,
            )
        )

        attempts = [
            make_attempt(number)
            for number in range(1, 11)
        ]

        await service.start()

        submission_results = [
            service.submit(attempt)
            for attempt in attempts
        ]

        # No explicit wait_until_idle() here.
        # stop() must drain accepted work itself.
        await service.stop()

        expected_ids = {
            attempt.attempt_id
            for attempt in attempts
        }

        assert all(submission_results)
        assert set(service.processed_attempt_ids) == expected_ids
        assert service.queue_size == 0
        assert service.is_started is False
        assert service.worker_task_count == 0

    asyncio.run(scenario())