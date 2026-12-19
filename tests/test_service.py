import asyncio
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


def make_attempt(
    number: int,
    *,
    attempt_timeout: float = 0.1,
) -> Attempt:
    return Attempt(
        attempt_id=f"req-{number:03d}-attempt-1",
        original_id=f"req-{number:03d}",
        attempt_number=1,
        sent_at=monotonic_now(),
        attempt_timeout=attempt_timeout,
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

        assert all(
            result_future is not None
            for result_future in submission_results
        )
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

        assert first_result is not None
        assert second_result is None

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
        assert second.failure_reason == "503"

        assert second.accepted_at is None
        assert second.service_started_at is None
        assert second.service_finished_at is None
        assert second.client_received_at is None

        assert second.client_done_at >= second.sent_at
        assert (
            second.attempt_id
            not in service.late_completion_attempt_ids
        )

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

        assert all(
            result_future is not None
            for result_future in submission_results
        )
        assert set(service.processed_attempt_ids) == expected_ids
        assert service.queue_size == 0
        assert service.is_started is False
        assert service.worker_task_count == 0

    asyncio.run(scenario())

def test_worker_delivers_result_through_attempt_future():
    async def scenario() -> None:
        service = AsyncService(
            make_config(
                worker_count=1,
                queue_capacity=1,
                service_time_seconds=0.01,
            )
        )

        attempt = make_attempt(1)

        await service.start()

        try:
            result_future = service.submit(attempt)

            assert result_future is not None

            outcome = await wait_for_attempt_result(
                attempt,
                result_future,
            )

            result = result_future.result()

            await service.wait_until_idle()
        finally:
            await service.stop()

        assert outcome == AttemptOutcome.SUCCESS
        assert attempt.outcome == AttemptOutcome.SUCCESS

        assert result == attempt.attempt_id

        assert attempt.failure_reason is None

        assert (
            attempt.sent_at
            <= attempt.accepted_at
            <= attempt.service_started_at
            <= attempt.service_finished_at
            <= attempt.client_received_at
            == attempt.client_done_at
            < attempt.effective_limit[0]
        )

        assert result_future.done() is True
        assert result_future.cancelled() is False

        assert service.accepted_attempt_ids == (
            attempt.attempt_id,
        )

        assert service.processed_attempt_ids == (
            attempt.attempt_id,
        )

        assert (
            service.late_completion_attempt_ids
            == ()
        )

    asyncio.run(scenario())


def test_timeout_does_not_cancel_accepted_work():
    async def scenario() -> None:
        service = AsyncService(
            make_config(
                worker_count=1,
                queue_capacity=1,
                service_time_seconds=0.05,
            )
        )

        attempt = make_attempt(
            1,
            attempt_timeout=0.01,
        )

        await service.start()

        try:
            result_future = service.submit(attempt)

            assert result_future is not None

            outcome = await wait_for_attempt_result(
                attempt,
                result_future,
            )

            assert outcome == AttemptOutcome.TIMEOUT
            assert (
                attempt.outcome
                == AttemptOutcome.TIMEOUT
            )

            # Client 已经超时，但原始 Future 没被取消，
            # 而且 worker 此时还没有完成。
            assert result_future.done() is False
            assert result_future.cancelled() is False

            # 等待服务端已经接受的后台工作真正完成。
            await service.wait_until_idle()
        finally:
            await service.stop()

        assert result_future.done() is True
        assert result_future.cancelled() is False
        assert (
            result_future.result()
            == attempt.attempt_id
        )

        assert service.accepted_attempt_ids == (
            attempt.attempt_id,
        )

        assert service.rejected_attempt_ids == ()

        assert service.processed_attempt_ids == (
            attempt.attempt_id,
        )

        assert attempt.failure_reason == "timeout"

        assert attempt.client_received_at is None

        assert (
            attempt.client_done_at
            <= attempt.service_finished_at
        )

        assert (
            service.late_completion_attempt_ids
            == (attempt.attempt_id,)
        )

        # 服务端迟到完成不能改写客户端的超时结果。
        assert (
            attempt.outcome
            == AttemptOutcome.TIMEOUT
        )

    asyncio.run(scenario())

def test_each_attempt_has_independent_future():
    async def scenario() -> None:
        service = AsyncService(
            make_config(
                worker_count=1,
                queue_capacity=2,
                service_time_seconds=0.001,
            )
        )

        first = make_attempt(1)
        second = make_attempt(2)

        await service.start()

        try:
            first_future = service.submit(first)
            second_future = service.submit(second)

            assert first_future is not None
            assert second_future is not None
            assert first_future is not second_future

            outcomes = await asyncio.gather(
                wait_for_attempt_result(
                    first,
                    first_future,
                ),
                wait_for_attempt_result(
                    second,
                    second_future,
                ),
            )

            await service.wait_until_idle()
        finally:
            await service.stop()

        assert outcomes == [
            AttemptOutcome.SUCCESS,
            AttemptOutcome.SUCCESS,
        ]

        assert first_future.result() == first.attempt_id
        assert second_future.result() == second.attempt_id

    asyncio.run(scenario())

def test_service_uses_slow_time_during_active_trigger():
    async def scenario() -> None:
        now = monotonic_now()

        trigger = TemporarySlowdown(
            starts_at=now - 1.0,
            ends_at=now + 1.0,
            slow_service_time_seconds=0.02,
        )

        service = AsyncService(
            make_config(
                worker_count=1,
                queue_capacity=1,
                service_time_seconds=0.001,
            ),
            trigger=trigger,
        )

        attempt = make_attempt(
            1,
            attempt_timeout=0.1,
        )

        await service.start()

        try:
            result_future = service.submit(attempt)

            assert result_future is not None

            outcome = await wait_for_attempt_result(
                attempt,
                result_future,
            )

            await service.wait_until_idle()
        finally:
            await service.stop()

        assert outcome == AttemptOutcome.SUCCESS

        assert len(service.service_time_samples) == 1

        sample = service.service_time_samples[0]

        assert sample.attempt_id == attempt.attempt_id
        assert sample.trigger_active is True

        assert (
            sample.service_time_seconds
            == trigger.slow_service_time_seconds
        )

        assert (
            trigger.starts_at
            <= sample.selected_at
            < trigger.ends_at
        )

    asyncio.run(scenario())

def test_service_recovers_after_trigger_ends():
    async def scenario() -> None:
        normal_service_time = 0.005
        slow_service_time = 0.02

        now = monotonic_now()

        trigger = TemporarySlowdown(
            starts_at=now - 1.0,
            ends_at=now + 0.08,
            slow_service_time_seconds=(
                slow_service_time
            ),
        )

        service = AsyncService(
            make_config(
                worker_count=1,
                queue_capacity=1,
                service_time_seconds=(
                    normal_service_time
                ),
            ),
            trigger=trigger,
        )

        first = make_attempt(
            1,
            attempt_timeout=0.2,
        )

        second = make_attempt(
            2,
            attempt_timeout=0.2,
        )

        await service.start()

        try:
            first_future = service.submit(first)

            assert first_future is not None

            first_outcome = (
                await wait_for_attempt_result(
                    first,
                    first_future,
                )
            )

            # 计算距离 trigger 真正结束还剩多少时间。
            seconds_until_trigger_end = (
                trigger.ends_at - monotonic_now()
            )

            if seconds_until_trigger_end > 0:
                await asyncio.sleep(
                    seconds_until_trigger_end + 0.01
                )

            second.sent_at = monotonic_now()

            second_future = service.submit(second)

            assert second_future is not None

            second_outcome = (
                await wait_for_attempt_result(
                    second,
                    second_future,
                )
            )

            await service.wait_until_idle()
        finally:
            await service.stop()

        assert first_outcome == AttemptOutcome.SUCCESS
        assert second_outcome == AttemptOutcome.SUCCESS

        assert len(service.service_time_samples) == 2

        first_sample = service.service_time_samples[0]
        second_sample = service.service_time_samples[1]

        # 第一个 attempt 在 trigger 内开始。
        assert first_sample.attempt_id == first.attempt_id
        assert first_sample.trigger_active is True
        assert (
            first_sample.service_time_seconds
            == slow_service_time
        )
        assert (
            trigger.starts_at
            <= first_sample.selected_at
            < trigger.ends_at
        )

        # 第二个 attempt 在 trigger 结束后开始。
        assert (
            second_sample.attempt_id
            == second.attempt_id
        )
        assert second_sample.trigger_active is False
        assert (
            second_sample.service_time_seconds
            == normal_service_time
        )
        assert (
            second_sample.selected_at
            >= trigger.ends_at
        )

    asyncio.run(scenario())