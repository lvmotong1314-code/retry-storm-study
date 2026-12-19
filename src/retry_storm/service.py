import asyncio
from dataclasses import dataclass

from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    ExperimentConfig,
    monotonic_now,
)

from retry_storm.trigger import TemporarySlowdown

@dataclass(frozen=True, slots=True)
class ServiceTimeSample:
    """The service time selected when an attempt begins processing."""

    attempt_id: str
    selected_at: float
    service_time_seconds: float
    trigger_active: bool

@dataclass(slots=True)
class _QueuedAttempt:
    """An accepted attempt together with its completion notification."""

    attempt: Attempt
    result_future: asyncio.Future[str]

class AsyncService:
    """A bounded asynchronous service with a fixed worker pool."""

    def __init__(
        self,
        config: ExperimentConfig,
        trigger: TemporarySlowdown | None = None,
    ) -> None:
        self._config = config
        self._trigger = trigger

        self._queue: asyncio.Queue[_QueuedAttempt] = (
            asyncio.Queue(
                maxsize=config.queue_capacity
            )
        )

        self._worker_tasks: list[asyncio.Task[None]] = []

        self._accepted_attempt_ids: list[str] = []
        self._processed_attempt_ids: list[str] = []
        self._rejected_attempt_ids: list[str] = []
        self._late_completion_attempt_ids: list[str] = []
        self._service_time_samples: list[
            ServiceTimeSample
        ] = []

        self._started = False

    @property
    def service_time_samples(
        self,
    ) -> tuple[ServiceTimeSample, ...]:
        return tuple(self._service_time_samples)

    @property
    def queue_size(self) -> int:
        return self._queue.qsize()

    @property
    def is_started(self) -> bool:
        return self._started

    @property
    def worker_task_count(self) -> int:
        return len(self._worker_tasks)

    @property
    def processed_attempt_ids(self) -> tuple[str, ...]:
        return tuple(self._processed_attempt_ids)

    @property
    def rejected_attempt_ids(self) -> tuple[str, ...]:
        return tuple(self._rejected_attempt_ids)

    @property
    def accepted_attempt_ids(self) -> tuple[str, ...]:
        return tuple(self._accepted_attempt_ids)

    @property
    def late_completion_attempt_ids(
        self,
    ) -> tuple[str, ...]:
        return tuple(
            self._late_completion_attempt_ids
        )

    def submit(
        self,
        attempt: Attempt,
    ) -> asyncio.Future[str] | None:
        """Submit an attempt and return its completion Future."""

        if not self._started:
            raise RuntimeError(
                "Service must be started before submission."
            )

        loop = asyncio.get_running_loop()

        result_future: asyncio.Future[str] = (
            loop.create_future()
        )

        queued_attempt = _QueuedAttempt(
            attempt=attempt,
            result_future=result_future,
        )

        try:
            self._queue.put_nowait(queued_attempt)
        except asyncio.QueueFull:
            attempt.client_done_at = monotonic_now()

            attempt.outcome = AttemptOutcome.REJECTED

            self._rejected_attempt_ids.append(
                attempt.attempt_id
            )

            result_future.cancel()
            return None

        attempt.accepted_at = monotonic_now()

        self._accepted_attempt_ids.append(
            attempt.attempt_id
        )

        return result_future

    async def start(self) -> None:
        """Start the fixed worker pool."""

        if self._started:
            raise RuntimeError(
                "Service is already started."
            )

        self._started = True

        for worker_index in range(
            self._config.worker_count
        ):
            task = asyncio.create_task(
                self._worker_loop(),
                name=f"retry-storm-worker-{worker_index}",
            )
            self._worker_tasks.append(task)

    async def _worker_loop(self) -> None:
        """Continuously process attempts from the queue."""

        while True:
            queued_attempt = await self._queue.get()

            try:
                attempt = queued_attempt.attempt
                result_future = (
                    queued_attempt.result_future
                )
                service_started_at = monotonic_now()
                attempt.service_started_at = service_started_at

                if self._trigger is None:
                    trigger_active = False
                    selected_service_time = (
                        self._config.service_time_seconds
                    )
                else:
                    trigger_active = self._trigger.is_active_at(
                        service_started_at
                    )

                    selected_service_time = (
                        self._trigger.service_time_at(
                            timestamp=service_started_at,
                            normal_service_time_seconds=(
                                self._config.service_time_seconds
                            ),
                        )
                    )

                self._service_time_samples.append(
                    ServiceTimeSample(
                        attempt_id=attempt.attempt_id,
                        selected_at=service_started_at,
                        service_time_seconds=(
                            selected_service_time
                        ),
                        trigger_active=trigger_active,
                    )
                )

                await asyncio.sleep(selected_service_time)

                finished_at = monotonic_now()
                attempt.service_finished_at = finished_at

                self._processed_attempt_ids.append(
                    attempt.attempt_id
                )

                cutoff, _ = attempt.effective_limit

                if (
                    finished_at >= cutoff
                    or attempt.outcome in (
                        AttemptOutcome.TIMEOUT,
                        AttemptOutcome.EXPIRED,
                    )
                ):
                    self._late_completion_attempt_ids.append(
                        attempt.attempt_id
                    )


                if not result_future.done():
                    result_future.set_result(
                        attempt.attempt_id
                    )
            finally:
                self._queue.task_done()

    async def wait_until_idle(self) -> None:
        """Wait until every accepted queue item is processed."""

        if not self._started:
            raise RuntimeError(
                "Service is not started."
            )

        await self._queue.join()

    async def stop(self) -> None:
        """Finish accepted work and stop all workers."""

        if not self._started:
            return

        await self.wait_until_idle()

        for task in self._worker_tasks:
            task.cancel()

        await asyncio.gather(
            *self._worker_tasks,
            return_exceptions=True,
        )

        self._worker_tasks.clear()
        self._started = False