import asyncio

from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    ExperimentConfig,
)


class AsyncService:
    """A bounded asynchronous service with a fixed worker pool."""

    def __init__(self, config: ExperimentConfig) -> None:
        self._config = config

        self._queue: asyncio.Queue[Attempt] = asyncio.Queue(
            maxsize=config.queue_capacity
        )

        self._worker_tasks: list[asyncio.Task[None]] = []

        self._accepted_attempt_ids: list[str] = []
        self._processed_attempt_ids: list[str] = []
        self._rejected_attempt_ids: list[str] = []

        self._started = False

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

    def submit(self, attempt: Attempt) -> bool:
        """Submit an attempt without waiting for queue capacity."""

        if not self._started:
            raise RuntimeError(
                "Service must be started before submission."
            )
        try:
            self._queue.put_nowait(attempt)
        except asyncio.QueueFull:
            attempt.outcome = AttemptOutcome.REJECTED
            self._rejected_attempt_ids.append(attempt.attempt_id)
            return False

        self._accepted_attempt_ids.append(attempt.attempt_id)
        return True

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
            attempt = await self._queue.get()

            try:
                await asyncio.sleep(
                    self._config.service_time_seconds
                )

                self._processed_attempt_ids.append(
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