import asyncio

from retry_storm.client import (
    attempt_wait_limit,
    finish_request,
)
from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    OriginalRequest,
    monotonic_now,
)
from retry_storm.service import AsyncService
from dataclasses import dataclass
from retry_storm.retry_policy import (
    FullJitter,
    RetryBudget,
)

@dataclass(frozen=True, slots=True)
class ArrivalSample:
    """Timing information for one scheduled original request."""

    original_id: str
    scheduled_at: float
    woke_at: float
    actual_sent_at: float | None

    @property
    def event_loop_lag(self) -> float:
        return max(
            0.0,
            self.woke_at - self.scheduled_at,
        )

    @property
    def send_drift(self) -> float | None:
        if self.actual_sent_at is None:
            return None

        return (
            self.actual_sent_at - self.scheduled_at
        )

@dataclass
class GeneratorResult:
    """Results produced by one open-loop generator run."""

    attempts: list[Attempt]
    dropped_original_ids: list[str]
    samples: list[ArrivalSample]
    expired_before_send_ids: list[str]
    budget_denied: int = 0

def build_schedule(
    *,
    start_at: float,
    rate_per_second: float,
    count: int,
    deadline_budget_seconds: float,
) -> list[OriginalRequest]:
    """Build a fixed-rate schedule of original requests."""

    if rate_per_second <= 0:
        raise ValueError(
            "rate_per_second must be positive"
        )

    if count < 0:
        raise ValueError(
            "count must be non-negative"
        )

    requests = []

    for i in range(count):
        scheduled_at = start_at + i / rate_per_second

        request = OriginalRequest(
            original_id=f"req-{i + 1:03d}",
            scheduled_at=scheduled_at,
            request_deadline=(
                scheduled_at + deadline_budget_seconds
            ),
        )

        requests.append(request)

    return requests

async def run_open_loop(
    service: AsyncService,
    schedule: list[OriginalRequest],
    *,
    attempt_timeout: float,
    max_pending: int,
    max_attempts: int = 1,
    jitter: FullJitter | None = None,
    budget_limit: int | None = None,
    budget_window_s: float = 1.0,
) -> GeneratorResult:
    """Submit requests with a bounded number of client tasks."""

    if max_pending < 1:
        raise ValueError(
            "max_pending must be positive"
        )

    if max_attempts < 1:
        raise ValueError(
            "max_attempts must be positive"
        )

    budget = None

    if budget_limit is not None:
        budget = RetryBudget(
            limit=budget_limit,
            window_s=budget_window_s,
        )

    attempts: list[Attempt] = []
    dropped: list[str] = []
    expired: list[str] = []
    samples: list[ArrivalSample] = []

    pending: set[
        asyncio.Task[AttemptOutcome]
    ] = set()

    try:
        for original in schedule:
            remaining = (
                original.scheduled_at - monotonic_now()
            )

            await asyncio.sleep(
                max(0.0, remaining)
            )

            woke_at = monotonic_now()

            # Remove completed client tasks.
            for task in pending.copy():
                if task.done():
                    pending.remove(task)
                    task.result()

            # Drop the original request if the generator is full.
            sent_at = monotonic_now()

            expired_now = (
                sent_at >= original.request_deadline
            )

            if expired_now or len(pending) >= max_pending:
                if expired_now:
                    expired.append(original.original_id)
                else:
                    dropped.append(original.original_id)

                samples.append(
                    ArrivalSample(
                        original_id=original.original_id,
                        scheduled_at=original.scheduled_at,
                        woke_at=woke_at,
                        actual_sent_at=None,
                    )
                )

                continue

            attempt = Attempt(
                attempt_id=(
                    f"{original.original_id}-attempt-1"
                ),
                original_id=original.original_id,
                attempt_number=1,
                sent_at=sent_at,
                attempt_timeout=attempt_timeout,
            )

            attempt.wait_limit = attempt_wait_limit(
                original,
                attempt,
            )

            result_future = service.submit(attempt)

            attempts.append(attempt)

            samples.append(
                ArrivalSample(
                    original_id=original.original_id,
                    scheduled_at=original.scheduled_at,
                    woke_at=woke_at,
                    actual_sent_at=attempt.sent_at,
                )
            )

            if result_future is None and max_attempts == 1:
                continue

            task = asyncio.create_task(
                finish_request(
                    service,
                    original,
                    attempt,
                    result_future,
                    attempts,
                    max_attempts=max_attempts,
                    jitter=jitter,
                    budget=budget,
                )
            )

            pending.add(task)

    finally:
        await asyncio.gather(*pending)

    return GeneratorResult(
        attempts=attempts,
        dropped_original_ids=dropped,
        samples=samples,
        expired_before_send_ids=expired,

        budget_denied=(
            budget.denied
            if budget is not None
            else 0
        ),
    )