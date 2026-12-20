import asyncio

from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    OriginalRequest,
    monotonic_now,
)

from retry_storm.retry_policy import (
    FullJitter,
    RetryBudget,
    full_jitter_delay,
    make_retry_rng,
    retry_reason,
)
from retry_storm.service import AsyncService

def attempt_wait_limit(
    original: OriginalRequest,
    attempt: Attempt,
) -> tuple[float, AttemptOutcome]:
    """Return the absolute cutoff and the outcome if it is reached."""

    if attempt.original_id != original.original_id:
        raise ValueError(
            "Attempt belongs to a different request."
        )

    timeout_at = (
        attempt.sent_at + attempt.attempt_timeout
    )

    if original.request_deadline <= timeout_at:
        return (
            original.request_deadline,
            AttemptOutcome.EXPIRED,
        )

    return (
        timeout_at,
        AttemptOutcome.TIMEOUT,
    )

async def wait_for_attempt_result(
    attempt: Attempt,
    result_future: asyncio.Future[str],
) -> AttemptOutcome:
    """Wait for the result and record client-side timestamps."""

    cutoff, reason = attempt.effective_limit

    now = monotonic_now()
    remaining = cutoff - now

    if remaining <= 0:
        attempt.client_done_at = now
        attempt.outcome = reason
        return reason

    try:
        await asyncio.wait_for(
            asyncio.shield(result_future),
            timeout=remaining,
        )

    except TimeoutError:
        attempt.client_done_at = monotonic_now()
        attempt.outcome = reason

    else:
        received_at = monotonic_now()

        attempt.client_received_at = received_at
        attempt.client_done_at = received_at

        if received_at < cutoff:
            attempt.outcome = AttemptOutcome.SUCCESS
        else:
            attempt.outcome = reason

    return attempt.outcome

async def finish_request(
    service: AsyncService,
    original: OriginalRequest,
    attempt: Attempt,
    result_future: asyncio.Future[str] | None,
    attempts: list[Attempt],
    *,
    max_attempts: int = 1,
    jitter: FullJitter | None = None,
    budget: RetryBudget | None = None,
) -> AttemptOutcome:
    """Continue a request after its first attempt was submitted and logged."""

    rng = None

    while True:
        if result_future is not None:
            await wait_for_attempt_result(
                attempt,
                result_future,
            )

        reason = retry_reason(
            original,
            attempt,
            now=monotonic_now(),
            max_attempts=max_attempts,
        )

        if reason is None:
            return attempt.outcome

        delay = 0.0

        if jitter is not None:
            if rng is None:
                rng = make_retry_rng(
                    retry_seed=jitter.retry_seed,
                    original_id=original.original_id,
                )

            delay = full_jitter_delay(
                attempt.attempt_number,
                base_s=jitter.base_s,
                cap_s=jitter.cap_s,
                rng=rng,
            )

        if monotonic_now() + delay >= original.request_deadline:
            return attempt.outcome

        await asyncio.sleep(delay)

        sent_at = monotonic_now()

        if sent_at >= original.request_deadline:
            return attempt.outcome

        if budget is not None and not budget.try_acquire(sent_at):
            return attempt.outcome

        number = attempt.attempt_number + 1

        attempt = Attempt(
            attempt_id=(
                f"{original.original_id}-attempt-{number}"
            ),
            original_id=original.original_id,
            attempt_number=number,
            sent_at=sent_at,
            attempt_timeout=attempt.attempt_timeout,
            retry_trigger=reason,
        )

        attempt.wait_limit = attempt_wait_limit(
            original,
            attempt,
        )

        result_future = service.submit(attempt)

        attempts.append(attempt)