import asyncio

from retry_storm.models import (
    Attempt,
    AttemptOutcome,
)


async def wait_for_attempt_result(
    attempt: Attempt,
    result_future: asyncio.Future[str],
) -> AttemptOutcome:
    """Wait for one accepted attempt without cancelling backend work."""

    try:
        await asyncio.wait_for(
            asyncio.shield(result_future),
            timeout=attempt.attempt_timeout,
        )
    except TimeoutError:
        attempt.outcome = AttemptOutcome.TIMEOUT
        return AttemptOutcome.TIMEOUT

    attempt.outcome = AttemptOutcome.SUCCESS
    return AttemptOutcome.SUCCESS