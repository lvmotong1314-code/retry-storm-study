from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    OriginalRequest,
)


def retry_reason(
    original: OriginalRequest,
    attempt: Attempt,
    *,
    now: float,
    max_attempts: int,
) -> str | None:
    """Return the reason for an allowed retry, or None."""

    if original.original_id != attempt.original_id:
        raise ValueError("original_id mismatch")

    if max_attempts < 1:
        raise ValueError(
            "max_attempts must be positive"
        )

    if attempt.attempt_number >= max_attempts:
        return None

    if now >= original.request_deadline:
        return None

    if attempt.outcome in (
        AttemptOutcome.TIMEOUT,
        AttemptOutcome.REJECTED,
    ):
        return attempt.failure_reason

    return None