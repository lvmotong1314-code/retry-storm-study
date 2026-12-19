import pytest

from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    OriginalRequest,
)
from retry_storm.retry_policy import retry_reason


@pytest.mark.parametrize(
    "outcome, number, cap, now, expected",
    [
        (AttemptOutcome.TIMEOUT, 1, 1, 100.51, None),
        (AttemptOutcome.REJECTED, 1, 1, 100.01, None),

        (AttemptOutcome.TIMEOUT, 1, 2, 100.51, "timeout"),
        (AttemptOutcome.REJECTED, 1, 2, 100.01, "503"),

        (AttemptOutcome.REJECTED, 2, 2, 100.52, None),

        (AttemptOutcome.TIMEOUT, 1, 2, 101.00, None),
        (AttemptOutcome.TIMEOUT, 1, 2, 101.01, None),

        (AttemptOutcome.SUCCESS, 1, 2, 100.10, None),
        (AttemptOutcome.PENDING, 1, 2, 100.10, None),
        (AttemptOutcome.EXPIRED, 1, 2, 101.00, None),
    ],
)
def test_retry_reason(
    outcome,
    number,
    cap,
    now,
    expected,
):
    original = OriginalRequest(
        "req-001",
        100.0,
        101.0,
    )

    attempt = Attempt(
        attempt_id=f"req-001-attempt-{number}",
        original_id=original.original_id,
        attempt_number=number,
        sent_at=100.0 if number == 1 else 100.51,
        attempt_timeout=0.5,
        outcome=outcome,
    )

    reason = retry_reason(
        original,
        attempt,
        now=now,
        max_attempts=cap,
    )

    assert reason == expected