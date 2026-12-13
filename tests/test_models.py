from dataclasses import FrozenInstanceError

import pytest

from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    ExperimentConfig,
    OriginalRequest,
    monotonic_now,
)


def test_one_original_request_can_have_multiple_attempts():
    now = monotonic_now()

    original = OriginalRequest(
        original_id="req-001",
        scheduled_at=now,
        request_deadline=now + 1.0,
    )

    first_attempt = Attempt(
        attempt_id="req-001-attempt-1",
        original_id=original.original_id,
        attempt_number=1,
        sent_at=now,
        attempt_timeout=0.1,
    )

    retry_attempt = Attempt(
        attempt_id="req-001-attempt-2",
        original_id=original.original_id,
        attempt_number=2,
        sent_at=now + 0.2,
        attempt_timeout=0.1,
    )

    assert first_attempt.original_id == original.original_id
    assert retry_attempt.original_id == original.original_id

    assert first_attempt.attempt_id != retry_attempt.attempt_id
    assert first_attempt.attempt_number == 1
    assert retry_attempt.attempt_number == 2

    assert first_attempt.outcome == AttemptOutcome.PENDING
    assert retry_attempt.outcome == AttemptOutcome.PENDING


def test_original_request_is_immutable():
    now = monotonic_now()

    original = OriginalRequest(
        original_id="req-001",
        scheduled_at=now,
        request_deadline=now + 1.0,
    )

    with pytest.raises(FrozenInstanceError):
        original.original_id = "req-002"


def test_request_deadline_is_calculated_from_budget():
    config = ExperimentConfig(
        worker_count=2,
        queue_capacity=5,
        service_time_seconds=0.05,
        attempt_timeout_seconds=0.1,
        request_deadline_budget_seconds=1.0,
    )

    scheduled_at = monotonic_now()

    original = OriginalRequest(
        original_id="req-001",
        scheduled_at=scheduled_at,
        request_deadline=(
            scheduled_at
            + config.request_deadline_budget_seconds
        ),
    )

    actual_budget = (
        original.request_deadline
        - original.scheduled_at
    )

    assert actual_budget == pytest.approx(1.0)