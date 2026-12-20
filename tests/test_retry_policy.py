import pytest
from random import Random

from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    OriginalRequest,
)
from retry_storm.retry_policy import (
    retry_reason,
    backoff_ceiling,
    full_jitter_delay,
    make_retry_rng,
    RetryBudget,
)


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

def test_backoff_ceiling():
    values = [
        backoff_ceiling(
            n,
            base_s=0.05,
            cap_s=0.2,
        )
        for n in (1, 2, 3, 4)
    ]

    assert values == [
        0.05,
        0.1,
        0.2,
        0.2,
    ]

def test_full_jitter_bounds():
    rng = Random(42)

    for n, upper in enumerate(
        [0.05, 0.1, 0.2, 0.2],
        start=1,
    ):
        for _ in range(100):
            delay = full_jitter_delay(
                n,
                base_s=0.05,
                cap_s=0.2,
                rng=rng,
            )

            assert 0.0 <= delay <= upper

def test_full_jitter_reproducible():
    def sample(seed):
        rng = Random(seed)

        return [
            full_jitter_delay(
                1,
                base_s=0.05,
                cap_s=0.2,
                rng=rng,
            )
            for _ in range(5)
        ]

    assert sample(42) == sample(42)

    assert len(set(sample(42))) > 1

def test_jitter_is_independent_of_request_order():
    def sample(order):
        delays = {}

        for key in order:
            rng = make_retry_rng(
                retry_seed=42,
                original_id=key,
            )

            delays[key] = full_jitter_delay(
                1,
                base_s=0.05,
                cap_s=0.2,
                rng=rng,
            )

        return delays

    forward = sample([
        "req-001",
        "req-002",
    ])

    reverse = sample([
        "req-002",
        "req-001",
    ])

    assert forward == reverse

    assert (
        forward["req-001"]
        != forward["req-002"]
    )

def test_other_requests_do_not_consume_my_draws():
    a = make_retry_rng(
        retry_seed=42,
        original_id="req-001",
    )

    b = make_retry_rng(
        retry_seed=42,
        original_id="req-002",
    )

    reference = make_retry_rng(
        retry_seed=42,
        original_id="req-001",
    )

    assert a.random() == reference.random()

    for _ in range(10):
        b.random()

    assert a.random() == reference.random()

def test_changing_retry_seed_changes_sequence():
    a = make_retry_rng(
        retry_seed=42,
        original_id="req-001",
    )

    b = make_retry_rng(
        retry_seed=43,
        original_id="req-001",
    )

    assert [
        a.random()
        for _ in range(3)
    ] != [
        b.random()
        for _ in range(3)
    ]

def test_retry_budget_sliding_window():
    budget = RetryBudget(
        limit=2,
        window_s=1.0,
    )

    assert budget.try_acquire(0.0)
    assert budget.try_acquire(0.5)
    assert not budget.try_acquire(0.99)

    assert budget.try_acquire(1.0)
    assert not budget.try_acquire(1.01)
    assert budget.try_acquire(1.5)

    assert budget.denied == 2