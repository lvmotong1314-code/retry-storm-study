import pytest

from retry_storm.generator import GeneratorResult

from retry_storm.metrics import (
    first_successes,
    load_counts,
    window_metrics,
)

from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    OriginalRequest,
)


def test_timeout_retry_and_rejection():
    schedule = [
        OriginalRequest("A", 0.0, 1.0),
        OriginalRequest("B", 0.3, 1.3),
    ]

    a1 = Attempt(
        "A1",
        "A",
        1,
        0.0,
        0.2,
        AttemptOutcome.TIMEOUT,
        accepted_at=0.01,
        service_started_at=0.04,
        service_finished_at=0.43,
        client_done_at=0.20,
    )

    a2 = Attempt(
        "A2",
        "A",
        2,
        0.25,
        1.0,
        AttemptOutcome.SUCCESS,
        accepted_at=0.26,
        service_started_at=0.46,
        service_finished_at=0.65,
        client_received_at=0.70,
        client_done_at=0.70,
    )

    b1 = Attempt(
        "B1",
        "B",
        1,
        0.3,
        0.2,
        AttemptOutcome.REJECTED,
    )

    result = GeneratorResult(
        attempts=[a1, a2, b1],
        dropped_original_ids=[],
        samples=[],
        expired_before_send_ids=[],
    )

    counts = load_counts(schedule, result)

    assert counts["submitted"] == 2
    assert counts["retries"] == 1
    assert counts["amplification"] == 1.5

    m = window_metrics(
        schedule,
        result.attempts,
        start=0.0,
        end=1.0,
    )

    assert m["throughput_per_s"] == 2
    assert m["goodput_per_s"] == 1

    assert m["mean_latency_ms"] == pytest.approx(700)

    assert m["mean_queue_ms"] == pytest.approx(115)

def test_first_success_across_windows():
    schedule = [
        OriginalRequest("A", 0.0, 2.0)
    ]

    early = Attempt(
        "A1",
        "A",
        1,
        0.0,
        2.0,
        AttemptOutcome.SUCCESS,
        client_received_at=0.9,
    )

    late = Attempt(
        "A2",
        "A",
        2,
        0.5,
        2.0,
        AttemptOutcome.SUCCESS,
        client_received_at=1.1,
    )

    attempts = [late, early]

    assert first_successes(
        schedule,
        attempts,
    ) == {"A": 0.9}

    m = window_metrics(
        schedule,
        attempts,
        start=1.0,
        end=2.0,
    )

    assert m["goodput_per_s"] == 0

    assert m["mean_latency_ms"] is None

def test_deadline_boundary_is_excluded():
    schedule = [
        OriginalRequest("A", 0.0, 1.0)
    ]

    a = Attempt(
        "A1",
        "A",
        1,
        0.0,
        2.0,
        AttemptOutcome.SUCCESS,
        client_received_at=1.0,
    )

    assert first_successes(
        schedule,
        [a],
    ) == {}