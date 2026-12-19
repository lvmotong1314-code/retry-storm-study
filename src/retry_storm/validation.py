from collections import Counter

from retry_storm.models import AttemptOutcome


def validate_attempts(schedule, attempts):
    """Validate attempt identities, counts and deadlines."""

    originals = {
        r.original_id: r
        for r in schedule
    }

    if len(originals) != len(schedule):
        raise ValueError("duplicate original_id")

    seen = set()
    successes = set()
    numbers = Counter()

    for a in attempts:
        key = a.original_id

        if (
            key not in originals
            or a.attempt_id in seen
        ):
            raise ValueError(
                f"invalid ID: {a.attempt_id}"
            )

        seen.add(a.attempt_id)

        numbers[key] += 1

        if a.attempt_number != numbers[key]:
            raise ValueError(
                f"attempt sequence: {key}"
            )

        deadline = originals[key].request_deadline

        if a.sent_at >= deadline:
            raise ValueError(
                f"sent too late: {a.attempt_id}"
            )

        if a.outcome == AttemptOutcome.PENDING:
            raise ValueError(
                f"pending: {a.attempt_id}"
            )

        if a.outcome == AttemptOutcome.SUCCESS:
            if key in successes:
                raise ValueError(
                    f"duplicate success: {key}"
                )

            received = a.client_received_at

            cutoff = min(
                deadline,
                a.sent_at + a.attempt_timeout,
            )

            if (
                received is None
                or not a.sent_at <= received < cutoff
            ):
                raise ValueError(
                    f"invalid receipt: {a.attempt_id}"
                )

            successes.add(key)

    retries = sum(
        a.attempt_number > 1
        for a in attempts
    )

    if len(attempts) != len(numbers) + retries:
        raise ValueError("attempt count mismatch")


def validate_run(schedule, result, service):
    """Validate a complete run after the service is drained."""

    attempts = result.attempts

    validate_attempts(schedule, attempts)

    planned = Counter(
        r.original_id
        for r in schedule
    )

    submitted = {
        a.original_id
        for a in attempts
    }

    actual = Counter(submitted)

    actual.update(result.dropped_original_ids)
    actual.update(result.expired_before_send_ids)

    if actual != planned:
        raise ValueError("original ID mismatch")

    if Counter(
        s.original_id
        for s in result.samples
    ) != planned:
        raise ValueError("arrival sample mismatch")

    accepted = Counter(
        service.accepted_attempt_ids
    )

    rejected = Counter(
        service.rejected_attempt_ids
    )

    processed = Counter(
        service.processed_attempt_ids
    )

    late = Counter(
        service.late_completion_attempt_ids
    )

    if accepted + rejected != Counter(
        a.attempt_id for a in attempts
    ):
        raise ValueError("submission mismatch")

    if processed != accepted or not late <= processed:
        raise ValueError("completion mismatch")

    for a in attempts:
        if a.client_done_at is None:
            raise ValueError(
                f"missing client completion: {a.attempt_id}"
            )

        if a.attempt_id in rejected:
            stamps = (
                a.accepted_at,
                a.service_started_at,
                a.service_finished_at,
                a.client_received_at,
            )

            if (
                a.outcome != AttemptOutcome.REJECTED
                or any(t is not None for t in stamps)
            ):
                raise ValueError(
                    f"invalid rejection: {a.attempt_id}"
                )

            continue

        times = [
            a.sent_at,
            a.accepted_at,
            a.service_started_at,
            a.service_finished_at,
        ]

        if (
            None in times
            or times != sorted(times)
            or a.outcome == AttemptOutcome.REJECTED
        ):
            raise ValueError(
                f"invalid service log: {a.attempt_id}"
            )

        if a.outcome == AttemptOutcome.SUCCESS:
            if not (
                a.service_finished_at
                <= a.client_received_at
                == a.client_done_at
            ):
                raise ValueError(
                    f"invalid success order: {a.attempt_id}"
                )