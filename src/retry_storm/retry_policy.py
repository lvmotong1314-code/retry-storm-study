from retry_storm.models import (
    Attempt,
    AttemptOutcome,
    OriginalRequest,
)
from math import isfinite
from random import Random
from dataclasses import dataclass
from collections import deque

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

def backoff_ceiling(
    failed_attempt: int,
    *,
    base_s: float,
    cap_s: float,
) -> float:
    """Calculate the capped exponential backoff upper bound."""

    if failed_attempt < 1:
        raise ValueError(
            "failed_attempt must start at 1"
        )

    if not isfinite(base_s) or base_s <= 0:
        raise ValueError(
            "invalid base_s"
        )

    if not isfinite(cap_s) or cap_s <= 0:
        raise ValueError(
            "invalid cap_s"
        )

    upper = min(base_s, cap_s)

    for _ in range(failed_attempt - 1):
        if upper >= cap_s:
            break

        upper = min(
            upper * 2,
            cap_s,
        )

    return upper

def full_jitter_delay(
    failed_attempt: int,
    *,
    base_s: float,
    cap_s: float,
    rng: Random,
) -> float:
    """Sample a full-jitter delay in seconds."""

    upper = backoff_ceiling(
        failed_attempt,
        base_s=base_s,
        cap_s=cap_s,
    )

    return rng.uniform(
        0.0,
        upper,
    )

def make_retry_rng(
    *,
    retry_seed: int,
    original_id: str,
) -> Random:
    """Create a reproducible jitter stream for one original request."""

    return Random(
        f"retry:{retry_seed}:{original_id}"
    )

@dataclass(frozen=True, slots=True)
class FullJitter:
    """Configuration for full-jitter retry backoff."""

    retry_seed: int
    base_s: float = 0.05
    cap_s: float = 0.2

    def __post_init__(self) -> None:
        backoff_ceiling(
            1,
            base_s=self.base_s,
            cap_s=self.cap_s,
        )

class RetryBudget:
    """Limit retries within a sliding time window."""

    def __init__(
        self,
        *,
        limit: int,
        window_s: float,
    ):
        if limit < 1:
            raise ValueError(
                "limit must be positive"
            )

        if not isfinite(window_s) or window_s <= 0:
            raise ValueError(
                "invalid window_s"
            )

        self.limit = limit
        self.window_s = window_s

        self._sent: deque[float] = deque()

        self.denied = 0

    def try_acquire(
        self,
        now: float,
    ) -> bool:
        """Consume one retry slot if available."""

        cutoff = now - self.window_s

        while (
            self._sent
            and self._sent[0] <= cutoff
        ):
            self._sent.popleft()

        if len(self._sent) >= self.limit:
            self.denied += 1
            return False

        self._sent.append(now)

        return True