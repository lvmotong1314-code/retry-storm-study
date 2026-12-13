import time
from dataclasses import dataclass
from enum import StrEnum


class AttemptOutcome(StrEnum):
    """The client-visible outcome of one attempt."""

    PENDING = "pending"
    SUCCESS = "success"
    TIMEOUT = "timeout"
    REJECTED = "rejected"
    EXPIRED = "expired"


@dataclass(frozen=True)
class OriginalRequest:
    """A single user request, independent of how many attempts it creates."""

    original_id: str
    scheduled_at: float
    request_deadline: float


@dataclass
class Attempt:
    """One concrete attempt to execute an original request."""

    attempt_id: str
    original_id: str
    attempt_number: int
    sent_at: float
    attempt_timeout: float
    outcome: AttemptOutcome = AttemptOutcome.PENDING


@dataclass(frozen=True)
class ExperimentConfig:
    """Configuration used by one experimental run."""

    worker_count: int
    queue_capacity: int
    service_time_seconds: float
    attempt_timeout_seconds: float
    request_deadline_budget_seconds: float


def monotonic_now() -> float:
    """Return a monotonic timestamp for measuring experimental time."""

    return time.monotonic()