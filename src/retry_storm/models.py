import time
from dataclasses import dataclass
from enum import StrEnum
from math import isfinite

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

    wait_limit: tuple[float, AttemptOutcome] | None = None

    accepted_at: float | None = None
    service_started_at: float | None = None
    service_finished_at: float | None = None

    client_received_at: float | None = None
    client_done_at: float | None = None

    retry_trigger: str | None = None

    @property
    def failure_reason(self) -> str | None:
        if self.outcome in (
            AttemptOutcome.PENDING,
            AttemptOutcome.SUCCESS,
        ):
            return None

        if self.outcome == AttemptOutcome.REJECTED:
            return "503"

        return self.outcome.value

    @property
    def effective_limit(
        self,
    ) -> tuple[float, AttemptOutcome]:
        if self.wait_limit is not None:
            return self.wait_limit

        return (
            self.sent_at + self.attempt_timeout,
            AttemptOutcome.TIMEOUT,
        )


@dataclass(frozen=True)
class ExperimentConfig:
    """Configuration used by one experimental run."""

    worker_count: int
    queue_capacity: int
    service_time_seconds: float
    attempt_timeout_seconds: float
    request_deadline_budget_seconds: float

    def __post_init__(self) -> None:
        """Reject invalid experiment parameters."""

        for name in ("worker_count", "queue_capacity"):
            value = getattr(self, name)

            if type(value) is not int or value <= 0:
                raise ValueError(
                    f"{name} must be a positive integer"
                )

        for name in (
            "service_time_seconds",
            "attempt_timeout_seconds",
            "request_deadline_budget_seconds",
        ):
            value = getattr(self, name)

            if (
                type(value) not in (int, float)
                or not isfinite(value)
                or value <= 0
            ):
                raise ValueError(
                    f"{name} must be finite and positive"
                )


def monotonic_now() -> float:
    """Return a monotonic timestamp for measuring experimental time."""

    return time.monotonic()