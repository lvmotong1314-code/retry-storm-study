from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class TemporarySlowdown:
    """A temporary interval with increased service time."""

    starts_at: float
    ends_at: float
    slow_service_time_seconds: float

    def __post_init__(self) -> None:
        if self.ends_at <= self.starts_at:
            raise ValueError(
                "Trigger end must be later than start."
            )

        if self.slow_service_time_seconds <= 0:
            raise ValueError(
                "Slow service time must be positive."
            )

    def is_active_at(self, timestamp: float) -> bool:
        """Return whether the trigger is active at timestamp."""

        return self.starts_at <= timestamp < self.ends_at

    def service_time_at(
        self,
        timestamp: float,
        normal_service_time_seconds: float,
    ) -> float:
        """Return the service time selected at timestamp."""

        if self.is_active_at(timestamp):
            return self.slow_service_time_seconds

        return normal_service_time_seconds