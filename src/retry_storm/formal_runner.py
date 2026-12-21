import asyncio

from dataclasses import dataclass

from retry_storm.experiment_matrix import RunSpec

from retry_storm.generator import (
    GeneratorResult,
    build_schedule,
    run_open_loop,
)

from retry_storm.models import (
    ExperimentConfig,
    OriginalRequest,
    monotonic_now,
)

from retry_storm.retry_policy import FullJitter

from retry_storm.service import (
    AsyncService,
    ServiceTimeSample,
)

from retry_storm.trigger import TemporarySlowdown

from retry_storm.validation import validate_run

@dataclass(frozen=True, slots=True)
class RunData:
    """Raw data collected from one experiment run."""

    spec: RunSpec

    start_at: float
    observation_end_at: float

    trigger: TemporarySlowdown | None

    clients_done_at: float
    stopped_at: float

    schedule: list[OriginalRequest]

    result: GeneratorResult

    service_samples: tuple[ServiceTimeSample, ...]

    late_ids: tuple[str, ...]

    @property
    def elapsed_s(self) -> float:
        return self.stopped_at - self.start_at

    @property
    def drain_s(self) -> float:
        return max(
            0.0,
            self.stopped_at - self.observation_end_at,
        )

async def run_case(
    spec: RunSpec,
    config: dict,
    experiment: ExperimentConfig,
) -> RunData:
    """Execute one experiment using its frozen configuration."""

    workload = config["workload"]
    timing = config["trigger"]
    retry = config["retry"]

    policy = config["policies"][spec.policy]

    jitter = None

    if policy["jitter"]:
        jitter = FullJitter(
            retry_seed=spec.seed,
            base_s=retry["base_s"],
            cap_s=retry["cap_s"],
        )

    start = monotonic_now() + 0.1

    end = start + workload["duration_s"]

    schedule = build_schedule(
        start_at=start,
        rate_per_second=spec.rate,
        count=spec.rate * workload["duration_s"],
        deadline_budget_seconds=(
            experiment.request_deadline_budget_seconds
        ),
    )

    trigger = None

    if spec.trigger_enabled:
        trigger = TemporarySlowdown(
            starts_at=start + timing["start_s"],
            ends_at=start + timing["end_s"],
            slow_service_time_seconds=(
                timing["slow_service_time_s"]
            ),
        )

    service = AsyncService(
        experiment,
        trigger,
    )

    await service.start()

    try:
        result = await run_open_loop(
            service,
            schedule,

            attempt_timeout=(
                experiment.attempt_timeout_seconds
            ),

            max_pending=workload["max_pending"],

            max_attempts=policy["max_attempts"],

            jitter=jitter,

            budget_limit=policy["budget_limit"],

            budget_window_s=retry["budget_window_s"],
        )

        clients_done_at = monotonic_now()

        if clients_done_at < end:
            await asyncio.sleep(
                end - clients_done_at
            )

    finally:
        await service.stop()

        stopped_at = monotonic_now()

    validate_run(
        schedule,
        result,
        service,
    )

    return RunData(
        spec=spec,

        start_at=start,
        observation_end_at=end,

        trigger=trigger,

        clients_done_at=clients_done_at,
        stopped_at=stopped_at,

        schedule=schedule,

        result=result,

        service_samples=(
            service.service_time_samples
        ),

        late_ids=(
            service.late_completion_attempt_ids
        ),
    )