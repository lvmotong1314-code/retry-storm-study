from dataclasses import dataclass
from itertools import product

from retry_storm.formal_config import load_config

@dataclass(frozen=True, slots=True)
class RunSpec:
    """Conditions for one formal experiment run."""

    rate: int
    seed: int
    policy: str
    trigger_enabled: bool

    @property
    def run_id(self) -> str:
        return (
            f"r{self.rate}-s{self.seed}-"
            f"t{int(self.trigger_enabled)}-{self.policy}"
        )


def build_matrix(
    config: dict,
    *,
    rate: int,
) -> list[RunSpec]:
    """Build one load-specific formal experiment batch."""

    if rate not in config["workload"]["rates_per_s"]:
        raise ValueError(
            f"Unknown rate {rate}"
        )

    seeds = sorted(
        config["retry"]["seeds"]
    )

    policies = config["policies"]

    triggers = config["trigger"]["enabled"]

    specs = [
        RunSpec(
            rate,
            seed,
            policy,
            enabled,
        )
        for seed, policy, enabled in product(
            seeds,
            policies,
            triggers,
        )
    ]

    ids = {
        spec.run_id
        for spec in specs
    }

    if len(specs) != 24 or len(ids) != 24:
        raise ValueError(
            "Expected 24 unique runs per load"
        )

    return specs

if __name__ == "__main__":
    config, _ = load_config()

    rate = max(
        config["workload"]["rates_per_s"]
    )

    specs = build_matrix(
        config,
        rate=rate,
    )

    for i, spec in enumerate(
        specs,
        start=1,
    ):
        print(
            f"{i:02d}  {spec.run_id}"
        )

    print("Total runs", len(specs))