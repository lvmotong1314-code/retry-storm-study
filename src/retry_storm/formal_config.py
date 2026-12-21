from pathlib import Path

import yaml

from retry_storm.models import ExperimentConfig

ROOT = Path(__file__).resolve().parents[2]

CONFIG_PATH = ROOT / "fixed_config.yaml"

def load_config() -> tuple[dict, ExperimentConfig]:
    """Load the frozen formal experiment configuration."""

    with CONFIG_PATH.open(
        encoding="utf-8",
    ) as file:
        config = yaml.safe_load(file)

    if not isinstance(config, dict):
        raise ValueError(
            "Expected a YAML mapping"
        )

    if config.get("protocol_version") != "1.0":
        raise ValueError(
            "Expected protocol v1.0"
        )

    experiment = ExperimentConfig(
        **config["experiment"]
    )

    workload = config["workload"]
    trigger = config["trigger"]
    analysis = config["analysis"]

    if not (
        0 <= analysis["warmup_s"]
        < trigger["start_s"]
        < trigger["end_s"]
        < workload["duration_s"]
    ):
        raise ValueError(
            "Invalid experiment timeline"
        )

    return config, experiment

if __name__ == "__main__":
    config, experiment = load_config()

    print(
        "Protocol",
        config["protocol_version"],
    )

    print(experiment)

    print(
        "Rates",
        config["workload"]["rates_per_s"],
    )

    print(
        "Seeds",
        config["retry"]["seeds"],
    )

    print(
        "Policies",
        list(config["policies"]),
    )