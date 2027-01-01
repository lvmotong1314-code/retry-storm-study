import asyncio

from datetime import datetime

from retry_storm.experiment_matrix import build_matrix

from retry_storm.formal_config import (
    ROOT,
    load_config,
)

from retry_storm.formal_logging import run_and_save

def select_cases(config: dict):
    """Select two high-load slowdown experiments."""

    rate = max(
        config["workload"]["rates_per_s"]
    )

    specs = build_matrix(
        config,
        rate=rate,
    )

    selected = [
        spec
        for spec in specs
        if spec.seed == 101
        and spec.trigger_enabled
        and spec.policy in ("no_retry", "immediate")
    ]

    if len(selected) != 2:
        raise ValueError(
            "Expected two reproduction cases"
        )

    return selected


async def main():
    """Run the minimal reproduction experiment."""

    config, experiment = load_config()

    specs = select_cases(config)

    stamp = datetime.now().strftime(
        "%Y%m%d_%H%M%S_%f"
    )

    batch = (
        ROOT
        / "results"
        / "reproduction"
        / stamp
    )

    batch.mkdir(
        parents=True,
        exist_ok=False,
    )

    print("Output", batch, flush=True)

    for spec in specs:
        print(
            "Running",
            spec.run_id,
            flush=True,
        )

        summary = await run_and_save(
            batch,
            spec,
            config,
            experiment,
        )

        print(
            "Policy", spec.policy,
            "Attempts", summary["attempts"],
            "Retries", summary["retries"],
            "Goodput/s", summary["goodput_per_s"],
            flush=True,
        )

    print("Reproduction completed")


if __name__ == "__main__":
    asyncio.run(main())