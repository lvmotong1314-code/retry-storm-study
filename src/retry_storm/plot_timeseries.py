from statistics import median

import matplotlib.pyplot as plt

from retry_storm.consolidate_results import FORMAL
from retry_storm.formal_batch import read_rows
from retry_storm.formal_config import ROOT, load_config


def read_series(config, field):
    """Read one metric from all formal runs."""

    duration = config["workload"]["duration_s"]

    data = {}

    for r in read_rows(
        FORMAL / "formal_runs_all.csv"
    ):

        folder = (
            FORMAL
            / r["batch_id"]
            / r["run_id"]
        )

        bins = read_rows(
            folder / "windows.csv"
        )

        if (
            [int(b["second"]) for b in bins]
            != list(range(duration))
        ):
            raise ValueError(
                r["run_id"],
                "Invalid one-second bins",
            )

        key = (
            int(r["rate"]),
            r["policy"],
            r["trigger_enabled"],
            int(r["seed"]),
        )

        if key in data:
            raise ValueError(
                "Duplicate run",
                key,
            )

        data[key] = [
            float(b[field])
            for b in bins
        ]

    return data


def median_series(
    data,
    rate,
    policy,
    enabled,
    seeds,
):
    """Compute the median value of each time bin."""

    runs = [
        data[
            rate,
            policy,
            str(enabled),
            seed,
        ]
        for seed in seeds
    ]

    return [
        median(values)
        for values in zip(
            *runs,
            strict=True,
        )
    ]

def median_amplification():
    """Compute median run-level amplification per condition."""

    groups = {}

    for r in read_rows(
        FORMAL / "formal_runs_all.csv"
    ):

        if r["trigger_enabled"] != "True":
            continue

        key = (
            int(r["rate"]),
            r["policy"],
        )

        groups.setdefault(
            key,
            [],
        ).append(
            float(r["amplification"])
        )

    return {
        k: median(values)
        for k, values in groups.items()
    }

def plot_series(
    field,
    title,
    ylabel,
    ymax,
    filename,
):
    """Plot one metric across loads and policies."""

    config, _ = load_config()

    data = read_series(
        config,
        field,
    )

    amps = (
        median_amplification()
        if field == "attempts_sent"
        else None
    )

    seeds = config["retry"]["seeds"]

    rates = config["workload"]["rates_per_s"]

    policies = list(config["policies"])

    duration = config["workload"]["duration_s"]

    edges = range(duration + 1)

    trigger = config["trigger"]

    fig, axes = plt.subplots(
        len(rates),
        len(policies),
        figsize=(12, 5.8),
        sharex=True,
        sharey=True,
        layout="constrained",
    )

    for i, rate in enumerate(rates):

        for j, policy in enumerate(policies):

            ax = axes[i, j]

            test = median_series(
                data,
                rate,
                policy,
                True,
                seeds,
            )

            control = median_series(
                data,
                rate,
                policy,
                False,
                seeds,
            )

            shade = ax.axvspan(
                trigger["start_s"],
                trigger["end_s"],
                color="#FDE4C5",
                label="Slowdown interval",
            )

            line = ax.stairs(
                test,
                edges,
                baseline=None,
                color="#00796B",
                linewidth=2.8,
                label="Triggered",
            )

            ref = ax.stairs(
                control,
                edges,
                baseline=None,
                color="#344054",
                linestyle="--",
                linewidth=1.5,
                label="No trigger",
            )

            ax.set(
                xlim=(0, duration),
                ylim=(0, ymax),
                xticks=range(0, duration + 1, 2),
            )

            if amps is not None:

                ax.text(
                    0.05,
                    0.08,

                    f"Run amplification: "
                    f"{amps[rate, policy]:.3f}×",

                    transform=ax.transAxes,

                    fontsize=9,

                    color="#344054",
                )

            if i == 0:
                ax.set_title(
                    policy.replace("_", " ").title()
                )

            if j == 0:
                ax.set_ylabel(
                    f"Load {rate}/s\n{ylabel}"
                )

    fig.suptitle(
        f"{title} by policy and load | Median of three runs per bin"
    )

    for ax in axes[-1]:
        ax.set_xlabel("Time (s)")

    fig.legend(
        handles=[line, ref, shade],
        loc="outside lower center",
        ncols=3,
        frameon=False,
    )

    path = (
        ROOT
        / "results"
        / "analysis"
        / filename
    )

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    fig.savefig(
        path,
        dpi=180,
    )

    plt.close(fig)

    print("Saved", path)

def main():

    plot_series(
        field="goodput_per_s",
        title="Goodput",
        ylabel="Goodput (req/s)",
        ymax=85,
        filename="goodput.png",
    )

    plot_series(
        field="attempts_sent",
        title="Attempt rate",
        ylabel="Attempts/s",
        ymax=125,
        filename="attempt_rate.png",
    )

if __name__ == "__main__":
    main()