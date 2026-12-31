from bisect import bisect_right

import matplotlib.pyplot as plt

from retry_storm.consolidate_results import FORMAL
from retry_storm.formal_batch import read_rows
from retry_storm.formal_config import ROOT, load_config
from retry_storm.plot_timeseries import median_series


OUT = ROOT / "results" / "analysis"

def queue_series(row, times):
    """Reconstruct waiting queue occupancy."""

    folder = (
        FORMAL
        / row["batch_id"]
        / row["run_id"]
    )

    attempts = read_rows(
        folder / "attempts.csv"
    )

    start = float(row["start_at"])

    accepted = [
        a
        for a in attempts
        if a["accepted_at"]
    ]

    arrivals = sorted(
        float(a["accepted_at"])
        for a in accepted
    )

    starts = sorted(
        float(a["service_started_at"])
        for a in accepted
    )

    return [
        bisect_right(arrivals, start + t)
        - bisect_right(starts, start + t)
        for t in times
    ]


def queue_data(times):
    """Build queue series for all formal runs."""

    data = {}

    for r in read_rows(
        FORMAL / "formal_runs_all.csv"
    ):

        key = (
            int(r["rate"]),
            r["policy"],
            r["trigger_enabled"],
            int(r["seed"]),
        )

        data[key] = queue_series(
            r,
            times,
        )

    return data


def plot_queue(config):

    rates = config["workload"]["rates_per_s"]

    duration = config["workload"]["duration_s"]

    seeds = config["retry"]["seeds"]

    tr = config["trigger"]

    cap = config["experiment"]["queue_capacity"]

    times = [
        i / 20
        for i in range(duration * 20)
    ]

    data = queue_data(times)

    fig, axes = plt.subplots(
        2,
        4,
        figsize=(12, 5.5),
        sharex=True,
        sharey=True,
        layout="constrained",
    )

    for i, rate in enumerate(rates):

        for j, policy in enumerate(config["policies"]):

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

            ax.axvspan(
                tr["start_s"],
                tr["end_s"],
                color="#FDE4C5",
            )

            ax.plot(
                times,
                test,
                color="#00796B",
                lw=2,
                label="Triggered",
            )

            ax.plot(
                times,
                control,
                "--",
                color="#344054",
                label="No trigger",
            )

            ax.set(
                xlim=(0, duration),
                ylim=(-1, cap + 1),
                yticks=range(0, cap + 1, 4),
            )

            ax.grid(
                axis="y",
                alpha=0.2,
            )

            if i == 0:
                ax.set_title(
                    policy.replace("_", " ").title()
                )

            else:
                ax.set_xlabel("Time (s)")

            if j == 0:
                ax.set_ylabel(
                    f"Load {rate}/s\nWaiting attempts"
                )

    fig.suptitle(
        "Waiting queue | Median of three runs at 50 ms intervals"
    )

    fig.legend(
        *axes[0, 0].get_legend_handles_labels(),
        loc="outside lower center",
        ncols=2,
        frameon=False,
    )

    fig.savefig(
        OUT / "queue.png",
        dpi=180,
    )

    plt.close(fig)


def plot_recovery(config):

    rows = read_rows(
        OUT / "recovery_summary.csv"
    )

    a = config["analysis"]

    floor = (
        a["recovery_window_s"]
        + (a["consecutive_windows"] - 1)
        * a["recovery_step_s"]
    )

    n = sum(
        r["status"] == "recovered"
        for r in rows
    )

    censored = sum(
        r["status"] == "censored"
        for r in rows
    )

    groups = [
        (rate, policy)
        for rate in config["workload"]["rates_per_s"]
        for policy in config["policies"]
    ]

    fig, ax = plt.subplots(
        figsize=(11, 3.8),
        layout="constrained",
    )

    ax.axhline(
        floor,
        ls="--",
        color="#64748B",
        label="Earliest confirmation",
    )

    for i, seed in enumerate(
        config["retry"]["seeds"]
    ):

        points = [
            r
            for r in rows
            if (
                r["status"] == "recovered"
                and int(r["seed"]) == seed
            )
        ]

        x = [
            groups.index(
                (int(r["rate"]), r["policy"])
            )
            + (i - 1) * 0.16
            for r in points
        ]

        y = [
            float(r["recovery_time_s"])
            for r in points
        ]

        ax.scatter(
            x,
            y,
            s=55,
            label=f"Seed {seed}",
            zorder=3,
        )

    labels = [
        f"{rate}/s\n{policy.replace('_', ' ').title()}"
        for rate, policy in groups
    ]

    ax.set_xticks(
        range(len(groups)),
        labels,
    )

    ax.set(
        ylim=(
            0,
            config["workload"]["duration_s"]
            - config["trigger"]["end_s"],
        ),

        ylabel="Seconds after removal",

        title=(
            f"Recovery confirmation time | "
            f"{n} recovered, {censored} censored"
        ),
    )

    ax.legend(
        ncols=4,
        loc="upper center",
        frameon=False,
    )

    fig.savefig(
        OUT / "recovery.png",
        dpi=180,
    )

    plt.close(fig)


if __name__ == "__main__":

    config, _ = load_config()

    OUT.mkdir(
        parents=True,
        exist_ok=True,
    )

    plot_queue(config)

    plot_recovery(config)