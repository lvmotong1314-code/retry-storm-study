from math import ceil
from statistics import median

import matplotlib.pyplot as plt

from retry_storm.consolidate_results import FORMAL
from retry_storm.day6_demo import write_csv
from retry_storm.formal_batch import read_rows
from retry_storm.formal_config import ROOT, load_config
from retry_storm.recovery import first_receipts


OUT = ROOT / "results" / "analysis"

def nearest_rank(ordered, p):
    """Compute a nearest-rank percentile."""

    if not 0 < p <= 100:
        raise ValueError(
            "Invalid percentile"
        )

    if not ordered:
        return None

    rank = ceil(
        p * len(ordered) / 100
    )

    return ordered[rank - 1]


def latency_row(row, config):
    """Calculate successful original request latency."""

    folder = (
        FORMAL
        / row["batch_id"]
        / row["run_id"]
    )

    start = float(row["start_at"])

    a = config["analysis"]

    scheduled = {
        r["original_id"]:
        float(r["scheduled_at"]) - start

        for r in read_rows(
            folder / "arrivals.csv"
        )
    }

    first = first_receipts(
        read_rows(folder / "attempts.csv"),
        start,
    )

    lo = a["warmup_s"]

    hi = config["workload"]["duration_s"]

    values = sorted(
        (t - scheduled[key]) * 1000
        for key, t in first.items()
        if lo <= t < hi
    )

    n = len(values)

    if n != int(row["latency_sample_count"]):
        raise ValueError(
            row["run_id"],
            "Sample count mismatch",
        )

    return {
        "run_id": row["run_id"],

        "rate": int(row["rate"]),

        "policy": row["policy"],

        "seed": int(row["seed"]),

        "trigger_enabled": row["trigger_enabled"],

        "latency_sample_count": n,

        "latency_unstable": (
            n < a["latency_min_n"]
        ),

        "success_count": len(first),

        "planned": int(row["planned"]),

        "success_ratio": (
            len(first) / int(row["planned"])
        ),

        **{
            f"p{p}_ms": nearest_rank(values, p)
            for p in a["latency_percentiles"]
        },
    }


def plot_latency(rows, config):

    groups = [
        (rate, policy)
        for rate in config["workload"]["rates_per_s"]
        for policy in config["policies"]
    ]

    labels = [
        f"{rate}/s\n{p.replace('_', ' ').title()}"
        for rate, p in groups
    ]

    fig, axes = plt.subplots(
        2,
        1,
        figsize=(11, 6),
        sharex=True,
        layout="constrained",
    )

    for ax, p in zip(
        axes,
        config["analysis"]["latency_percentiles"],
        strict=True,
    ):

        field = f"p{p}_ms"

        for i, key in enumerate(groups):

            group = [
                r
                for r in rows
                if (
                    (r["rate"], r["policy"]) == key
                    and not r["latency_unstable"]
                )
            ]

            for j, enabled in enumerate(
                ("False", "True")
            ):

                values = [
                    r[field]
                    for r in sorted(
                        group,
                        key=lambda r: r["seed"],
                    )
                    if r["trigger_enabled"] == enabled
                ]

                if not values:
                    continue

                x = i + (j - 0.5) * 0.28

                color = (
                    "#64748B",
                    "#00796B",
                )[j]

                label = (
                    ("No trigger", "Triggered")[j]
                    if i == 0 and ax is axes[0]
                    else None
                )

                xs = [
                    x + (k - 1) * 0.07
                    for k in range(len(values))
                ]

                ax.scatter(
                    xs,
                    values,
                    s=26,
                    color=color,
                    label=label,
                )

                ax.hlines(
                    median(values),
                    x - 0.1,
                    x + 0.1,
                    color=color,
                    lw=2.5,
                )

        ax.set_ylabel(f"p{p} (ms)")

        ax.set_ylim(bottom=0)

        ax.grid(
            axis="y",
            alpha=0.25,
        )

    axes[-1].set_xticks(
        range(len(groups)),
        labels,
    )

    fig.legend(
        ncols=2,
        frameon=False,
        loc="outside lower center",
    )

    fig.suptitle(
        "Successful originals | "
        "Dots show runs and lines mark the median"
    )

    fig.savefig(
        OUT / "latency.png",
        dpi=180,
    )

    plt.close(fig)


if __name__ == "__main__":

    config, _ = load_config()

    rows = [
        latency_row(r, config)
        for r in read_rows(
            FORMAL / "formal_runs_all.csv"
        )
    ]

    OUT.mkdir(
        parents=True,
        exist_ok=True,
    )

    write_csv(
        OUT / "latency_summary.csv",
        rows,
    )

    plot_latency(rows, config)

    print("Runs", len(rows))

    print(
        "Valid receipts",
        sum(
            r["latency_sample_count"]
            for r in rows
        ),
    )

    print(
        "Unstable",
        sum(
            r["latency_unstable"]
            for r in rows
        ),
    )