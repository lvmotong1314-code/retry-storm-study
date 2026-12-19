import csv
from pathlib import Path

import matplotlib.pyplot as plt


def read_points(path):
    """Read arrival rates and goodput from calibration results."""

    with path.open(
        newline="",
        encoding="utf-8",
    ) as file:
        rows = list(csv.DictReader(file))

    if not rows:
        raise ValueError(
            "Empty calibration CSV"
        )

    rows.sort(
        key=lambda row: float(row["rate_per_s"])
    )

    rates = [
        float(row["rate_per_s"])
        for row in rows
    ]

    goodputs = [
        float(row["goodput_per_s"])
        for row in rows
    ]

    capacity = float(
        rows[0]["nominal_capacity"]
    )

    return rates, goodputs, capacity


def main():
    folder = (
        Path(__file__).resolve().parents[2]
        / "results"
    )

    source = folder / "baseline_calibration.csv"

    output = folder / "baseline_goodput.png"

    rates, goodputs, capacity = read_points(
        source
    )

    fig, ax = plt.subplots(
        figsize=(9, 5.5),
        layout="constrained",
    )

    ax.plot(
        [0, max(rates)],
        [0, max(rates)],
        color="#64748b",
        linestyle="--",
        label="Ideal (y = x)",
    )

    ax.axvline(
        capacity,
        color="#c05a13",
        linestyle=":",
        label=f"Nominal capacity ({capacity:g}/s)",
    )

    ax.plot(
        rates,
        goodputs,
        "o-",
        color="#00796b",
        linewidth=2.5,
        label="Measured goodput",
    )

    ax.set(
        title="Baseline calibration | No trigger, no retries",
        xlabel="Planned arrival rate (original requests/s)",
        ylabel="Goodput (successful originals/s)",
        xlim=(0, max(rates) * 1.05),
        ylim=(0, max(rates + goodputs) * 1.05),
    )

    ax.set_axisbelow(True)

    ax.grid(alpha=0.2)

    ax.legend(loc="upper left")

    fig.savefig(
        output,
        dpi=180,
    )

    plt.close(fig)

    print(f"Saved {output}")


if __name__ == "__main__":
    main()