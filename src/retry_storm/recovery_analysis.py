from collections import Counter
from itertools import product

from retry_storm.consolidate_results import FORMAL
from retry_storm.day6_demo import write_csv
from retry_storm.formal_batch import read_rows
from retry_storm.formal_config import ROOT, load_config

from retry_storm.recovery import (
    first_receipts,
    measure_recovery,
)


def analyze_run(row, config):
    """Analyze one formal experiment."""

    folder = (
        FORMAL
        / row["batch_id"]
        / row["run_id"]
    )

    attempts = read_rows(
        folder / "attempts.csv"
    )

    first = first_receipts(
        attempts,
        float(row["start_at"]),
    )

    result = measure_recovery(
        first,
        row,
        config,
    )

    windows = read_rows(
        folder / "windows.csv"
    )

    duration = config["workload"]["duration_s"]

    if (
        [int(w["second"]) for w in windows]
        != list(range(duration))
    ):
        raise ValueError(
            row["run_id"],
            "Invalid bins",
        )

    bins = [
        float(w["goodput_per_s"])
        for w in windows
    ]

    return result, bins


def build_summary(rows, config):
    """Build matched recovery results."""

    a = config["analysis"]

    end = config["trigger"]["end_s"]

    last = end + a["persistence_s"]

    index = {
        (
            int(r["rate"]),
            int(r["seed"]),
            r["policy"],
            r["trigger_enabled"],
        ): r
        for r in rows
    }

    if len(index) != len(rows) or len(index) != 48:
        raise ValueError(
            "Expected 48 unique runs"
        )

    output = []

    for rate, seed, policy in product(
        config["workload"]["rates_per_s"],
        config["retry"]["seeds"],
        config["policies"],
    ):

        control = index[
            rate, seed, policy, "False"
        ]

        test = index[
            rate, seed, policy, "True"
        ]

        c, cb = analyze_run(
            control,
            config,
        )

        t, tb = analyze_run(
            test,
            config,
        )

        minimum = min(
            cb[a["warmup_s"]:]
        )

        healthy = (
            minimum
            >= rate * a["recovery_fraction"]
        )

        for row, result, bins in [
            (control, c, cb),
            (test, t, tb),
        ]:

            persistent = None

            if result["status"] in (
                "recovered",
                "censored",
            ):

                persistent = all(
                    gp < result["recovery_threshold"]
                    for gp in bins[end:last]
                )

            output.append({
                "run_id": row["run_id"],

                "rate": rate,

                "seed": seed,

                "policy": policy,

                "trigger_enabled": row["trigger_enabled"],

                **result,

                "control_run_id": control["run_id"],

                "control_min_goodput": minimum,

                "control_healthy": healthy,

                "persistent_degradation": persistent,

                **{
                    f"gp_{s}_{s+1}": bins[s]
                    for s in range(end, last)
                },
            })

    return output


def main():

    config, _ = load_config()

    rows = read_rows(
        FORMAL / "formal_runs_all.csv"
    )

    output = build_summary(
        rows,
        config,
    )

    path = (
        ROOT
        / "results"
        / "analysis"
        / "recovery_summary.csv"
    )

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    write_csv(path, output)

    controls = [
        r for r in output
        if r["status"] == "control"
    ]

    print("Runs", len(output))

    print(
        "Status",
        Counter(r["status"] for r in output),
    )

    print(
        "Healthy controls",
        sum(
            r["control_healthy"]
            for r in controls
        ),
    )

    print(
        "Persistent",
        sum(
            r["persistent_degradation"] is True
            for r in output
        ),
    )

    print("Output", path)


if __name__ == "__main__":
    main()