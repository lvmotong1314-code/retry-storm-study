from statistics import median

from retry_storm.consolidate_results import FORMAL
from retry_storm.day6_demo import write_csv
from retry_storm.formal_batch import read_rows
from retry_storm.formal_config import ROOT
from retry_storm.latency_analysis import nearest_rank


def timing_row(row):
    """Summarize generator timing for one run."""

    folder = (
        FORMAL
        / row["batch_id"]
        / row["run_id"]
    )

    arrivals = read_rows(
        folder / "arrivals.csv"
    )

    result = {
        "run_id": row["run_id"],

        "elapsed_s": float(row["elapsed_s"]),

        "drain_s": float(row["drain_s"]),

        "submission_ratio": float(
            row["submission_ratio"]
        ),
    }

    for field in ("lag_ms", "drift_ms"):

        values = sorted(
            float(r[field])
            for r in arrivals
            if r[field] != ""
        )

        result[f"{field}_n"] = len(values)

        result[f"{field}_median"] = (
            median(values)
            if values
            else None
        )

        result[f"{field}_p95"] = nearest_rank(
            values,
            95,
        )

        result[f"{field}_max"] = max(
            values,
            default=None,
        )

    return result


if __name__ == "__main__":

    rows = read_rows(
        FORMAL / "formal_runs_all.csv"
    )

    output = [
        timing_row(r)
        for r in rows
    ]

    path = (
        ROOT
        / "results"
        / "analysis"
        / "timing_summary.csv"
    )

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    write_csv(path, output)

    print("Runs", len(output))

    print(
        "Max drift (ms)",
        max(r["drift_ms_max"] for r in output),
    )