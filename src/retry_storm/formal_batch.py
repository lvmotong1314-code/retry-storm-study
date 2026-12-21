import argparse
import asyncio
import csv
import json

from dataclasses import asdict
from datetime import datetime

from retry_storm.day6_demo import write_csv

from retry_storm.experiment_matrix import build_matrix

from retry_storm.formal_config import (
    ROOT,
    load_config,
)

from retry_storm.formal_logging import (
    git_output,
    run_and_save,
)

def check_version():
    """Check the frozen protocol and source state."""

    if git_output(
        "diff",
        "--name-only",
        "protocol-v1.0",
        "--",
        "fixed_config.yaml",
        "protocol_v1.md",
    ):
        raise ValueError(
            "Frozen files changed"
        )

    if git_output(
        "status",
        "--short",
        "--",
        "src",
        "fixed_config.yaml",
        "protocol_v1.md",
    ):
        raise ValueError(
            "Commit source and configuration first"
        )

    return git_output(
        "rev-parse",
        "HEAD",
    )

def read_rows(path):
    """Read a CSV into a list of dictionaries."""

    with path.open(
        encoding="utf-8",
        newline="",
    ) as file:
        return list(
            csv.DictReader(file)
        )

def verify_run(
    folder,
    spec,
    config,
    commit,
    summary,
):
    """Verify persisted experiment records."""

    if (
        not (folder / "VALID").is_file()
        or (folder / "INVALID.txt").exists()
    ):
        raise ValueError(
            "Missing or conflicting status"
        )

    meta = json.loads(
        (folder / "metadata.json").read_text(
            encoding="utf-8"
        )
    )

    if (
        meta["run_id"] != spec.run_id
        or meta["spec"] != asdict(spec)
        or meta["config"] != config
        or meta["commit"] != commit
        or meta["source_changes"]
    ):
        raise ValueError(
            "Metadata mismatch"
        )

    expected = {
        "arrivals": summary["planned"],

        "attempts": summary["attempts"],

        "services": summary["processed"],

        "windows": (
            config["workload"]["duration_s"]
            // config["analysis"]["bin_s"]
        ),

        "summary": 1,
    }

    for name, count in expected.items():
        rows = read_rows(
            folder / f"{name}.csv"
        )

        if (
            len(rows) != count
            or any(
                r["run_id"] != spec.run_id
                for r in rows
            )
        ):
            raise ValueError(
                f"Bad rows in {name}.csv"
            )

        if name == "summary":
            saved = {
                k: "" if v is None else str(v)
                for k, v in summary.items()
            }

            if rows[0] != saved:
                raise ValueError(
                    "Summary mismatch"
                )

    s = summary

    if s["attempts"] != (
        s["submitted"] + s["retries"]
    ):
        raise ValueError(
            "Attempt count mismatch"
        )

    if s["attempts"] != (
        s["processed"] + s["rejected"]
    ):
        raise ValueError(
            "Backend count mismatch"
        )

async def run_batch(load):
    """Execute one complete formal experiment batch."""

    commit = check_version()

    config, experiment = load_config()

    rates = config["workload"]["rates_per_s"]

    rate = (
        max(rates)
        if load == "high"
        else min(rates)
    )

    specs = build_matrix(
        config,
        rate=rate,
    )

    stamp = datetime.now().strftime(
        "%Y%m%d_%H%M%S_%f"
    )

    batch = (
        ROOT
        / "results"
        / "formal"
        / f"{stamp}_{load}"
    )

    batch.mkdir(
        parents=True,
        exist_ok=False,
    )

    print("Batch", batch, flush=True)

    summaries = []

    for i, spec in enumerate(
        specs,
        start=1,
    ):
        print(
            f"[{i:02d}/{len(specs)}] {spec.run_id}",
            flush=True,
        )

        folder = batch / spec.run_id

        summary = await run_and_save(
            batch,
            spec,
            config,
            experiment,
        )

        try:
            verify_run(
                folder,
                spec,
                config,
                commit,
                summary,
            )

        except Exception as exc:
            (folder / "VALID").unlink(
                missing_ok=True
            )

            (folder / "INVALID.txt").write_text(
                str(exc) + "\n",
                encoding="utf-8",
            )

            raise

        summaries.append(summary)

    filename = (
        "formal_runs_first_batch.csv"
        if load == "high"
        else "formal_runs_second_batch.csv"
    )

    path = batch / filename

    write_csv(path, summaries)

    rows = read_rows(path)

    if (
        [r["run_id"] for r in rows]
        != [s.run_id for s in specs]
    ):
        raise ValueError(
            "Batch ID or order mismatch"
        )

    print("Completed", len(rows))

    print(
        "Planned",
        sum(s["planned"] for s in summaries),
    )

    print(
        "Submitted",
        sum(s["submitted"] for s in summaries),
    )

    print("Summary", path)

    print(
        f"batch={batch.relative_to(ROOT)}"
    )

if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "load",
        choices=["high", "low"],
    )

    args = parser.parse_args()

    asyncio.run(
        run_batch(args.load)
    )