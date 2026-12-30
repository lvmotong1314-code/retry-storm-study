import json

from collections import Counter

from retry_storm.day6_demo import write_csv

from retry_storm.experiment_matrix import build_matrix

from retry_storm.formal_batch import (
    read_rows,
    verify_run,
)

from retry_storm.formal_config import (
    ROOT,
    load_config,
)

from retry_storm.formal_logging import git_output


FORMAL = ROOT / "results" / "formal"

def enrich(folder, row, config):
    """Add derived metrics to one experiment summary."""

    attempts = read_rows(
        folder / "attempts.csv"
    )

    start = float(row["start_at"])

    lo = (
        start
        + config["analysis"]["warmup_s"]
    )

    hi = float(row["observation_end_at"])

    valid_ids = set()

    for a in attempts:
        if a["outcome"] != "success":
            continue

        received = float(
            a["client_received_at"]
        )

        if received >= float(a["cutoff"]):
            raise ValueError(
                f"Late success in {folder.name}"
            )

        if lo <= received < hi:
            valid_ids.add(
                a["original_id"]
            )

    retries = int(row["retries"])

    accepted = int(
        row["accepted_retries"]
    )

    successes = int(
        row["retry_success"]
    )

    return {
        **row,

        "latency_sample_count": len(valid_ids),

        "latency_unstable": (
            len(valid_ids)
            < config["analysis"]["latency_min_n"]
        ),

        "retry_admission_rate": (
            accepted / retries
            if retries
            else None
        ),

        "retry_success_rate": (
            successes / retries
            if retries
            else None
        ),
    }


def read_batch(
    batch,
    filename,
    rate,
    config,
):
    """Read and verify one formal experiment batch."""

    rows = read_rows(batch / filename)

    specs = build_matrix(
        config,
        rate=rate,
    )

    if (
        [r["run_id"] for r in rows]
        != [s.run_id for s in specs]
    ):
        raise ValueError(
            f"Unexpected experiment matrix in {batch.name}"
        )

    meta = json.loads(
        (
            batch
            / specs[0].run_id
            / "metadata.json"
        ).read_text(
            encoding="utf-8"
        )
    )

    commit = meta["commit"]

    tree = git_output(
        "rev-parse",
        f"{commit}:src",
    )

    result = []

    for spec, row in zip(specs, rows):
        folder = batch / spec.run_id

        for k in (
            "planned",
            "submitted",
            "attempts",
            "retries",
            "processed",
            "rejected",
        ):
            row[k] = int(row[k])

        if (
            int(row["rate"]),
            int(row["seed"]),
            row["policy"],
            row["trigger_enabled"],
        ) != (
            spec.rate,
            spec.seed,
            spec.policy,
            str(spec.trigger_enabled),
        ):
            raise ValueError(
                f"Condition mismatch in {spec.run_id}"
            )

        verify_run(
            folder,
            spec,
            config,
            commit,
            row,
        )

        result.append({
            "batch_id": batch.name,

            "commit": commit,

            "source_tree": tree,

            **enrich(
                folder,
                row,
                config,
            ),
        })

    return result


def main():
    config, _ = load_config()

    rates = config["workload"]["rates_per_s"]

    high = read_batch(
        FORMAL / "20261221_153100_334655_high",
        "formal_runs_first_batch.csv",
        max(rates),
        config,
    )

    low = read_batch(
        FORMAL / "20261230_133340_740904_low",
        "formal_runs_second_batch.csv",
        min(rates),
        config,
    )

    rows = high + low

    if len({
        r["source_tree"]
        for r in rows
    }) != 1:
        raise ValueError(
            "Different experimental source code"
        )

    if (
        len(rows) != 48
        or len({
            r["run_id"]
            for r in rows
        }) != 48
    ):
        raise ValueError(
            "Expected 48 unique runs"
        )

    keys = Counter(
        (
            r["seed"],
            r["policy"],
            r["trigger_enabled"],
        )
        for r in rows
    )

    if (
        len(keys) != 24
        or set(keys.values()) != {2}
    ):
        raise ValueError(
            "Unmatched runs"
        )

    path = FORMAL / "formal_runs_all.csv"

    write_csv(path, rows)

    print("Runs", len(rows))

    print("Pairs", len(keys))

    print(
        "Planned",
        sum(r["planned"] for r in rows),
    )

    print(
        "Submitted",
        sum(r["submitted"] for r in rows),
    )

    print("Output", path)


if __name__ == "__main__":
    main()