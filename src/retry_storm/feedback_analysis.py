from retry_storm.consolidate_results import FORMAL
from retry_storm.day6_demo import write_csv
from retry_storm.formal_batch import read_rows
from retry_storm.formal_config import ROOT


def evidence(row):
    """Collect post-trigger workload evidence."""

    folder = (
        FORMAL
        / row["batch_id"]
        / row["run_id"]
    )

    attempts = read_rows(
        folder / "attempts.csv"
    )

    end = float(
        row["trigger_end_at"]
    )

    stop = float(
        row["observation_end_at"]
    )

    accepted = [
        a
        for a in attempts
        if a["accepted_at"]
    ]

    def queue_at(t):

        return sum(
            float(a["accepted_at"])
            <= t
            < float(a["service_started_at"])
            for a in accepted
        )


    old = [
        a
        for a in accepted
        if (
            float(a["accepted_at"])
            < end
            < float(a["service_finished_at"])
        )
    ]

    post = [
        a
        for a in attempts
        if (
            int(a["attempt_number"]) > 1
            and end <= float(a["sent_at"]) < stop
        )
    ]

    return {
        "run_id": row["run_id"],

        "rate": row["rate"],

        "seed": row["seed"],

        "policy": row["policy"],

        "queue_at_end": queue_at(end),

        "queue_plus_1s": queue_at(end + 1),

        "queue_plus_2s": queue_at(end + 2),

        "old_pending": len(old),

        "old_retries": sum(
            int(a["attempt_number"]) > 1
            for a in old
        ),

        "old_finish_delay_s": max(
            (
                float(a["service_finished_at"]) - end
                for a in old
            ),
            default=None,
        ),

        "post_retries": len(post),

        "post_accepted": sum(
            bool(a["accepted_at"])
            for a in post
        ),

        "last_retry_delay_s": max(
            (
                float(a["sent_at"]) - end
                for a in post
            ),
            default=None,
        ),
    }


def main():

    rows = read_rows(
        FORMAL / "formal_runs_all.csv"
    )

    output = [
        evidence(r)
        for r in rows
        if r["trigger_enabled"] == "True"
    ]

    refs = {
        (r["rate"], r["seed"]): r
        for r in output
        if r["policy"] == "no_retry"
    }

    for r in output:

        ref = refs[
            r["rate"],
            r["seed"],
        ]

        r["no_retry_id"] = ref["run_id"]

        r["queue_delta_1s"] = (
            r["queue_plus_1s"]
            - ref["queue_plus_1s"]
        )

    path = (
        ROOT
        / "results"
        / "analysis"
        / "feedback_evidence.csv"
    )

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    write_csv(path, output)

    print("Runs", len(output))

    print(
        "Post retries",
        sum(r["post_retries"] for r in output),
    )

    print(
        "Post accepted",
        sum(r["post_accepted"] for r in output),
    )


if __name__ == "__main__":
    main()