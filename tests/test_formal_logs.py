from collections import Counter
from math import isclose

from retry_storm.consolidate_results import FORMAL
from retry_storm.formal_batch import read_rows
from retry_storm.formal_config import load_config


def test_formal_logs():

    config, exp = load_config()

    rows = read_rows(
        FORMAL / "formal_runs_all.csv"
    )

    assert len(rows) == 48

    for r in rows:

        folder = (
            FORMAL
            / r["batch_id"]
            / r["run_id"]
        )

        arrivals = read_rows(
            folder / "arrivals.csv"
        )

        attempts = read_rows(
            folder / "attempts.csv"
        )

        services = read_rows(
            folder / "services.csv"
        )

        assert len(arrivals) == int(r["planned"])

        assert len(attempts) == (
            int(r["submitted"])
            + int(r["retries"])
        )

        assert len(attempts) == (
            len(services)
            + int(r["rejected"])
        )

        assert Counter(
            x["attempt_id"]
            for x in services
        ) == Counter(
            x["attempt_id"]
            for x in attempts
            if x["accepted_at"]
        )

        assert sum(
            x["late"] == "True"
            for x in attempts
        ) == int(r["late"])

        deadlines = {}

        for x in arrivals:

            deadline = (
                float(x["scheduled_at"])
                + exp.request_deadline_budget_seconds
            )

            assert float(
                x["request_deadline"]
            ) == deadline

            deadlines[x["original_id"]] = deadline

        for x in attempts:

            sent = float(x["sent_at"])

            deadline = deadlines[
                x["original_id"]
            ]

            assert sent < deadline

            cutoff = min(
                sent + exp.attempt_timeout_seconds,
                deadline,
            )

            assert float(x["cutoff"]) == cutoff

            if x["outcome"] == "success":

                assert float(
                    x["client_received_at"]
                ) < cutoff

        elapsed = (
            float(r["stopped_at"])
            - float(r["start_at"])
        )

        assert isclose(
            elapsed,
            float(r["elapsed_s"]),
        )

        assert isclose(
            elapsed,
            config["workload"]["duration_s"]
            + float(r["drain_s"]),
        )