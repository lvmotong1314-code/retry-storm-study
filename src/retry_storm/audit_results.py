from collections import Counter
from itertools import product
from statistics import mean

from retry_storm.consolidate_results import FORMAL
from retry_storm.formal_batch import read_rows
from retry_storm.formal_config import load_config


def main():
    config, _ = load_config()

    rows = read_rows(
        FORMAL / "formal_runs_all.csv"
    )

    expected = Counter(
        product(
            config["workload"]["rates_per_s"],
            config["retry"]["seeds"],
            config["policies"],
            map(str, config["trigger"]["enabled"]),
        )
    )

    actual = Counter(
        (
            int(r["rate"]),
            int(r["seed"]),
            r["policy"],
            r["trigger_enabled"],
        )
        for r in rows
    )

    if actual != expected:
        raise ValueError(
            "Missing",
            expected - actual,
            "Extra",
            actual - expected,
        )

    print("Matrix PASS", len(rows))

    blanks = Counter()

    for r in rows:

        def n(key):
            return int(r[key])

        allowed = set()

        if r["trigger_enabled"] == "False":
            allowed.update([
                "trigger_start_at",
                "trigger_end_at",
            ])

        if n("retries") == 0:
            allowed.update([
                "retry_admission_rate",
                "retry_success_rate",
            ])

        empty = {
            k
            for k, v in r.items()
            if v in ("", None)
        }

        if empty != allowed:
            raise ValueError(
                r["run_id"],
                "Unexpected missing fields",
                empty ^ allowed,
            )

        blanks.update(empty)

        checks = {
            "planned": (
                n("planned")
                == n("submitted")
                + n("generator_drops")
                + n("expired_before_send")
            ),

            "sent": (
                n("attempts")
                == n("submitted") + n("retries")
            ),

            "backend": (
                n("attempts")
                == n("accepted") + n("rejected")
            ),

            "drain": (
                n("accepted") == n("processed")
            ),

            "outcomes": (
                n("attempts")
                == n("success")
                + n("timeout")
                + n("expired")
                + n("rejected")
            ),

            "reasons": (
                n("retries")
                == n("retry_503")
                + n("retry_timeout")
            ),

            "retry": (
                0
                <= n("retry_success")
                <= n("accepted_retries")
                <= n("retries")
            ),
        }

        for name, ok in checks.items():
            if not ok:
                raise ValueError(
                    r["run_id"],
                    name,
                )

    print("Accounting PASS")
    print("Missing values", blanks)

    group = [
        r
        for r in rows
        if r["rate"] == "48"
        and r["policy"] == "full_jitter"
        and r["trigger_enabled"] == "True"
    ]

    for r in group:
        print(
            r["seed"],
            r["retry_success"],
            r["retries"],
        )

    macro = mean(
        float(r["retry_success_rate"])
        for r in group
    )

    micro = (
        sum(int(r["retry_success"]) for r in group)
        / sum(int(r["retries"]) for r in group)
    )

    print(f"Macro: {macro:.2%}")
    print(f"Micro: {micro:.2%}")


if __name__ == "__main__":
    main()