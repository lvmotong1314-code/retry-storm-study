def first_receipts(
    attempts,
    start_at,
):
    """Extract the first valid receipt time per original."""

    first = {}

    for a in attempts:

        if a["outcome"] != "success":
            continue

        received = float(
            a["client_received_at"]
        )

        if received >= float(a["cutoff"]):
            raise ValueError(
                a["attempt_id"]
            )

        key = a["original_id"]

        t = received - start_at

        if key not in first or t < first[key]:
            first[key] = t

    return first


def goodput(
    first,
    lo,
    hi,
):
    """Calculate Goodput over a half-open interval."""

    if hi <= lo:
        raise ValueError(
            "Invalid window"
        )

    count = sum(
        lo <= t < hi
        for t in first.values()
    )

    return count / (hi - lo)


def measure_recovery(
    first,
    row,
    config,
):
    """Measure recovery for one formal experiment."""

    a = config["analysis"]

    trigger = config["trigger"]

    rate = int(row["rate"])

    enabled = {
        "True": True,
        "False": False,
    }[row["trigger_enabled"]]

    baseline = goodput(
        first,
        a["warmup_s"],
        trigger["start_s"],
    )

    fraction = a["recovery_fraction"]

    threshold = baseline * fraction

    result = {
        "baseline_goodput": baseline,

        "recovery_threshold": threshold,

        "first_healthy_start_s": None,

        "recovered": None,

        "censored": None,

        "recovery_time_s": None,
    }

    if not enabled:
        return {
            **result,
            "status": "control",
        }

    if baseline < rate * fraction:
        return {
            **result,
            "status": "inconclusive",
        }

    end = trigger["end_s"]

    stop = config["workload"]["duration_s"]

    width = a["recovery_window_s"]

    step = a["recovery_step_s"]

    needed = a["consecutive_windows"]

    lo = end

    streak = 0

    while lo + width <= stop:

        hi = lo + width

        gp = goodput(
            first,
            lo,
            hi,
        )

        if gp >= threshold:

            if result["first_healthy_start_s"] is None:
                result["first_healthy_start_s"] = lo

            streak += 1

        else:
            streak = 0

        if streak == needed:
            return {
                **result,

                "status": "recovered",

                "recovered": True,

                "censored": False,

                "recovery_time_s": hi - end,
            }

        lo += step

    return {
        **result,

        "status": "censored",

        "recovered": False,

        "censored": True,
    }