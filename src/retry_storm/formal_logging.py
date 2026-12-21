import json
import platform
import subprocess

from collections import Counter
from dataclasses import asdict

import yaml

from retry_storm.day6_demo import write_csv

from retry_storm.formal_config import ROOT

from retry_storm.formal_runner import (
    RunData,
    run_case,
)

from retry_storm.metrics import (
    load_counts,
    window_metrics,
)

def validate_logs(
    data: RunData,
    config: dict,
):
    """Check formal experiment constraints."""

    r = data.result

    policy = config["policies"][data.spec.policy]

    if len(data.schedule) != (
        data.spec.rate
        * config["workload"]["duration_s"]
    ):
        raise ValueError(
            "Wrong schedule length"
        )

    if any(
        a.attempt_number > policy["max_attempts"]
        for a in r.attempts
    ):
        raise ValueError(
            "Attempt cap exceeded"
        )

    retries = [
        a
        for a in r.attempts
        if a.attempt_number > 1
    ]

    if any(
        a.retry_trigger not in ("timeout", "503")
        for a in retries
    ):
        raise ValueError(
            "Missing retry reason"
        )

    limit = policy["budget_limit"]

    if limit is None:
        if r.budget_denied:
            raise ValueError(
                "Unexpected budget denial"
            )

    else:
        times = sorted(
            a.sent_at
            for a in retries
        )

        window = config["retry"]["budget_window_s"]

        for i in range(limit, len(times)):
            if (
                times[i] - times[i - limit]
                < window
            ):
                raise ValueError(
                    "Retry budget exceeded"
                )

    accepted = Counter(
        a.attempt_id
        for a in r.attempts
        if a.accepted_at is not None
    )

    if accepted != Counter(
        s.attempt_id
        for s in data.service_samples
    ):
        raise ValueError(
            "Service sample mismatch"
        )

def make_windows(data, config):
    """Build fixed-width measurement windows."""

    rows = []

    step = config["analysis"]["bin_s"]

    duration = config["workload"]["duration_s"]

    attempts = data.result.attempts

    for sec in range(0, duration, step):
        lo = data.start_at + sec
        hi = lo + step

        sent = [
            a
            for a in attempts
            if lo <= a.sent_at < hi
        ]

        rows.append({
            "run_id": data.spec.run_id,

            "second": sec,

            "attempts_sent": len(sent),

            "retries_sent": sum(
                a.attempt_number > 1
                for a in sent
            ),

            **window_metrics(
                data.schedule,
                attempts,
                start=lo,
                end=hi,
            ),
        })

    return rows

def make_summary(data, config, windows):
    """Build one run-level summary."""

    r = data.result

    counts = load_counts(
        data.schedule,
        r,
    )

    outcomes = Counter(
        a.outcome.value
        for a in r.attempts
    )

    retries = [
        a
        for a in r.attempts
        if a.attempt_number > 1
    ]

    duration = config["workload"]["duration_s"]

    trigger = data.trigger

    return {
        "run_id": data.spec.run_id,

        **asdict(data.spec),

        "start_at": data.start_at,

        "trigger_start_at": (
            trigger.starts_at if trigger else None
        ),

        "trigger_end_at": (
            trigger.ends_at if trigger else None
        ),

        "observation_end_at": data.observation_end_at,

        "clients_done_at": data.clients_done_at,

        "stopped_at": data.stopped_at,

        "elapsed_s": data.elapsed_s,

        "drain_s": data.drain_s,

        **counts,

        "submission_ratio": (
            counts["submitted"] / counts["planned"]
        ),

        "success": outcomes["success"],
        "timeout": outcomes["timeout"],
        "rejected": outcomes["rejected"],
        "expired": outcomes["expired"],

        "accepted": sum(
            a.accepted_at is not None
            for a in r.attempts
        ),

        "processed": len(data.service_samples),

        "late": len(data.late_ids),

        "accepted_retries": sum(
            a.accepted_at is not None
            for a in retries
        ),

        "retry_success": sum(
            a.outcome.value == "success"
            for a in retries
        ),

        "retry_503": sum(
            a.retry_trigger == "503"
            for a in retries
        ),

        "retry_timeout": sum(
            a.retry_trigger == "timeout"
            for a in retries
        ),

        "goodput_per_s": sum(
            w["successful_originals"]
            for w in windows
        ) / duration,
    }

def save_tables(folder, data, config):
    """Validate and persist one completed run."""

    validate_logs(data, config)

    key = data.spec.run_id

    r = data.result

    late = set(data.late_ids)

    deadlines = {
        o.original_id: o.request_deadline
        for o in data.schedule
    }

    dropped = set(r.dropped_original_ids)

    expired = set(r.expired_before_send_ids)

    attempts = []

    for a in r.attempts:
        row = asdict(a)

        row.pop("wait_limit")

        attempts.append({
            "run_id": key,

            **row,

            "cutoff": a.effective_limit[0],

            "late": a.attempt_id in late,
        })

    arrivals = [
        {
            "run_id": key,

            **asdict(s),

            "request_deadline": (
                deadlines[s.original_id]
            ),

            "dropped": s.original_id in dropped,

            "expired_before_send": (
                s.original_id in expired
            ),

            "lag_ms": s.event_loop_lag * 1000,

            "drift_ms": (
                s.send_drift * 1000
                if s.send_drift is not None
                else None
            ),
        }
        for s in r.samples
    ]

    services = [
        {
            "run_id": key,
            **asdict(s),
        }
        for s in data.service_samples
    ]

    windows = make_windows(
        data,
        config,
    )

    summary = make_summary(
        data,
        config,
        windows,
    )

    write_csv(folder / "arrivals.csv", arrivals)

    write_csv(folder / "attempts.csv", attempts)

    write_csv(folder / "services.csv", services)

    write_csv(folder / "windows.csv", windows)

    write_csv(folder / "summary.csv", [summary])

    return summary

def git_output(*args):
    """Read Git information from the project repository."""

    return subprocess.check_output(
        ["git", *args],
        cwd=ROOT,
        text=True,
    ).strip()

async def run_and_save(
    batch,
    spec,
    config,
    experiment,
):
    """Execute and save one formal experiment."""

    folder = batch / spec.run_id

    folder.mkdir(
        parents=True,
        exist_ok=False,
    )

    try:
        metadata = {
            "run_id": spec.run_id,

            "spec": asdict(spec),

            "config": config,

            "python": platform.python_version(),

            "platform": platform.platform(),

            "pyyaml": yaml.__version__,

            "commit": git_output(
                "rev-parse",
                "HEAD",
            ),

            "source_changes": git_output(
                "status",
                "--short",
                "--",
                "src",
            ),
        }

        (folder / "metadata.json").write_text(
            json.dumps(
                metadata,
                indent=2,
            ) + "\n",
            encoding="utf-8",
        )

        data = await run_case(
            spec,
            config,
            experiment,
        )

        summary = save_tables(
            folder,
            data,
            config,
        )

        (folder / "VALID").touch()

        return summary

    except Exception as exc:
        (folder / "INVALID.txt").write_text(
            f"{type(exc).__name__}: {exc}\n",
            encoding="utf-8",
        )

        raise