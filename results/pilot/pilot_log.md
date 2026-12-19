
## Day 8 · 20261219_151143_914818

- Rates 48 and 68/s, duration 10s, max_pending 100
- Slowdown off or [3, 4)s at 0.15s per attempt
- No retry vs one retry on timeout or 503, using sleep(0)
- ExperimentConfig(worker_count=4, queue_capacity=16, service_time_seconds=0.05, attempt_timeout_seconds=0.5, request_deadline_budget_seconds=1.0)

### Observations

- All four no-trigger control runs completed without
  retries, timeouts, rejections or generator drops.
- Under the low-load trigger condition, immediate retry
  increased successful originals from 464 to 466.
- Under the high-load trigger condition, both policies
  completed 632 successful originals.
- Immediate retry generated 16 additional attempts at
  low load and 48 additional attempts at high load.
- Run-level retry amplification reached 1.033 at low
  load and 1.071 at high load.
- During the high-load trigger window, the client
  submitted 111 attempts for 68 first submissions.

### Retry outcomes

- At low load, 2 of 16 retries were accepted.
  Both completed successfully.
- At high load, 4 of 48 retries were accepted.
  All four timed out.
- The high-load backend processed 652 attempts under
  both policies.
- Immediate retry increased submission pressure but
  produced no net increase in high-load backend
  completion count.

### Recovery observations

- At high load, both policies showed a substantial
  Goodput decline during the slowdown.
- Goodput returned to 68 requests/s in the [6, 7)
  second window and remained stable through the end
  of the observation period.
- No retries were observed after the [4, 5) second
  window.
- No sustained post-trigger degradation was observed
  in this pilot batch.

### Interpretation

The observed behavior is consistent with temporary
queue buildup followed by backlog clearance.

The bounded queue, immediate rejection, limited retry
count and original request deadline may have constrained
the retry feedback loop.

This pilot did not establish a metastable failure.

### Limitations

- One run per experimental condition.
- Fixed-rate arrivals and deterministic configured
  service times.
- Single-process asyncio simulation.
- One-second windows may hide short-lived fluctuations.
- Formal recovery criteria have not yet been frozen.

### Decisions for the next pilot

- Retain the current baseline configuration for the
  initial backoff and jitter comparison.
- Compare retry timing and backend admission outcomes.
- Keep the original request deadline and retry cap
  consistent across comparable policies.
- Record any subsequent parameter or model changes.