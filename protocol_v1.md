# Experimental Protocol v1.0

- Project: Retry Storm / Overload Recovery Study
- Version: 1.0
- Freeze date: 2026-12-20
- Status: Frozen before formal experiments
- Configuration: fixed_config.yaml

## 1. Research question

After a temporary service slowdown ends, can client retries
amplify backend work and delay or prevent system recovery?

The study investigates how bounded retries, randomized
backoff and shared retry budgets affect recovery under
controlled open-loop workloads.

Normal recovery and effective retry containment are valid
experimental outcomes.

## 2. System model

The experiment uses a single-process Python asyncio model.

The system contains:

- A fixed-rate open-loop request generator.
- A bounded asynchronous queue.
- Four asynchronous workers.
- Client-side attempt timeouts and original deadlines.
- A temporary service-time slowdown.
- Four configurable retry policies.

The queue rejects submissions immediately when full.

Accepted backend work continues after client timeout.
Late completions are recorded separately.

All experimental timestamps use a monotonic clock.

An original request represents one user demand.
An attempt represents one actual submission.

Each original request may contribute at most one
successful response.

## 3. Pilot calibration and parameter selection

Pilot data are stored separately under results/pilot/.

Day 7 established a nominal service capacity of
80 attempts per second.

Calibration showed stable behavior at 48 and 68
original requests per second. Queueing increased near
the nominal capacity boundary.

The selected loads are 60% and 85% of nominal capacity.

Day 8 compared no retry and immediate retry.

Day 9 introduced capped exponential backoff with
Full Jitter and reproducible per-request random streams.

Day 10 introduced a shared sliding-window retry budget
of eight retries per second.

The high-load Day 10 pilot recorded 52 retries with
Full Jitter and eight retries with the shared budget.
The corresponding average Goodput values were
63.0 and 62.9 requests per second.

The pilot supported retaining the existing workload,
slowdown, deadline and retry parameters.

Pilot observations are exploratory and excluded from
formal estimates.

## 4. Fixed service configuration

| Parameter | Value |
|---|---:|
| Workers | 4 |
| Queue capacity | 16 |
| Normal service time | 0.05 s |
| Slow service time | 0.15 s |
| Attempt timeout | 0.50 s |
| Original deadline budget | 1.00 s |
| Maximum pending client tasks | 100 |
| Low arrival rate | 48/s |
| High arrival rate | 68/s |
| Arrival duration | 10 s |

The original deadline is calculated from scheduled_at.

Each attempt uses the earlier of its attempt timeout
and the original request deadline.

An attempt cannot be submitted at or after its original
deadline.

## 5. Retry policies

| Policy | Maximum attempts | Jitter | Shared budget |
|---|---:|---|---|
| no_retry | 1 | Disabled | Disabled |
| immediate | 2 | Disabled | Disabled |
| full_jitter | 2 | Enabled | Disabled |
| retry_budget | 2 | Enabled | 8 per rolling second |

Timeout and simulated HTTP 503 rejection are retryable.

Successful and expired attempts are terminal.

The Full Jitter delay is sampled uniformly between zero
and the capped exponential backoff upper bound.

The base delay is 0.05 seconds.
The maximum delay is 0.20 seconds.

With two maximum attempts, only the first random
backoff interval is exercised.

The shared retry budget applies to actual retry
submissions within the interval (t - 1, t].

Budget checks occur after backoff and deadline checks.

A denied retry creates no additional attempt.
A granted retry consumes its slot even if the service
subsequently rejects it.

Each run creates a fresh retry budget.

## 6. Experimental timeline

| Relative interval | Phase |
|---|---|
| [0, 1) | Warm-up |
| [1, 3) | Pre-trigger baseline |
| [3, 4) | Temporary slowdown or matched control |
| [4, 10) | Recovery observation |
| After 10 s | Drain remaining work |

Service time is selected when a worker starts processing
an attempt.

The trigger applies when service_started_at falls within
the configured slowdown interval.

Record the absolute monotonic trigger boundaries and
actual service-time selections.

The trigger ends at the configured monotonic end boundary.
Previously started slow work may continue afterward.

New original arrivals stop after ten seconds.

Remaining client tasks and accepted backend work are
drained before final validation.

## 7. Formal experimental matrix

The formal matrix contains:

- Two original arrival rates.
- Four retry policies.
- Trigger enabled and disabled.
- Three seed identifiers.

The retry seeds are 101, 202 and 303.

The planned total is 48 runs.

Arrivals are deterministic and independent of retry
randomness. No arrival random seed is required.

Each jitter-enabled original request uses a random
stream derived from the retry seed and original ID.

Within a given load and seed, all policies use identical
relative arrival schedules and deadline budgets.

Policies without random backoff use the seed identifiers
as repeated-run labels.

Runs execute sequentially with fresh service,
generator, client and budget state.

Day 11 executes the high-load batch.
Day 12 executes the low-load batch.

Within each batch, execute seeds in ascending order.
For each seed, run both trigger conditions for each
policy in the order listed in Section 5.

## 8. Metrics

### 8.1 Goodput

Goodput is the number of distinct original requests
whose first valid client receipt occurs within a
measurement window, divided by the window duration.

A valid success must occur before both the original
deadline and the effective attempt cutoff.

Report one-second Goodput bins and average Goodput
over [0, 10).

Report total successful originals after draining
separately.

### 8.2 Retry amplification

Retry amplification equals total submitted attempts
divided by actually submitted original requests.

Report planned originals, submitted originals,
generator drops and expired-before-send counts.

Report both run-level amplification and per-second
attempt submission counts.

### 8.3 Backend work

Report:

- Accepted attempts.
- Rejected attempts.
- Processed attempts.
- Accepted retries.
- Successful retries.
- Late completions.
- Budget-denied retries.

Distinguish submitted attempts from backend processing.

### 8.4 Response latency

Measure successful original request latency from
scheduled_at to the first valid client receipt.

Calculate p95 and p99 using the nearest-rank method
over valid receipts in [1, 10).

Report the effective sample count.

Mark latency percentiles as unstable when fewer than
100 valid observations are available.

### 8.5 Queue and timing

Report queue occupancy and queue waiting time.

Reconstruct waiting queue occupancy at time t using
accepted_at <= t < service_started_at.

Report event-loop lag and actual send drift using
median, p95 and maximum values.

Report the original submission ratio and actual
elapsed run duration, including drain time separately.

## 9. Recovery criterion

For each triggered run, calculate baseline Goodput
over [1, 3).

A healthy recovery window must achieve at least
90% of that run's measured baseline Goodput.

Use:

- Rolling window length of 1.0 second.
- Rolling step of 0.5 seconds.
- Three consecutive healthy windows.

The first eligible window is [4, 5).

Recovery confirmation time equals the end of the
third consecutive healthy window minus the trigger
end time.

The minimum measurable confirmation time is two
seconds.

Record the first healthy window separately.

If recovery is unconfirmed at the observation boundary,
record recovered=false, censored=true and a missing
recovery time.

Control runs have no recovery time.

If the baseline is unavailable or unhealthy, mark
recovery analysis as inconclusive.

## 10. Persistent degradation assessment

A healthy baseline must achieve at least 90% of the
configured original arrival rate.

A matched no-trigger control must sustain at least
90% of the configured arrival rate in every complete
one-second bin after warm-up.

Persistent degradation requires post-trigger Goodput
below 90% of baseline for at least three consecutive
one-second bins starting at trigger removal.

A metastability candidate additionally requires:

- Healthy matched no-trigger controls.
- Evidence of sustained additional work associated
  with retry or congestion feedback after removal.
- Comparison against matched no-retry behavior.
- Reproduction across all three seed identifiers.

Transient backlog drainage alone is insufficient.

These are project-specific operational criteria.

If observations cannot distinguish persistent feedback
from temporary queue drainage, report inconclusive.

## 11. Validation and data integrity

Validate every run after draining.

Required checks include:

1. Unique request and attempt identifiers.
2. Sequential attempt numbering.
3. Maximum attempt limits.
4. No submission at or after the original deadline.
5. At most one success per original request.
6. No pending attempts after completion.
7. Planned original request accounting.
8. Accepted and rejected submission accounting.
9. Accepted backend work completes after draining.
10. Sliding-window retry budget compliance.

A valid run must preserve the following identities:

- Planned = submitted + generator drops
  + expired before send.
- Attempts = submitted originals + retries.
- Attempts = accepted + rejected.
- Processed = accepted after draining.

Record incomplete workload delivery, timing drift
and actual submission rates.

Do not silently discard unfavorable runs.

Mark runs with broken invariants or incomplete logs
as invalid.

If an implementation bug affects formal results,
record the affected version and rerun all affected
comparison groups consistently after correction.

## 12. Data storage and analysis

Store formal results under results/formal/.

Each run must record its unique run ID, seed, policy,
trigger condition, workload, complete configuration
and execution environment.

Retain attempt-level records, arrival samples,
window metrics and run summaries.

Use the same metric definitions for all strategies.

Report per-seed results and descriptive summaries
across seeds.

For recovery time, report the number recovered,
the number censored and the median observed recovery
time among recovered runs, with its sample count.

Preserve comparisons within matching load, trigger
and seed conditions.

Do not pool individual attempts as independent
experimental repetitions.

## 13. Limitations

This study uses a single-process asynchronous
simulation with fixed-rate arrivals.

Service delay is simulated using asyncio.sleep.

The model does not directly reproduce CPU contention,
network behavior or multi-node coordination.

Operating-system and event-loop scheduling introduce
timing variability.

Three repetitions provide limited statistical power.

Quantitative conclusions are restricted to the
configured simulation.

## 14. Freeze rule

The formal configuration and analysis criteria are
frozen before Day 11.

Any subsequent changes must be documented, versioned
and separated from the original formal comparison.

Formal results must not determine retrospective
threshold or parameter selection.