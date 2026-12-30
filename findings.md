# Experimental Findings

## 1. Research Question

Can client retries amplify backend work and delay system
recovery after a temporary service slowdown?

This study examines whether retry activity persists after
the original slowdown is removed and whether the resulting
additional work sustains degraded system performance.

## 2. Experimental Design

The formal experiment follows the frozen protocol v1.0
and uses dataset v1.0.

The experiment contains 48 runs across:

- Two original arrival rates of 48 and 68 requests/s.
- Four retry policies.
- Trigger-enabled and no-trigger conditions.
- Three seed identifiers of 101, 202 and 303.

The four policies are No Retry, Immediate Retry, Full
Jitter and Retry Budget.

Each run uses four asynchronous workers and a bounded
waiting queue with capacity 16.

Normal service time is 50 ms. During the slowdown,
service time increases to 150 ms.

The slowdown is active from 3 to 4 seconds.

Original arrivals continue for 10 seconds, followed by
a drain phase for outstanding work.

Pilot experiments are excluded from the formal results.

## 3. Recovery Measurement

Baseline Goodput is measured over [1, 3).

A recovery window is healthy when its Goodput reaches
at least 90% of the measured baseline.

Recovery requires three consecutive healthy windows,
using a one-second rolling window with a 0.5-second step.

The earliest measurable recovery confirmation time
is 2.0 seconds after slowdown removal.

Persistent degradation requires Goodput below 90% of
baseline in all three consecutive one-second bins
immediately following slowdown removal.

## 4. Results

### 4.1 Workload Delivery

| Metric | Result |
|---|---:|
| Formal runs | 48 |
| Planned originals | 27,840 |
| Submitted originals | 27,840 |
| Submission ratio | 100% |
| Total attempts | 28,309 |
| Total retries | 469 |
| Accepted attempts | 27,443 |
| Rejected attempts | 866 |
| Late completions | 349 |

All planned original requests were submitted.

All accepted backend attempts completed after draining.

### 4.2 Recovery Outcomes

| Metric | Result |
|---|---:|
| Triggered runs | 24 |
| Healthy matched controls | 24/24 |
| Recovered runs | 24/24 |
| Right-censored runs | 0 |
| Inconclusive runs | 0 |
| Persistent degradation | 0/24 |
| Median recovery time | 2.0 s |
| Recovery sample count | 24 |

All triggered runs satisfied the recovery criterion
at the earliest measurable confirmation time.

The recovery metric therefore cannot distinguish
faster recovery behavior within the first two seconds.

### 4.3 Post-trigger Retry Activity

The following counts are summed across three runs
per load and policy.

| Load | Policy | Retries | Accepted | Rejected |
|---:|---|---:|---:|---:|
| 48 | No Retry | 0 | 0 | 0 |
| 48 | Immediate | 36 | 6 | 30 |
| 48 | Full Jitter | 48 | 24 | 24 |
| 48 | Retry Budget | 8 | 0 | 8 |
| 68 | No Retry | 0 | 0 | 0 |
| 68 | Immediate | 17 | 0 | 17 |
| 68 | Full Jitter | 38 | 11 | 27 |
| 68 | Retry Budget | 0 | 0 | 0 |

After slowdown removal, clients submitted 147 retries.

The backend accepted 41 of these retries and rejected
the remaining 106.

The latest observed retry submission occurred approximately
259 ms after slowdown removal.

Retry activity therefore continued briefly into the
recovery period.

### 4.4 Queue Drainage

At slowdown removal, all 24 triggered runs had 16 waiting
attempts and four active workers.

The outstanding work already admitted before removal
completed within approximately 302 to 312 ms.

The following table reports waiting queue occupancy
one second after slowdown removal.

| Load | Policy | Seed 101 | Seed 202 | Seed 303 |
|---:|---|---:|---:|---:|
| 48 | No Retry | 0 | 0 | 0 |
| 48 | Immediate | 0 | 0 | 0 |
| 48 | Full Jitter | 0 | 0 | 0 |
| 48 | Retry Budget | 0 | 0 | 0 |
| 68 | No Retry | 5 | 5 | 5 |
| 68 | Immediate | 5 | 5 | 5 |
| 68 | Full Jitter | 6 | 7 | 7 |
| 68 | Retry Budget | 6 | 5 | 5 |

At high load, the No Retry policy still had five waiting
attempts one second after slowdown removal in every run.

Full Jitter showed one or two additional waiting attempts
relative to the matched No Retry runs at this observation
point.

All triggered runs had zero waiting attempts at the
two-second observation point after removal.

## 5. Interpretation

Retries amplified request submissions and introduced
additional backend work during recovery.

However, retry submissions were short-lived.

The matched No Retry experiments also exhibited temporary
queue accumulation, demonstrating that residual queueing
can occur without retry activity.

The observed queue dynamics are consistent with transient
backlog drainage following the temporary slowdown.

Several mechanisms may have limited feedback amplification:

- A maximum of two attempts per original request.
- Bounded queue capacity.
- Immediate rejection when the queue is full.
- A one-second original request deadline.
- Available service capacity after slowdown removal.

Additional controlled experiments would be required to
isolate the causal contribution of each mechanism.

The current observations do not satisfy the predefined
criteria for a metastability candidate.

## 6. Limitations

The experiment uses a single-process Python asyncio
simulation with deterministic original arrival schedules.

Service time is simulated using asyncio.sleep.

The model does not directly reproduce CPU contention,
network failures or multi-node coordination.

The recovery criterion has a minimum measurable
confirmation time of two seconds.

Three repetitions per condition provide limited
statistical power.

Seed identifiers for policies without random backoff
represent repeated-run labels.

The findings are restricted to the tested workloads,
retry policies and service configuration.

## 7. Conclusion

Under the tested configurations, retries amplified
request submissions and generated additional backend
work after slowdown removal.

All 24 triggered runs satisfied the recovery criterion
at the earliest measurable confirmation time.

No sustained retry-driven degradation was observed.

The evidence supports transient backlog drainage as an
explanation for the observed recovery behavior.

## 8. Supporting Artifacts

- [Frozen experimental protocol](protocol_v1.md)
- [Fixed configuration](fixed_config.yaml)
- [Formal experiment results](results/formal/formal_runs_all.csv)
- [Recovery analysis](results/analysis/recovery_summary.csv)
- [Feedback evidence](results/analysis/feedback_evidence.csv)