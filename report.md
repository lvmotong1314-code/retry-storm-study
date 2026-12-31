# Retry Amplification and Recovery After Temporary Service Slowdowns

## Abstract

Can retries sustain congestion after a service slowdown
ends? We compared four policies in 48 controlled runs
of a Python asyncio simulator.

At 68 original requests/s, Immediate Retry raised the
median submission rate during the slowdown from 68 to
111 attempts/s without increasing the number of
successful requests.

At 48 requests/s, Full Jitter improved the median
success rate by 0.83 percentage points, while median
per-run p99 latency among successful requests rose
from 490 to 770 ms.

All 24 slowdown runs met the recovery criterion at
the earliest measurable time of 2.0 s. We observed
no sustained retry-driven degradation under these
conditions.

## 1. Introduction

A client may retry a request while the server is still
processing the first attempt. When a queue persists
after normal service resumes, it may reflect unfinished
work, new retries, or both.

This study investigates three research questions.

- **RQ1.** How do retries affect submission pressure
  and backend work?
- **RQ2.** How do recovery behavior and tail latency
  vary across retry policies?
- **RQ3.** Does retry activity sustain congestion
  after slowdown removal?

We use matched experimental controls to distinguish
temporary backlog drainage from potential retry-driven
feedback.

## 2. System Model

An open-loop generator schedules original requests
at a fixed rate independently of previous completions.

Four asynchronous workers serve a FIFO queue with
16 waiting slots. A full queue immediately rejects
new submissions with a simulated HTTP 503 response.
Client timeouts leave accepted backend work running.

Workers select a simulated service delay when they
start each attempt. The delay is 50 ms normally and
150 ms for attempts starting during the slowdown.
A slow attempt can finish after the slowdown ends.

Nominal service capacity falls from 80 to approximately
26.7 attempts/s during the slowdown.

Each original request receives a deadline one second
after its scheduled arrival. The effective cutoff
for attempt $j$ of request $i$ is

$$
C_{ij} = \min(a_{ij} + 0.5,\ s_i + 1.0),
$$

where $a_{ij}$ is the submission time and $s_i$ is
the scheduled original arrival time, both in seconds.

A successful response must arrive before this cutoff.
Only timeouts and HTTP 503 rejections permit a retry.
All retries share the original deadline.

| Policy | Maximum attempts | Retry delay | Shared budget |
|---|---:|---|---|
| No Retry | 1 | None | None |
| Immediate | 2 | Zero | None |
| Full Jitter | 2 | Uniform 0–50 ms | None |
| Retry Budget | 2 | Uniform 0–50 ms | 8 retries/s |

Retry Budget limits submissions across all clients
within a rolling one-second window. A submitted retry
consumes a budget slot even if the service rejects it.

## 3. Experimental Methodology

### 3.1 Calibration and Experimental Design

Calibration identified two healthy loads, 48 and 68
original requests/s, corresponding to 60% and 85%
of nominal capacity.

We excluded [pilot experiments](results/pilot/pilot_log.md)
from formal estimates and froze the
[experimental protocol](protocol_v1.md) and
[configuration](fixed_config.yaml) before formal data
collection.

The formal experiment crossed two loads, four policies,
two slowdown conditions and three seed identifiers
(101, 202 and 303), producing 48 runs.

Arrivals are deterministic. Seeds control per-request
jitter and serve as repetition labels for deterministic
policies.

Each run starts with fresh system state and permits
up to 100 pending client tasks.

We match no-trigger controls by load, policy and seed.
We compare retry policies with No Retry under matching
load, trigger and seed conditions.

### 3.2 Measurement Timeline and Metrics

| Time interval | Phase |
|---|---|
| [0, 1) s | Warm-up |
| [1, 3) s | Baseline |
| [3, 4) s | Slowdown or matched control |
| [4, 10) s | Recovery observation |
| After 10 s | Drain outstanding work |

Goodput counts distinct original requests by first
valid client receipt per second.

Retry amplification is defined as

$$
A = \frac{N_{\text{attempts}}}
{N_{\text{submitted originals}}}.
$$

Queue occupancy counts accepted attempts awaiting
service. We reconstruct occupancy from admission
and service-start timestamps at 50 ms intervals
for visualization.

End-to-end latency measures the interval from scheduled
arrival to first valid receipt. We calculate p95 and
p99 using nearest-rank percentiles over valid receipts
in [1, 10) s. Estimates with fewer than 100 observations
are marked as unstable.

### 3.3 Recovery Criteria

A healthy baseline reaches at least 90% of the configured
arrival rate. Matched no-trigger controls must satisfy
this threshold in every complete second after warm-up.

Recovery requires three consecutive one-second windows
at or above 90% of measured baseline Goodput.

Windows begin at slowdown removal and advance by
0.5 seconds. Recovery is confirmed at the end of the
third consecutive healthy window. Unconfirmed runs
are right-censored at the observation boundary.

Persistent degradation requires all three one-second
bins immediately after removal to fall below 90%
of baseline Goodput.

A metastability candidate additionally requires healthy
controls, evidence of sustained feedback relative to
No Retry and reproduction across all three repetitions.

## 4. Experimental Results

### 4.1 Data Quality and Summary

All 27,840 planned original requests were submitted.
The logs recorded 28,309 attempts, 469 retries and
349 late backend completions.

All 24 no-trigger controls were healthy. Median run
duration including drain was 10.034 s. The median
per-run p95 send drift was 1.08 ms.

All runs passed request accounting and deadline
validation checks.

**Table 1. Triggered runs, median of three repetitions per condition.**

| Load | Policy | Amp. | Success | Goodput | p95 (ms) | p99 (ms) | Recovery (s) |
|---:|---|---:|---:|---:|---:|---:|---:|
| 48 | No Retry | 1.000 | 96.67% | 46.2 | 343.86 | 489.78 | 2.0 |
| 48 | Immediate | 1.033 | 97.08% | 46.4 | 354.91 | 489.91 | 2.0 |
| 48 | Full Jitter | 1.048 | 97.50% | 46.6 | 355.30 | 769.95 | 2.0 |
| 48 | Retry Budget | 1.017 | 96.67% | 46.2 | 343.87 | 489.51 | 2.0 |
| 68 | No Retry | 1.000 | 92.94% | 62.9 | 235.32 | 427.61 | 2.0 |
| 68 | Immediate | 1.071 | 92.94% | 62.9 | 235.33 | 427.63 | 2.0 |
| 68 | Full Jitter | 1.081 | 93.09% | 63.0 | 246.82 | 441.46 | 2.0 |
| 68 | Retry Budget | 1.012 | 92.94% | 62.9 | 235.31 | 427.61 | 2.0 |

Load and Goodput are measured in requests/s.
Goodput covers [0, 10) s. Success includes valid
responses during drain. Amp. denotes run-level
amplification.

Each run contributed 416–612 valid latency samples.

### 4.2 Submission Pressure and Backend Work

At high load, Immediate Retry generated 48 additional
submissions per run relative to No Retry.

Both policies recorded 652 accepted attempts and
632 successful originals in every repetition.

At seed 202, four of the 652 admissions under
Immediate Retry were retries.

Retry Budget reduced the median slowdown submission
rate from 111 attempts/s under Immediate Retry to 76.

![Attempt rates](results/analysis/attempt_rate.png)

*Figure 1. Median attempts per second across three
runs. Shading marks the slowdown interval. Dashed
lines show matched controls.*

### 4.3 Goodput and Queue Dynamics

During the slowdown, median Goodput fell from 48
to 26 requests/s at low load and from 68 to 19
requests/s at high load.

At low load, Full Jitter achieved 58 successful
requests/s during the first second after removal,
compared with 54 under No Retry.

![Goodput](results/analysis/goodput.png)

*Figure 2. Median Goodput in one-second bins across
loads and retry policies.*

All triggered runs had 16 waiting attempts at
slowdown removal.

One second later, high-load No Retry runs retained
five waiting attempts each, compared with six, seven
and seven under Full Jitter.

All waiting queues were empty at the two-second
observation point.

![Waiting queue](results/analysis/queue.png)

*Figure 3. Median waiting queue occupancy reconstructed
at 50 ms intervals.*

### 4.4 Recovery and Persistent Degradation

All 24 triggered runs confirmed recovery at 2.0 s
(median 2.0 s, n = 24, zero censored).

The first three overlapping windows cover two seconds,
making this the earliest possible confirmation.

![Recovery times](results/analysis/recovery.png)

*Figure 4. All 24 observations lie on the earliest
recovery confirmation boundary.*

After slowdown removal, the backend accepted 41 of
147 retry submissions. The latest observed retry
occurred approximately 259 ms after removal.

No run satisfied the persistent degradation criterion.

### 4.5 Tail Latency

At low load, Full Jitter completed 468 of 480 originals,
compared with 464 under No Retry.

Its per-run p99 values were 769.95, 778.93 and
492.04 ms for seeds 101, 202 and 303, respectively.

![Successful request latency](results/analysis/latency.png)

*Figure 5. Each dot represents one run. Short horizontal
lines indicate medians. Failed requests are excluded
from latency measurements.*

## 5. Discussion and Limitations

### 5.1 Interpretation

Successful retries did not necessarily produce equivalent
net gains in successful requests.

At low load with seed 101, Full Jitter produced
11 successful retries while initial successes fell
from 464 to 457, leaving four additional successful
originals overall.

Every successful latency sample above 500 ms in the
low-load Full Jitter runs came from a retry. This helps
explain why success rates and p99 latency could rise
together.

Failed requests contribute no successful latency
observations. A lower p99 at higher load can therefore
coexist with a lower success rate.

Bounded retries, queue admission limits, original
deadlines and spare service capacity may have constrained
feedback amplification. The experiment does not isolate
their individual causal contributions.

### 5.2 Limitations

The single-process simulator uses deterministic arrivals
and simulated service delays. It omits network failures,
heterogeneous service demands and resource contention
across multiple machines.

Each original request can retry at most once, leaving
later exponential backoff rounds untested.

Three repetitions per condition support descriptive
comparisons only. The two-second recovery measurement
floor prevents ranking faster recoveries.

## 6. Conclusion

Retries increased submission pressure, while the observed
queue dynamics were consistent with temporary backlog
drainage.

No sustained retry-driven degradation was observed
under the tested configurations.

A follow-up experiment could vary retry depth and
queue capacity independently to investigate when
retry activity sustains congestion.

## Supporting Artifacts

- [Experimental protocol](protocol_v1.md)
- [Frozen configuration](fixed_config.yaml)
- [Formal experiment results](results/formal/formal_runs_all.csv)
- [Recovery summary](results/analysis/recovery_summary.csv)
- [Feedback evidence](results/analysis/feedback_evidence.csv)
- [Latency summary](results/analysis/latency_summary.csv)
- [Timing summary](results/analysis/timing_summary.csv)