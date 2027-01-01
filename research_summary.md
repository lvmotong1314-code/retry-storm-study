# Retry Amplification and Recovery After Temporary Service Slowdowns

**Xuye Yang**  
MS in Computer Science, University of Chicago  
Independent Research Project | Distributed Systems and Reliability

[GitHub Repository](https://github.com/lvmotong1314-code/retry-storm-study)

## Research Question

**Can client retries sustain congestion after a temporary
service slowdown ends?**

Retries can improve the probability of completing an
individual request. Under overload, however, retries may
increase submission pressure while the server is still
processing earlier attempts.

I investigated how retry policies affect request
amplification, successful throughput, tail latency, and
recovery. The study distinguishes temporary backlog
drainage from congestion sustained by retry feedback.

## System and Implementation

I built a single-process Python asyncio simulator with
a fixed-rate open-loop workload generator, four workers,
and a FIFO queue with 16 waiting slots. Accepted backend
work continues after client timeouts.

I implemented four policies: No Retry, Immediate Retry,
Full Jitter, and a shared sliding-window Retry Budget.
The simulator records per-attempt timestamps and
validates request accounting and deadline constraints.

I conducted 48 controlled runs across two arrival rates,
four policies, two slowdown conditions, and three
repetitions per condition.

## Key Findings

At 68 original requests/s, Immediate Retry increased the
median submission rate during the slowdown by **63%**
(from 68 to 111 attempts/s). A shared Retry Budget
limited it to 76 attempts/s.

Despite 48 additional submissions per run, Immediate
Retry completed the same number of original requests
as No Retry (632 of 680).

![Attempt rate by retry policy and load](results/analysis/attempt_rate.png)

*Figure 1. Median submission rates across three repetitions.
Shading marks the one-second slowdown. Dashed lines show
matched controls without a slowdown.*

All 24 slowdown runs met the recovery criterion at the
earliest measurable time of 2.0 seconds. No sustained
retry-driven congestion was observed under the tested
conditions.

## Limitations and Future Research

The single-process simulator uses deterministic arrivals
and permits at most one retry per request. Three repetitions
per condition support descriptive comparisons, and the
two-second recovery measurement floor limits comparisons
of faster recoveries.

**When can retry amplification become sustained congestion?**

I would independently vary retry depth and queue capacity,
using matched controls to distinguish persistent retry
feedback from temporary backlog drainage.