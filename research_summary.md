# Retry Amplification and Recovery After Temporary Service Slowdowns

**Motong Chen**<br>
MS in Computer Science, University of Chicago<br>
Independent Research Project | Distributed Systems and Reliability

[GitHub Repository](https://github.com/lvmotong1314-code/retry-storm-study)

## Research Question

**Can client retries sustain congestion after a temporary service slowdown ends?**

A client may time out while the server is still working on its request. A retry can then compete with unfinished work. I studied whether that extra traffic kept the service congested after it returned to normal speed.

## System and Implementation

I built a single-process Python asyncio simulator with fixed-rate, open-loop arrivals, four workers and a 16-slot FIFO queue. I logged attempt submissions and outcomes and checked request counts and deadlines. Across 48 runs, I compared four policies at two loads, with and without a one-second slowdown, using three repetitions per condition.

## Key Findings

At 68 original requests/s, Immediate Retry raised the median submission rate by 63% during the slowdown. Over each full run it added 48 submissions, yet both Immediate Retry and No Retry completed 632 of 680 original requests. A shared budget of eight retries per rolling second held the median rate to 76 attempts/s.

![Median attempt rates](results/analysis/attempt_rate.png)

*Median attempts per second across three runs. Shading marks the slowdown. Dashed lines show matched controls.*

All 24 slowdown runs met the recovery criterion at 2.0 seconds, the earliest possible confirmation. I found no sustained retry-driven congestion under these conditions.

## Limitations and Future Research

The model allowed one retry per request. Three runs per condition support descriptive comparisons, and the recovery metric cannot distinguish faster recoveries.

When do retries keep a queue congested? I would vary retry depth and queue capacity independently, comparing each case with matched no-retry and no-slowdown controls.
