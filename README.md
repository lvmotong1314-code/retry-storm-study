# Retry amplification and recovery after a temporary slowdown

Can client retries keep a service congested after its normal processing speed returns?
I studied this question in a single-process Python asyncio simulator across 48 controlled runs.

At 68 original requests/s, immediate retries raised the median submission rate during
the one-second slowdown from **68 to 111 attempts/s**. Both policies completed
632 of 680 original requests per run. A shared retry budget held the median rate
to 76 attempts/s. All 24 slowdown runs met the recovery criterion at the earliest
measurable time of 2 seconds.

[One-page summary](research_summary.pdf) · [Research report](report.pdf) · [Full methodology](report.md)

![Median attempt rates by load and retry policy](results/analysis/attempt_rate.png)

Each panel shows the median of three runs per second. Shading marks the slowdown.
Dashed lines show matched runs without a slowdown.

## Reproduce the high-load comparison

Use Git, Bash and Python 3.12 with venv support on macOS or Linux.
The first run needs package download access. I tested Python 3.12.10 on macOS.

```bash
git clone https://github.com/lvmotong1314-code/retry-storm-study.git
cd retry-storm-study
./reproduce.sh
```

The script prepares .venv-reproduce, installs pinned dependencies, runs pytest,
then compares No Retry and Immediate Retry at 68 requests/s with seed 101.
The two runs take about 20 seconds plus setup, tests and drain time.
This demonstration covers two of the 48 formal cases.

Open the output directory printed by the script under `results/reproduction/`.
Each successful run contains a VALID marker, metadata.json and five CSV files.
Compare attempts_sent at second 3 in windows.csv, then compare success in summary.csv.
Event-loop scheduling can shift individual measurements.

## Design and evidence

The generator schedules arrivals independently of responses. Four workers serve
a FIFO queue with 16 waiting slots. Client timeouts leave accepted work running.
For one second, new service starts take 150 ms instead of 50 ms.

- [Protocol](protocol_v1.md) and [frozen parameters](fixed_config.yaml)
- [Simulator and analysis code](src/retry_storm/) and [tests](tests/)
- [48 formal runs](results/formal/formal_runs_all.csv) and [analysis outputs](results/analysis/)

## Limits and next question

Fixed arrivals, simulated delays and one retry per request limit generalization.
Three repetitions support descriptive comparisons. The recovery criterion cannot
distinguish recoveries faster than two seconds. A follow-up would vary retry depth
and queue capacity independently, retaining matched controls to separate backlog
drainage from sustained retry feedback.
