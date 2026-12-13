# Experimental Protocol Draft

- Version: 0.1
- Date: 2026-12-13
- Status: Draft
- Project: Retry Storm / Overload Recovery Study

## 1. Research question

After a temporary service slowdown ends, can client retries amplify backend
work and delay or prevent system recovery?

The experiment does not assume that a metastable failure must occur. A result
showing normal recovery or successful retry containment is also valid.

## 2. Model boundary

This project models a single Python process containing:

- an open-loop request generator;
- a bounded asynchronous queue;
- a fixed number of asynchronous workers;
- client-side timeout and retry logic;
- a temporary service-time slowdown.

The model is intended to study retry and queue feedback under controlled
conditions. It is not a real multi-node distributed system and must not be
described as one.

## 3. Core entities

### Original request

An original request represents one user demand.

Each original request has:

- one unique `original_id`;
- one planned `scheduled_at` time;
- one absolute `request_deadline`;
- zero or more attempts.

An original request may contribute at most one successful result to Goodput.

### Attempt

An attempt represents one concrete submission made on behalf of an original
request.

Each attempt has:

- one unique `attempt_id`;
- the `original_id` to which it belongs;
- an `attempt_number`;
- an actual `sent_at` time;
- one `attempt_timeout`;
- one client-visible outcome.

Multiple attempts may belong to the same original request.

## 4. Time semantics

All latency, timeout, deadline, trigger, and recovery measurements must use a
monotonic clock.

`scheduled_at`, `sent_at`, and `request_deadline` are absolute monotonic
timestamps within one program run.

`attempt_timeout` and `request_deadline_budget_seconds` are durations.

For an original request:

`request_deadline = scheduled_at + request_deadline_budget_seconds`

Monotonic timestamps from different program runs must not be directly
compared as wall-clock dates.

## 5. Client-visible attempt outcomes

The initial attempt outcomes are:

- `pending`: no client-visible result yet;
- `success`: the client received success before the original deadline;
- `timeout`: this attempt exceeded its attempt timeout;
- `rejected`: the server rejected the attempt because capacity was unavailable;
- `expired`: the original request deadline had already passed.

A client timeout does not mean that accepted backend work was cancelled.

If backend work completes after the client has timed out or abandoned the
request, it must be recorded separately as a late completion and must not be
changed into a client-visible success.

## 6. Initial invariants

The following rules must always hold:

1. Each `original_id` identifies exactly one original request.
2. Each `attempt_id` identifies exactly one attempt.
3. One original request may create multiple attempts.
4. Every attempt must reference an existing original request.
5. Attempt numbers for one original request begin at 1 and increase.
6. One original request may contribute at most one success to Goodput.
7. A response received after the original request deadline is not successful
   Goodput.
8. No retry may be sent after the original request deadline.
9. Client timeout must not automatically cancel accepted backend work.
10. Pilot data and formal experimental data must be stored separately.

## 7. Preliminary metrics

### Goodput

The number of distinct original requests for which the client receives a
successful response before the original request deadline, measured per unit
of time.

Multiple successful attempts for the same original request must not increase
Goodput more than once.

### Retry amplification

`total number of attempts / number of actually submitted original requests`

The experiment must also report planned originals, actually submitted
originals, and generator drops separately.

### Response latency

For a successful original request, response latency is measured from its
scheduled or arrival time to the time the client receives the successful
response.

The exact latency origin and aggregation window will be frozen before formal
experiments.

### Recovery time

Recovery time begins when the temporary slowdown actually ends.

The exact rolling window, baseline fraction, and required number of
consecutive healthy windows will be calibrated during pilot experiments and
frozen before formal experiments.

If recovery is not observed before the observation period ends, the result
must be recorded as not recovered or censored.

## 8. Parameters not yet frozen

The following values remain exploratory:

- worker count;
- queue capacity;
- normal service time;
- slowdown service time;
- arrival rate;
- trigger start and duration;
- attempt timeout;
- request deadline budget;
- retry limit;
- maximum pending requests;
- recovery window and threshold;
- number of experimental repetitions.

These parameters may change during calibration and pilot runs, but not after
the formal protocol is frozen.

## 9. Experiment phases

- Day 1–6: implementation and correctness testing;
- Day 7: baseline capacity calibration;
- Day 8–10: pilot experiments and parameter selection;
- end of Day 10: freeze formal protocol and configuration;
- Day 11–12: formal experimental runs.

If a program bug is discovered during formal experiments, all affected runs
must be marked invalid and the affected comparison groups must be rerun
consistently.

## 10. Current non-goals

The current project does not include:

- HTTP deployment;
- Docker or Kubernetes;
- Kafka;
- Airflow, dbt, Spark, or PostgreSQL;
- real multi-node failure injection;
- proof that a metastable failure must exist;
- quantitative claims about production cloud systems.