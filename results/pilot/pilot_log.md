
## Day 8 · 20261219_151143_914818

- Rates 48 and 68/s, duration 10s, max_pending 100
- Slowdown off or [3, 4)s at 0.15s per attempt
- No retry vs one retry on timeout or 503, using sleep(0)
- ExperimentConfig(worker_count=4, queue_capacity=16, service_time_seconds=0.05, attempt_timeout_seconds=0.5, request_deadline_budget_seconds=1.0)
