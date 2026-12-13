# Retry Storm / Overload Recovery Study

A local asynchronous systems experiment studying whether retries amplify
backend work and delay recovery after a temporary service slowdown.

## Current status

Day 1: project setup and experimental data-model design.

## Scope

This project uses a single-process Python asyncio model with multiple workers
and a bounded queue. It is inspired by reliability issues observed in the
Chicago Taxi Data Platform, but it is implemented as an independent research
experiment.