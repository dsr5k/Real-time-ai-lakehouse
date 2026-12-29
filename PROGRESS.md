# Progress

## P0 — Correctness passed
- Branch `phase/p0-correctness`. Ran `.venv/bin/python -m pytest -q tests/unit` while working and `make p0-gate` once on the finished changes. The gate exited 0.
- Kafka topic and lake `p0-6p8vSTUB`. Spark ANSI was enabled. Bronze kept all 10 records. Quarantine kept all seven invalid rows with the expected reasons. Silver kept both valid IDs once despite a duplicate.
- Gold contained one Delhi cancellation and one Mumbai completion with 1,050 minor units of revenue. dbt passed both models and all four checks. HTTP smoke passed with a fresh snapshot. The 18 regression cases included stale, missing and future event times returning 503 even when publication time was current.
- Added a repeatable gate that creates its own topic and lake directory. Existing data was retained. CI for this branch was NOT RUN.
- Next session starts P1. Its incremental equivalence gate and all later gates were NOT RUN.
