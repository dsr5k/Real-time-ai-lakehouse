# Progress

## P0 — Correctness passed
- Branch `phase/p0-correctness`. Ran `.venv/bin/python -m pytest -q tests/unit` while working and `make p0-gate` once on the finished changes. The gate exited 0.
- Kafka topic and lake `p0-6p8vSTUB`. Spark ANSI was enabled. Bronze kept all 10 records. Quarantine kept all seven invalid rows with the expected reasons. Silver kept both valid IDs once despite a duplicate.
- Gold contained one Delhi cancellation and one Mumbai completion with 1,050 minor units of revenue. dbt passed both models and all four checks. HTTP smoke passed with a fresh snapshot. The 18 regression cases included stale, missing and future event times returning 503 even when publication time was current.
- Added a repeatable gate that creates its own topic and lake directory. Existing data was retained. CI for this branch was NOT RUN.
- Next session starts P1. Its incremental equivalence gate and all later gates were NOT RUN.

P0 CI passed [52480486187](https://github.com/dsr5k/Real-time-ai-lakehouse/actions/runs/52480486187).
## P1 — Equivalence passed
`make p1-gate` passed on p1-arLxf5SF with 18 regression tests. Three batches, 10 records, one quarantine, two unique rides. Full Bronze replay matched incremental Silver and Gold including the emptied Delhi bucket. Mumbai 1050 minor units, Pune zero. Native P0 integration passed separately. Kafka offset check replayed 12 messages. Maintenance and corrected quarantine CLI NOT RUN. Next P2.
