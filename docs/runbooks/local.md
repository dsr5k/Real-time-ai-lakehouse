# Operations

Use the Compose command in the README for a clean demonstration. Port 9092 must be free. For host development use Java 21, Python 3.12, uv, Bash, make and Docker Compose. Run `make start`, then `uv pip install -r requirements-dev.txt`. Use an isolated TOPIC and absolute LAKE pair for each test. Run `make demo` on an empty pair, then `make serve` on port 8080. Use either `make live` or `make refresh` with the same pair. Keep a single writer.

Run `make p0-gate`, `make p1-gate`, `make p2-gate` sequentially. The separate `make faults` test restarts the project broker. Run it on a dedicated test stack. The CI stack gate stops and restarts the consumer. Monitor ride_consumer_lag, ride_consumer_batch_seconds, ride_reject_ratio and time() - ride_latest_event_seconds. Investigate HTTP 503 by comparing the last accepted event and the publication time. Stale snapshots remain readable through /api/rides.

Preserve broker logs, checkpoints, before-version markers and Delta history together. Resolve the original error and retry the writer. If an offset is unavailable, restore the affected history to a separate lake and compare before switching readers. For compaction use `.venv/bin/python -m streaming.spark.maintenance` while ingestion is stopped. This optimizes files and previews vacuum candidates. Actual vacuum requires separate authorization and enough retained history for recovery.

The stack uses plaintext loopback services and synthetic data. The Airflow worker requires RIDES_HOME and a shared host checkout. Its DAG is optional and runs outside Compose. The Terraform module generates an optional local file. AWS has no verified deployment.
