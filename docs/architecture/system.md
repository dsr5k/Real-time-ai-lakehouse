# System design

## Scope and ownership

This is a single-machine reference implementation for synthetic ride-booking outcomes. Python 3.12 hosts the producer, PySpark driver, validation workers, dbt CLI, HTTP service and AI tools. Java 21 runs Spark locally with two worker threads. Docker Compose isolates a single Kafka 3.9.1 KRaft node and preserves its logs in a named volume. A one-shot root container sets ownership of the volume mount for Kafka UID 1000. Kafka advertises loopback for host clients. A client inside another container needs a separate advertised listener.

## Execution paths

| Command | Ownership and lifetime |
| --- | --- |
| make demo | Creates a topic if needed, publishes a deterministic batch with new IDs, drains available offsets, rebuilds all views, checks HTTP and MCP and exits. Kafka stays up. |
| make refresh | Drains the current topic without producing. An Airflow DAG schedules this every ten minutes with one active run and one retry. |
| make live | Requests a Spark micro-batch every ten seconds. A five-second poll of local Delta commit filenames triggers downstream builds on change. New commits during a build are picked up on the next poll. |
| make serve | Serves the last published snapshot independently of Kafka, Spark and DuckDB. |

Use one writer per lake and dbt workspace. Live mode and scheduled refresh are mutually exclusive. Live mode is specific to a local Delta log with monotonically numbered JSON commits. Restarting it rebuilds an existing snapshot. A slow refresh coalesces multiple commits. Neither mode guarantees a latency target.

## Storage boundaries

Spark 4.0.1 uses Scala 2.13 JVM connectors and Delta 4.0.0. The Python package provides bindings. scripts/jars.sh downloads the matching JVM artifacts from Maven Central, checks publisher SHA-1 for transfer corruption and reuses local files. A stronger supply-chain policy would verify signed artifacts and pin trusted hashes.

The LAKE directory holds bronze, silver, quarantine and gold Delta tables, a Spark checkpoint, a replaceable Parquet export, rides.duckdb and metrics.json. Delta provides atomic table commits and snapshot reads. Spark reads Gold through Delta before exporting current files. A Parquet wildcard directly over a Delta table could include obsolete files after an overwrite.

dbt builds hourly and city_metrics tables in DuckDB, then checks key uniqueness, required fields and business constraints. Downstream readers see the previous metrics.json until publication. A failure between table commits can leave internal layers at different versions. Rebuild from Bronze before consuming those layers. This design accepts full scans in exchange for simple replay and late-data handling.

## Operational boundaries

The Kafka producer waits for acknowledgements and enables idempotence. Producer retries, Spark batch commits and business-key deduplication address different duplicate sources. No cross-system transaction covers Kafka through HTTP. A broker failure can interrupt all ingestion. No replication, autoscaling, TLS, end-user authentication, distributed locking or automatic retention management is configured.

For production, use replicated brokers, an authenticated schema registry, encrypted storage, service identities and access policies for quarantine. Replace full-table rebuilds with version-aware incremental merges and recompute affected windows. Track consumer lag, freshness, quarantine share, file counts and reconcile source totals. Establish recovery objectives with load and failure tests before committing to an SLA.
