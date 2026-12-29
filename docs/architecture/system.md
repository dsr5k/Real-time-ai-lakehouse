# Execution boundaries

One writer owns each lake. Kafka ingestion, Silver and Gold writes and lifecycle windows have separate commit boundaries. A second checkpoint drives foreachBatch from Bronze. Silver and Gold use Delta MERGE. The live runner retries downstream failures with bounded backoff while ingestion continues. The scheduled Airflow path uses a bounded drain.

The publisher rebuilds a Parquet snapshot of active Gold files, runs dbt against DuckDB, then atomically replaces metrics.json after tests. Publication is separate from internal table commits. Reconcile from the checkpoint before trusting a partial build. The comparison reads historical Bronze and can retry if a new commit races the refresh.
