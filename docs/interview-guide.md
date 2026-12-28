# Interview walkthrough

## Start with the incident

Open the dashboard on Mumbai. Ask the interviewer whether repeated events could explain the apparent spike. Expand the evidence and reconcile the raw and unique counts. Compare the two other cities over the same hours. Explain that a 40 percentage point increase across 200 requests corresponds to 80 excess cancellations relative to baseline. It does not establish lost revenue or causality.

The case uses a deterministic threshold and a fixed synthetic replay. Kafka and Spark processed the events, then dbt produced the hourly inputs. The browser computes the comparison. The separate AI assistant answers all-time snapshot questions. A next step is to expose the same hourly evidence through a scoped read-only tool.

## The first ninety seconds

“I built a ride-booking pipeline to answer three questions. How many requests did each city receive, how much did completed trips earn, and what fraction cancelled? The contract records one final outcome per booking. Kafka buffers those outcomes. Spark persists the original payload and source position in Delta, isolates invalid records, and chooses one valid record per ride. I aggregate by city and UTC hour, then use dbt and DuckDB to build tested city metrics. Both the dashboard and the assistant read the same published snapshot. I can demonstrate a duplicate, a bad fare and a checkpoint restart in one run.”

Follow with the key compromise. Streaming ingestion can keep running, while Silver, Gold and warehouse publication rebuild snapshots. Work per refresh grows with history. This makes replay easy to reason about for a small dataset. The first scaling change would be incremental maintenance.

## Demonstrate it in five minutes

1. Begin with an already populated dashboard so dependency downloads cannot consume the interview. Point to Delhi and explain the denominator. Ten bookings include two cancellations. Two hundred minutes across eight completed trips gives 25 minutes.
2. Show config/ride.json and scripts/demo.py. Predict the effect of an extra valid duplicate and a cancellation with a negative fare. Run `REPLAY=1 make demo` with other writers stopped. Explain that the new UUID prefix differentiates a new demo from a replay of old offsets.
3. While it runs, open streaming/spark/pipeline.py. Trace the append checkpoint, validation rule, row-number tie breaker and aggregation. Show how the stream and batch layers meet at Bronze.
4. Show transformation/dbt/models/city_metrics.sql. Recompute the fresh batch totals by hand. Thirty bookings include six cancellations. ₹420 divided by 24 completed rides gives ₹17.50 per completed trip. Mean duration is 600 / 24 = 25 minutes. The cancellation rate is 6 / 30 = 20%.
5. Show the verification output and dashboard. The new batch adds 30 bookings. Replay adds zero. Ask `.venv/bin/python -m ai.agents.ask "Pune revenue and duration"`. Point to the selected fields, snapshot timestamp and source paragraphs. Explain that external generation is disabled by default.

## Questions to rehearse

**What does demand measure?** Final outcomes proxy for submitted bookings. Pending requests and searches are absent. Revenue is gross synthetic fare. Discounts, fees, taxes, refunds and driver payouts are outside this contract. Booking-time demand would require a request timestamp or a separate request event.

**Why a schema and why minor units?** JSON is easy to inspect. Draft 2020-12 plus explicit timestamp format checking rejects unknown fields and inconsistent cancellations. Integer paise avoid binary rounding for sums. A strict reader will quarantine new optional fields until updated. In a shared environment version schemas, check compatibility in CI and deploy tolerant readers first.

**Why Kafka?** It decouples the producer from consumer downtime and supports replay within retention. KRaft manages broker metadata without ZooKeeper. Two partitions allow two parallel reads. The ride key usually keeps a booking together. Ordering is local to a partition. Increasing partition count can remap a key. A single broker has no failover.

**Is it exactly once?** Describe each boundary. Kafka producer idempotence handles retries within its session. Spark stores source progress in a checkpoint. The Delta streaming sink identifies committed batches for that stream. A producer restart can publish the same business outcome again at a new offset. Silver deduplicates by ID. No transaction spans all tables, dbt and HTTP. The replay test covers a clean restart, not every crash window.

**What happens after a crash?** Before Bronze commit, expect Spark to retry unfinished offsets. After Bronze but before Gold, rebuild downstream state from the committed Bronze snapshot. During a dbt failure, public readers retain the previous JSON. Preserve the checkpoint with its sink and ensure broker retention covers downtime. Practice a fault injection exercise before claiming disaster recovery.

**Why use Delta with Parquet?** Parquet provides columnar files. The Delta transaction log defines which files belong to a committed snapshot and enables concurrent readers and history subject to retention. Exporting Gold through a Delta reader avoids counting stale files. The export costs an extra copy. A warehouse with native Delta support could remove that bridge.

**Why no watermark?** Full-history deduplication uses batch windows without streaming state. A late valid ride updates its original UTC hour on the next rebuild. At scale, choose an event-time horizon from observed delays, evict streaming state with watermarks, persist stable business keys and reconcile events beyond that horizon. Thousands of tiny files also need compaction and retention policies.

**How would corrections work?** The current earliest-record policy ignores later valid corrections. Introduce a monotonically increasing version per ride and use conditional Delta MERGE. Recompute both old and new city-hour buckets if a correction moves the booking. Track deletes and verify source-to-target totals.

**Why dbt on DuckDB?** dbt makes model dependencies, SQL and tests inspectable. DuckDB is embedded and inexpensive for analytical scans. A single writer publishes JSON to avoid contention with HTTP readers. More concurrent writers or independent teams could justify a managed warehouse. Partition pruning and incremental models would then matter more.

**Why sum minutes before dividing?** Averaging city or hourly averages weights small groups too heavily. Carry additive totals and divide by total completed trips. A zero denominator yields null. Report cancellations over all requests. A cancelled ride contributes zero fare and zero minutes.

**Why Airflow when Spark streams?** Airflow owns bounded refresh scheduling, dependencies, retries and verification. Spark owns offsets and record processing. Running the live writer and scheduled writer together would risk checkpoint and overwrite conflicts. Pick one. Avoid starting a DAG per event.

**How do you know it is healthy?** Compose checks broker metadata. Spark reports batch sizes. dbt enforces mart constraints. Smoke tests compare HTTP output with the published file. Prometheus can scrape publication time and counts. A healthy HTTP process may still serve stale data. Add upstream freshness, lag, reject rate and business reconciliation before alerting on service objectives.

**Why Compose, Terraform and GitHub Actions?** Compose runs the stateful dependency consistently. uv locks Python dependencies separately from the JVM artifacts. Terraform manages only an optional host scrape file, so the plan is reviewable offline after provider installation. GitHub Actions starts on a clean runner and exercises a real broker, Spark and replay. Local validation also caught an MCP import mismatch that package metadata checks missed.

**Where is the AI?** A deterministic agent chooses approved fields, retrieves project paragraphs and passes evidence to an optional model. RAG means conditioning generation on retrieved context. Keyword search has low operational cost and weak semantic recall. Evaluate synonym-heavy queries before adopting embeddings. MCP standardizes tool discovery and calls. A model is unnecessary for arithmetic or database access.

**How would you reduce hallucination and leakage?** Require a fact source, show cited fields and timestamps, abstain outside scope and validate generated numbers against the source. The current draft still needs human review. Restrict tools to aggregate views and fixed files, isolate credentials, treat retrieved text as untrusted input and test prompt injection. The demo uses synthetic data, plaintext loopback and no tenant isolation.

## If a demonstration fails

Show the saved test evidence in project-status.md. Distinguish the last successful snapshot from the failing run. Inspect broker health, the Spark exception and dbt test output in that order. Explain the recovery boundary before attempting a retry. Do not clear state to manufacture a clean result.
