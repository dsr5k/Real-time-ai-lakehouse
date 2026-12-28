# Real-time AI lakehouse for ride bookings

A local ride analytics pipeline with a real Kafka broker, Spark Structured Streaming, Delta Lake, dbt and DuckDB. A single command publishes synthetic bookings and checks the results through HTTP and Model Context Protocol (MCP). No API key or cloud account is required.

## Can you tell a cancellation spike from duplicate data?

Open the dashboard and switch between Mumbai, Delhi and Pune. The incident panel replays a verified synthetic dataset. The operations panel below reads the current API independently.

![Interactive investigation showing the Mumbai cancellation spike](docs/incident.png)

Mumbai recorded 120 cancellations in 200 bookings over the final two hours. At its earlier 20% rate, we would expect 40. Both comparison cities stayed at 20%. The evidence supports investigating Mumbai first. Determining why requires additional signals such as pickup delays or driver availability.

Expand **Trace the evidence** to reconcile 3,640 incoming records with 3,600 unique rides. Run `make incident` to regenerate the example in a fresh Kafka topic and lake directory. This updates the embedded case in serving/dashboards/index.html from template.html after checking every hourly bucket. The 20 percentage point alert threshold is an illustrative rule. The replay represents twelve hours of event time sent in a single batch.

## Quick start

Use Linux with Docker Engine and Compose v2, uv, Java 21, GNU Make, Bash, curl and sha1sum. Allow network access to Docker Hub, PyPI and Maven Central on first run. The tested host has two CPU cores and an 8 GiB memory limit. Leave several GiB free for the Spark build and package caches. Run from the checkout on branch **main**.

```bash
make demo
```

This creates a Python 3.12 environment, checks locked dependencies, starts Kafka on localhost port 9092 and waits for health. The producer sends 30 unique rides, one repeated ride and one invalid record. Spark drains Kafka and checks 32 Bronze, 30 Silver and one quarantine record for this batch. dbt builds and tests two tables. The demo checks aggregate values, starts a temporary HTTP server, verifies its responses, and calls both MCP tools. Kafka stays running. For a replay check use `REPLAY=1 make demo` with other producers idle.

| Fresh demo | Requests | Cancelled | Fares | Mean completed minutes |
| --- | ---: | ---: | ---: | ---: |
| Delhi | 10 | 2 | ₹140 | 25 |
| Mumbai | 10 | 2 | ₹135 | 23.75 |
| Pune | 10 | 2 | ₹145 | 26.25 |

Reruns append new ride IDs and retain history. Counts and fares grow by one batch. The demo assumes only standard synthetic batches on the topic. For an isolated rehearsal export both a new TOPIC and a new absolute LAKE directory before running. Keep that pair for serving.

```bash
make serve
```

Open [the dashboard](http://127.0.0.1:8080/). The same service exposes [/api/rides](http://127.0.0.1:8080/api/rides), [/health](http://127.0.0.1:8080/health) and [/metrics](http://127.0.0.1:8080/metrics). For a local evidence-backed answer in another shell run `.venv/bin/python -m ai.agents.ask "Delhi revenue and duration"`.

## Architecture

```text
Synthetic final outcomes → Kafka (KRaft) → Spark Structured Streaming
                                            ↓ checkpointed append
                                       Delta Bronze
                                            ├─ invalid → Delta quarantine
                                            ↓ validated, deduplicated
                                       Delta Silver → Delta Gold (city/hour)
                                                           ↓ Parquet snapshot
                                      dbt → DuckDB → validated metrics.json
                                                        ├─ HTTP → dashboard
Architecture docs → retrieval ──────────────────────────┴─ agent / MCP
```

Only Kafka and its volume initializer run in Compose. Spark, dbt and serving run on the host. For ongoing ingestion start `make live` after the demo and publish another batch with `.venv/bin/python -m ingestion.producers.rides`. For scheduled drains use Airflow or `make refresh`. Run only one writer at a time. Full downstream rebuilds favor clarity and recovery on small datasets. This is an interview demo with no production latency or availability guarantee.

## Further reading

- [Interview walkthrough](docs/interview-guide.md) and [verified status](docs/project-status.md)
- [System design](docs/architecture/system.md), [event lifecycle](docs/architecture/data-flow.md) and [AI design](docs/architecture/ai-architecture.md)
- [Operations, recovery and optional tooling](docs/runbooks/local.md)

Run `make kafka-verify` with other producers idle to publish 12 records, independently consume the new offset ranges twice, and verify keys, contracts, counts and replay. This appends records to the configured topic; use a separate `TOPIC` and `LAKE` for isolation. It uses explicit partition assignment, not a consumer-group rebalance test.

Run `make test` for contract and agent tests. Stop the broker without removing its volume with `docker compose -p ridesdemo stop`.
