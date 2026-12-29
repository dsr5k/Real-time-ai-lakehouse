# Ride operations lakehouse

Can a city’s cancellation spike survive deduplication and rejection of bad records? A synthetic replay sends 3,640 Kafka records. Removing 30 duplicates and 10 invalid records leaves 3,600 rides. Mumbai records 120 cancellations over the final 200 bookings, 80 above its earlier 20% baseline. The city comparison shows where to investigate. Identifying a cause requires more data. [Scenario](scripts/incident.py) · [Checks](scripts/case_report.py) · [Dashboard](serving/dashboards/template.html)

![Mumbai cancellation rates by hour with the replay evidence expanded](docs/incident.png)

[Linux and WSL setup](docs/RUN.md) · [75-second demo](docs/DEMO.md) · [Interview questions](docs/INTERVIEW.md) · [Résumé bullets and reproduction checks](docs/RESUME.md)

## Run on a clean Linux checkout

With Docker Compose v2 and GNU Make, set `export COMPOSE_PROJECT_NAME=ridepractice` in Bash, then run `make stack` from the checkout root. The build downloads the Python environment and Spark connectors. Wait for API health, then open [the dashboard](http://127.0.0.1:8090) and [Prometheus](http://127.0.0.1:9090). The upper chart replays the embedded incident. The lower panel shows the running stack’s published snapshot. Each consumer start seeds 30 synthetic rides. [Build](Dockerfile) · [Compose](compose.stack.yml) · [Clean runner and alert test](https://github.com/dsr5k/Real-time-ai-lakehouse/actions/runs/52483163392)

Send another batch with `docker compose -f docker-compose.yml -f compose.stack.yml exec consumer python -m ingestion.producers.rides`. Observe the next publication on the dashboard. Stop services with `docker compose -f docker-compose.yml -f compose.stack.yml stop`. [Producer](ingestion/producers/rides.py) · [Runbook](docs/runbooks/local.md)

## Data flow

```mermaid
flowchart LR
    Producer --> Kafka --> Bronze[Delta Bronze]
    Bronze --> Validation
    Validation --> Quarantine
    Validation --> Windows[Lifecycle windows]
    Validation --> Silver[Versioned Silver]
    Silver --> Gold[City and hour]
    Gold --> Export[Parquet snapshot] --> dbt --> DuckDB
    DuckDB --> JSON --> API --> Dashboard
    Prometheus --> API
```

[Streaming](streaming/spark/pipeline.py) · [Delta merges and windows](streaming/spark/incremental.py) · [Warehouse](warehouse/publish.py) · [API](serving/api/server.py) · [Metrics](observability/scrape.yml)

## What I tested

The [main CI run for 0386f2a](https://github.com/dsr5k/Real-time-ai-lakehouse/actions/runs/52492660553) passed the Compose stack, recovery and scan jobs. It ran 22 pytest cases with 533 of 648 statements covered across the coverage suite. A second 30-ride batch appeared in the API after 18.70 seconds in that run. This measures one warm publication. The million-event benchmark below measures a backlog drained into one shared snapshot.

| Observation | Evidence |
|---|---|
| The duplicate, late, corrected and replayed sequence matched a full rebuild. | [Equivalence gate](tests/integration/p1.py) · [Results](PROGRESS.md) |
| A driver kill, broker restart and replay recovered 30 unique rides and ₹420 from 60 inputs. A failed dbt target blocked publication. | [Fault sequence](scripts/faults.sh) · [CI](https://github.com/dsr5k/Real-time-ai-lakehouse/actions/runs/52483034376) |
| One million events took 669.29 seconds at the default cap. Throughput was 1,494.13 rows/s with p95 of 668.70 seconds for a shared publication. | [Hardware, both runs and method](bench/RESULTS.md) |
| Consumer stop and recovery triggered and cleared a Prometheus alert. | [Test](scripts/stack-gate.sh) · [Rules](observability/alerts.yml) |

Spark processes Kafka micro-batches and merges affected buckets. Reconciliation and export still scan full history. The single broker, local storage and single writer limit availability. Health returns 503 once accepted events age past 15 minutes. AWS is **NOT VERIFIED**. [Trade-offs](DECISIONS.md) · [Health test](tests/unit/test_health.py) · [Phase records](PROGRESS.md)
