# Delivery and validation record

**Scope** — local single-host demonstration, branch [interview](https://github.com/dsr5k/Real-time-ai-lakehouse/tree/interview). The starting main branch contained e010f88 and 3951fd2. Local history did not contain cb76fac and the GitHub commit endpoint returned HTTP 422 for that abbreviation. The implementation follows the existing scaffold. Main was left unchanged.

## Evidence

The local tests used Linux, Java 21, Python 3.12, Spark 4.0.1, Delta 4.0.0, Kafka 3.9.1, dbt Core 1.10.13, dbt-duckdb 1.9.6 and DuckDB 1.4.1. The commands below identify checks that actually ran. The counts describe synthetic inputs.

| Priority | Check | Observed result |
| --- | --- | --- |
| P0 | Docker Compose with fresh named volume | KRaft broker reached healthy status after adding the volume ownership initializer. Host producer delivered JSON records. |
| P0–P1 | make test | 13 pytest cases passed across schema, malformed input, business rules and deterministic agent evaluation. uv pip check reported compatible packages. |
| P1 | REPLAY=1 make demo with TOPIC=demo and a separate LAKE | Input batch 32. Bronze 32, Silver 30, quarantine 1. Second query using the checkpoint reported zero input. Bronze stayed at 32 and the same prefix still had 30 Silver rows. |
| P1–P2 | LIVE_ONCE=1 make live on seeded topic follow | Processing-time query wrote a Bronze commit. The poller rebuilt downstream tables and published 30 rides. The query stopped after one publication. |
| P2 | dbt build and data_quality.check_demo | Two models and four tests passed. Three cities each had 10 requests and 20% cancellations. Revenue totaled 42,000 paise. Mean completed minutes were 25, 23.75 and 26.25 for Delhi, Mumbai and Pune respectively. |
| P2 | tests.integration.smoke and optional tests/integration/browser.py | HTTP 200 for root, API, health and metrics. Chromium rendered three rows at 1280 and 390 pixels with no document overflow. Narrow screens scroll inside the table. |
| P3 | scripts/airflow-test.sh with Airflow 2.10.5 | A manual DAG test with temporary SQLite metadata completed refresh and HTTP verification. DagRun state was success. |
| P3 | Terraform 1.11.4 init, validate and plan | One local scrape configuration to add, zero changes or destroys. No apply or Prometheus scrape performed. |
| P4 | tests.integration.mcp_check | Real stdio client initialized, listed exactly two tools and called both. A Pydantic settings warning about the optional lifespan field remained. No transport or tool error. |
| P4 | ai.agents.ask and ai/evaluation/test_ask.py | Pune query returned 14,500 paise and 26.25 minutes. The optional model interface used a fake callable in tests. No remote inference or model quality evaluation took place. |

GitHub Actions ran the contract tests and the full replay demo including dbt, HTTP, aggregate reconciliation and MCP. Both [c2cf69c](https://github.com/dsr5k/Real-time-ai-lakehouse/actions/runs/52368953610) and [3373cd9](https://github.com/dsr5k/Real-time-ai-lakehouse/actions/runs/52369416947) passed. Browser, live mode, Terraform and Airflow checks were local only.

## Limitations and next steps

1. **Recovery and scale.** Clean replay was tested. Broker loss, process kills between commits, checkpoint corruption, large backlogs and sustained live operation remain untested. Keep a single writer and avoid concurrent dbt builds sharing a project directory. Add crash tests and incremental Silver and Gold maintenance before scaling.
2. **Deployment.** Only Kafka and its volume initializer are containerized. Airflow has a tested DAG without a deployed scheduler. Terraform covers a local monitoring file. No cloud service, production network, high availability, alerting stack or backup facility was provisioned.
3. **Observability and security.** The service reports snapshot publication time and business counts. There is no upstream freshness alarm, automated incident response, authentication or TLS for local services. Use synthetic records only.
4. **AI.** Local retrieval is lexical and the agent follows deterministic rules. Unsupported questions can match incidental words. The optional HTTPS adapter assumes a compatible chat-completions response. Provider interoperability, citation accuracy and prompt-injection resistance need their own evaluations.

For recovery procedures see the [runbook](runbooks/local.md). For interview framing see the [guide](interview-guide.md).

## Current audit (2026-12-28)

The repository at `b702309` was audited against the master directive. The remote does not advertise `cb76fac` and fetching that abbreviated ref failed; no code was recovered from it. The existing system models final ride outcomes, not the requested versioned lifecycle, reference, and payment events. It lacks event-time watermarks and lifecycle validation; Silver is rebuilt and keeps the first valid record for each ride ID, including conflicting payloads. The dbt layer contains two aggregate models rather than the requested dimensional model. The MCP server exposes two read-only tools; embeddings, governed pipeline triggering, the required tool set and live agent evaluation are not implemented. Airflow, Terraform, security, monitoring, recovery, and scale remain limited as described above. These gaps mean the directive's definition of done is **not met**.

In this audit, `make test` passed 13 tests and `uv pip check` found no incompatibilities. A fresh local single-broker Kafka instance passed `TOPIC=verify-replay .venv/bin/python -m scripts.kafka_verify`: 12 records were read twice from explicit offset ranges, with keys and contracts checked and both partitions observed. This does not test consumer-group rebalancing or multi-broker failover. The verification appends records; run it on an isolated topic. No performance benchmark was performed.

The isolated command `TOPIC=validation-demo LAKE=$PWD/data/validation-demo REPLAY=1 make demo` also completed successfully in this audit. It processed 32 input records into 32 Bronze, 30 Silver and one quarantine record; the checkpoint replay consumed zero records and Bronze stayed at 32. dbt reported six successful nodes, and the business reconciliation, HTTP smoke checks and two existing MCP tool calls completed. The MCP dependency emitted an unresolved `lifespan` forward-reference warning. This validates the existing final-outcome demonstration only, not the full lifecycle architecture or the outstanding acceptance gates.
