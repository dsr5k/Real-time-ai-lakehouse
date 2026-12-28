# Local operations

## Startup and recovery

1. Use the checkout root. Run `make start` to prepare the host and broker. Check `docker compose -p ridesdemo ps` and `docker compose -p ridesdemo logs --tail=60 kafka`. An exited volume-init with code zero is expected. A healthy broker answers a topic listing.
2. Use `make demo` to seed the topic. A live query requires an existing topic. Keep the broker volume, topic, Bronze and checkpoint together. Do not repoint a checkpoint at a different topic. To rehearse without touching existing state, choose a new pair such as `export TOPIC=rehearsal LAKE="$PWD/data/rehearsal"` and use it across processes.
3. For repeated ingestion, run `make live` and keep `make serve` in a separate process. Stop live mode before using the scheduled DAG, demo or refresh. Use Ctrl+C for foreground processes and `docker compose -p ridesdemo stop` for the broker.
4. After a failed batch, preserve logs, fix the cause and run `make refresh`. The Delta stream resumes using its checkpoint. Later stages recompute from Bronze even with zero new offsets. If only dbt failed and export completed, use `make analytics`. Check dbt logs and target/run_results.json under transformation/dbt. A failed build should leave the previous public snapshot in place.
5. If Kafka retention passed a needed offset, stop the writer and investigate the missing range. Restore from an upstream archive into a new topic and rebuild in a separate directory. Compare counts before switching readers. This demo has no automatic backup. Never erase checkpoints or disable offset-loss detection to silence an error.

## Monitoring

Spark logs input counts for bounded queries. The producer logs the delivery count. Compare incoming rows, distinct valid IDs, invalids and valid repeats. Investigate a surge in bad events by grouping the quarantine Delta table by reason in Spark. Treat raw records as sensitive. Fix the producer and reissue corrected records under a reviewed identity policy.

HTTP health reports snapshot availability and its publication time. It does not probe Kafka. Use the Prometheus expression `time() - ride_snapshot_timestamp_seconds` to find old snapshots. A successful empty refresh can update publication time, so monitor upstream event time separately. Choose an alert threshold above the schedule plus observed processing time.

Terraform 1.11.4 can generate a local Prometheus scrape configuration. From infrastructure/terraform run `terraform init`, `terraform validate` and `terraform plan`. Applying creates observability/prometheus.yml for a Prometheus process on the same host. Review the plan first. There is no managed cloud resource or bundled Prometheus server.

## Optional Airflow

Use Python 3.12 and a separate environment. The DAG expects a shared host checkout and running seeded broker. From the root, with other writers stopped, these commands create a temporary SQLite metadata database and run a DAG test.

```bash
uv venv --python 3.12 /tmp/rides-air
uv pip install --python /tmp/rides-air/bin/python apache-airflow==2.10.5 \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
PATH=/tmp/rides-air/bin:$PATH bash scripts/airflow-test.sh
```

For an existing installation point its DAG folder at orchestration/airflow, export RIDES_HOME to the absolute checkout path for the worker and give it the same TOPIC and LAKE settings. Only schedule the DAG after the first successful seed. Task retries rerun the refresh without publishing new events.

## Tools and security

Use `.venv/bin/python -m ai.mcp.server` as the command and arguments for a trusted stdio client with the checkout as its working directory. Run `.venv/bin/python -m tests.integration.mcp_check` to check discovery and calls. Optional browser testing uses a separate Python environment with Playwright and system Chromium via `python tests/integration/browser.py` while serving the default demo.

Keep the services on loopback. Avoid forwarding them to public networks. Use process-scoped credentials for external chat and check the endpoint before sending data. Never put credentials in Terraform state, committed profiles or logs. Generated data, local dependencies and secrets are excluded by Git patterns. Inspect staged changes before sharing.
