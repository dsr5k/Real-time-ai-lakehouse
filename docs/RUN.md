# Run the lakehouse on Linux or WSL 2

Use Bash on Linux or Ubuntu in WSL 2. In WSL, enable Docker Desktop integration for your distribution and clone under your Linux home directory. Start Docker Engine or Docker Desktop with Linux containers. The stack uses host ports 9092, 8090 and 9090. Allow several GB for images and dependencies.

Install Git, curl, GNU Make and Docker Compose v2. The fault test also needs uv, Java 21, Python 3.12 and sha1sum on the host. On Ubuntu 24.04 with Docker and uv installed, prepare the checkout with these commands.

```bash
sudo apt-get update
sudo apt-get install -y git curl make openjdk-21-jdk-headless coreutils
docker info >/dev/null
docker compose version
java -version
uv python install 3.12
cd ~
git clone https://github.com/dsr5k/Real-time-ai-lakehouse.git
cd Real-time-ai-lakehouse
```

For an existing checkout, start in its root. Run the following sections in order in the same Bash session. Use a dedicated Docker project for each exercise. Stop other local Kafka services using port 9092 first.

## 1. Start and observe

```bash
export COMPOSE_PROJECT_NAME=ridepractice
unset COMPOSE_FILE BROKER TOPIC LAKE
make stack
stack() { docker compose -f docker-compose.yml -f compose.stack.yml "$@"; }
stack ps
curl -fsS http://127.0.0.1:8090/health
curl -fsS http://127.0.0.1:8090/api/rides
```

The first build downloads images, Python dependencies and JVM connectors. Compose waits up to 720 seconds after startup. Expect Kafka and the API to report healthy, the consumer and Prometheus to run, and the volume initializer to exit successfully. Health returns HTTP 200 with an updated timestamp. A fresh volume starts with 30 requests, six cancellations and 42,000 paise (₹420) across three cities. Each consumer start seeds another batch. Existing volumes keep earlier batches.

Open the [dashboard](http://127.0.0.1:8090). The upper investigation is a fixed replay. Watch the lower operations panel for new data.

```bash
stack exec -T consumer python -m ingestion.producers.rides
```

Expect 30 additional requests and ₹420 more revenue after the next successful publication. The dashboard polls every ten seconds. To see the alert, stop the consumer, wait for RideConsumerStopped to fire on the [alerts page](http://127.0.0.1:9090/alerts), then restart it.

```bash
stack stop consumer
# Wait for the firing state before running the next command.
stack start consumer
```

The rule checks a missing heartbeat or an age over 45 seconds, sustained for 15 seconds. Allow for scrape and evaluation intervals. The API can serve its last snapshot during the outage. The alert clears when heartbeats resume. Check the next published count separately. The automated equivalent is [stack-gate.sh](../scripts/stack-gate.sh).

## 2. Run the isolated fault sequence

Stop the stack first to release 9092. This test restarts its own Kafka broker. Spark and dbt run on the host and use a fresh topic and directory under data/fault-*.

```bash
stack stop
export COMPOSE_PROJECT_NAME=ridefaults
unset COMPOSE_FILE BROKER TOPIC LAKE
make faults && echo 'Fault assertions passed'
fault_dir=$(ls -td data/fault-*/ | head -1)
cat "${fault_dir}metrics.json"
docker compose stop
```

A deliberate SIGKILL after the Silver commit produces exit 137 for the child process. The script checks for a fault-injected marker before restarting Kafka. It resends the same 30 IDs. Spark resumes from its checkpoint, retains 60 Bronze records and merges 30 unique outcomes. The recorded pre-merge Delta version lets the retry find affected Gold buckets. The invalid dbt target writes an expected error to dbt-failure.log in the run directory. The script verifies that metrics.json is absent, then rebuilds with the valid target.

Look for `Verified business measures 1 batches` and the final shell confirmation. The assertions check 30 requests, 60 Bronze rows and 42,000 paise in total. A killed process alone proves nothing about recovery. [Fault script](../scripts/faults.sh)

## Troubleshooting

| Symptom | Action |
|---|---|
| No rule to make target | Run from the directory containing this repository’s Makefile. |
| Docker daemon unreachable | Start Docker and check WSL integration with the same distribution running Bash. |
| Port already allocated | Identify the project with `docker ps`. Stop the conflicting test stack with its original project name. |
| JVM gateway exits or 137 without the marker | Check Java 21, available memory and `docker stats --no-stream`. Inspect the first Spark exception. |
| API unhealthy or stale | Inspect `stack logs --tail=60 consumer kafka api`. Health returns 503 for missing or stale event time. Send a fresh batch and wait for publication. |
| dbt fails during ordinary publication | Correct the first model or test error. Live mode retries downstream work with backoff. Preserve the checkpoint, lake and Kafka volume together. |
| Disk full during image build | Check `df -h` and `docker system df`. Use a larger Linux filesystem or runner. |
