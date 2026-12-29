#!/bin/bash
set -eu
export COMPOSE_FILE=docker-compose.yml:compose.stack.yml
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-ridesdemo}"
make stack
curl -fsS http://localhost:8090/health >/dev/null
python - <<'PY'
import json, time, urllib.request
def alert():
    response=json.load(urllib.request.urlopen("http://localhost:9090/api/v1/alerts"))
    return any(row["labels"]["alertname"]=="RideConsumerStopped" and row["state"]=="firing" for row in response["data"]["alerts"])
def wait_for(expected):
    for _ in range(48):
        if alert()==expected:
            return
        time.sleep(5)
    raise AssertionError("Alert transition missing")
import subprocess
wait_for(False)

def snapshot():
    return json.load(urllib.request.urlopen("http://localhost:8090/api/rides", timeout=5))

before = snapshot()
start = time.monotonic()
subprocess.run(["docker", "compose", "exec", "-T", "consumer", "python", "-m", "ingestion.producers.rides"], check=True)
while time.monotonic() - start < 240:
    after = snapshot()
    if after["demand"] == before["demand"] + 30:
        def fare(report):
            return sum(city["revenue_cents"] for city in report["cities"])
        assert fare(after) - fare(before) == 42000
        print("Additional batch published in seconds", time.monotonic() - start, flush=True)
        break
    time.sleep(2)
else:
    raise AssertionError("No second live publication within 240 seconds")
subprocess.run(["docker","compose","stop","consumer"],check=True)
try:
    wait_for(True)
finally:
    subprocess.run(["docker","compose","start","consumer"],check=True)
wait_for(False)
PY
