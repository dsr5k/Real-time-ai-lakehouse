#!/bin/bash
set -eu
export COMPOSE_FILE=docker-compose.yml:compose.stack.yml
docker compose up --build -d --wait --wait-timeout 720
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
subprocess.run(["docker","compose","stop","consumer"],check=True)
try:
    wait_for(True)
finally:
    subprocess.run(["docker","compose","start","consumer"],check=True)
wait_for(False)
PY
