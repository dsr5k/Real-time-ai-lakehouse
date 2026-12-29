#!/bin/bash
set -eu
export LAKE=$(mktemp -d "$PWD/data/fault-XXXXXXXX")
export TOPIC=$(basename "$LAKE")
python -m tests.integration.fault || test "$?" -eq 137
test -f "$LAKE/fault-injected"
docker compose restart kafka
docker compose up -d --wait
python -c 'from ingestion.producers.rides import publish,events; publish(list(events("fault")))'
python -m streaming.spark.pipeline
if dbt build --project-dir transformation/dbt --profiles-dir transformation/dbt --target missing >"$LAKE/dbt-failure.log" 2>&1; then exit 1; fi
grep -q 'missing' "$LAKE/dbt-failure.log"
test ! -e "$LAKE/metrics.json"
make analytics
python -m data_quality.check_demo
python - <<'PY'
from warehouse.publish import snapshot
report=snapshot()
assert report["demand"]==30 and report["pipeline"]["bronze"]==60
assert sum(r["revenue_cents"] for r in report["cities"])==42000
PY
