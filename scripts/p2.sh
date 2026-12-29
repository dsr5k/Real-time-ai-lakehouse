#!/bin/bash
set -eu
mkdir -p data
export LAKE=$(mktemp -d "$PWD/data/p2-XXXXXXXX")
export TOPIC=$(basename "$LAKE")
export COVERAGE_FILE="$LAKE/.coverage"
export REPLAY=1
coverage run -m pytest -q
coverage run -m config.registry
coverage run -m scripts.kafka_verify
export TOPIC="$TOPIC-demo"
coverage run -m scripts.demo
dbt build --project-dir transformation/dbt --profiles-dir transformation/dbt
coverage run -m warehouse.publish
coverage run -m tests.integration.smoke
coverage run -m data_quality.check_demo
coverage run -m tests.integration.mcp_check
TOPIC="bench-$TOPIC-load" LAKE="$LAKE/load" ROWS=120 coverage run -m bench.load
coverage combine --keep "$LAKE"
coverage report
