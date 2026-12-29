export LAKE ?= $(CURDIR)/data
export PYTHONPATH := $(CURDIR)
export PATH := $(CURDIR)/.venv/bin:$(PATH)
export SPARK_LOCAL_IP := 127.0.0.1
export DBT_SEND_ANONYMOUS_USAGE_STATS := false
export COMPOSE_PROJECT_NAME ?= ridesdemo
.PHONY: setup start demo refresh analytics serve test
setup:
	test -d .venv || uv venv --python 3.12
	uv pip install -r requirements.lock
	uv pip check
	bash scripts/jars.sh
start: setup
	docker compose up -d --wait
demo: start
	python -m scripts.demo
	$(MAKE) analytics
	python -m tests.integration.smoke
	python -m data_quality.check_demo
	python -m tests.integration.mcp_check
refresh:
	python -m streaming.spark.pipeline
	$(MAKE) analytics
analytics:
	dbt build --project-dir transformation/dbt --profiles-dir transformation/dbt
	python -m warehouse.publish
serve:
	python -m serving.api.server
test: setup
	python -m pytest -q
.PHONY: live
live: start
	python -m streaming.spark.live

.PHONY: incident
incident: start
	TOPIC=incident-$(CASE) python -m scripts.incident
	TOPIC=incident-$(CASE) LAKE=$(CURDIR)/data/incident-$(CASE) $(MAKE) refresh
	LAKE=$(CURDIR)/data/incident-$(CASE) python -m scripts.case_report
CASE := $(shell date +%s)

.PHONY: p0-gate
p0-gate: start
	mkdir -p "$(CURDIR)/data"
	python -m pytest -q
	@set -eu; \
		export LAKE=$$(mktemp -d "$(CURDIR)/data/p0-XXXXXXXX"); \
		export TOPIC=$$(basename "$$LAKE"); \
		python -m tests.integration.p0; \
		$(MAKE) analytics; \
		python -m tests.integration.smoke

.PHONY: p1-gate
p1-gate: start
	python -m config.registry
	python -m pytest -q
	mkdir -p data
	@set -eu; export LAKE=$$(mktemp -d "$(CURDIR)/data/p1-XXXXXXXX"); \
	export TOPIC=$$(basename "$$LAKE"); python -m tests.integration.p1

.PHONY: types
types:
	mypy --strict ai config data_quality ingestion orchestration scripts serving streaming warehouse bench

.PHONY: faults
faults: start
	mkdir -p data
	bash scripts/faults.sh

.PHONY: p2-gate
p2-gate: start
	ruff check
	$(MAKE) types
	bash scripts/p2.sh

.PHONY: stack
stack:
	docker compose -f docker-compose.yml -f compose.stack.yml up --build -d --wait --wait-timeout 720
