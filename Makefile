.PHONY: help up tools down logs ps bootstrap reset osm-fetch references install sim sim-build sim-local sim-replay nifi-import nifi-export weather-backfill migrate db-seed dwh-load smoke explain test lint format

PYTHON ?= python
ARGS ?=

help: ## List available commands
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "%-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: ## Start required platform services; persistent data stays under .docker-data on D:
	@sh scripts/prepare-data-dir.sh
	@docker compose up -d --wait --wait-timeout 600

tools: ## Start optional Kafka UI
	@sh scripts/prepare-data-dir.sh
	@docker compose --profile tools up -d --wait --wait-timeout 600

down: ## Stop services without deleting data
	@docker compose --profile tools --profile sim down

logs: ## Follow service logs
	@docker compose --profile tools logs -f --tail=100

ps: ## Show service state
	@docker compose --profile tools --profile sim ps

bootstrap: ## Create Kafka topics, MinIO buckets and check PostGIS
	@sh scripts/run-bootstrap.sh

reset: ## Remove containers and D: project data after confirmation
	@set -e; printf "This deletes all local project data on D:. Type 'reset' to continue: "; read -r answer; test "$$answer" = "reset" || { echo "Cancelled."; exit 1; }; docker compose --profile tools --profile sim down; sh scripts/reset-data.sh

osm-fetch: ## Fetch a bounded OSM snapshot for Lomé (requires network)
	@python scripts/fetch_osm.py

references: ## Rebuild CSV reference data offline from the committed OSM snapshot
	@python scripts/build_references.py

install: ## Install the simulator and dev tools into the active Python environment
	@$(PYTHON) -m pip install -e ".[dev]"

sim-build: ## Build the simulator image
	@docker compose --profile sim build simulator

sim: ## Run the simulator in Docker (ARGS="--duration 10m --force-rain")
	@docker compose --profile sim run --rm simulator $(ARGS)

sim-replay: ## Replay the real 2026-11-16 Lomé weather fixture (rainy afternoon)
	@docker compose --profile sim run --rm simulator --mode replay \
		--start-at 2026-11-16T06:00:00Z --weather-source fixture \
		--duration 60m --speed 120 $(ARGS)

sim-local: ## Run the simulator with the local Python (ARGS="--sink stdout")
	@$(PYTHON) -m simulator $(ARGS)

nifi-import: ## (Re)build and start the NiFi ingestion flows (idempotent)
	@PYTHON=$(PYTHON) sh scripts/nifi_import.sh

nifi-export: ## Export the running NiFi flow to nifi/flows/lome-smart-traffic.json
	@PYTHON=$(PYTHON) sh scripts/nifi_export.sh

weather-backfill: ## Load real Open-Meteo archive (ARGS="--start 2026-11-16 --output kafka")
	@$(PYTHON) scripts/backfill_weather.py $(ARGS)

migrate: ## Apply warehouse migrations, KPI views and reference dimensions (idempotent)
	@$(PYTHON) scripts/migrate.py $(ARGS)

db-seed: ## Load the deterministic demo dataset used to validate the views
	@$(PYTHON) scripts/seed_demo.py $(ARGS)

dwh-load: ## Load staging → dwh now (ARGS="--lookback '12 hours'"); idempotent
	@$(PYTHON) scripts/dwh_load.py $(ARGS)

smoke: ## End-to-end phase 6 check: simulator → Kafka → NiFi → MinIO/PostGIS
	@$(PYTHON) scripts/smoke_test.py $(ARGS)

explain: ## Print KPI query plans and check that the time index is used
	@$(PYTHON) scripts/explain_kpis.py --assert-index

test: ## Run unit and integration tests with pytest
	@$(PYTHON) -m pytest

lint: ## Check lint and formatting with ruff
	@$(PYTHON) -m ruff check .
	@$(PYTHON) -m ruff format --check .

format: ## Apply formatting and safe lint fixes
	@$(PYTHON) -m ruff format .
	@$(PYTHON) -m ruff check --fix .
