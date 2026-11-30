# Shortcuts for the local lakehouse. Every target is a plain docker compose command (see README).
COMPOSE = docker compose
DAGSTER = $(COMPOSE) exec dagster-daemon
TEST_IMAGE = $(COMPOSE) run --rm --no-deps -T

.PHONY: up run run-demo run-month test lint down clean logs

up:            ## Build and start the whole stack
	$(COMPOSE) up -d --build

run:           ## Run the pipeline on every month (one run: bronze -> silver -> gold + checks)
	$(DAGSTER) python -m taxi_pipeline.launch

run-demo:      ## Same, capped at 100k rows per month (~3 min)
	$(DAGSTER) python -m taxi_pipeline.launch --demo

run-month:     ## Re-process a single month: make run-month MONTH=2023-02
	$(DAGSTER) python -m taxi_pipeline.launch $(MONTH)

test:          ## Unit tests of the pipeline and of the API
	$(TEST_IMAGE) dagster-webserver pytest
	$(TEST_IMAGE) api pytest

lint:          ## Ruff lint + format check
	$(TEST_IMAGE) dagster-webserver sh -c "ruff check . && ruff format --check ."
	$(TEST_IMAGE) api sh -c "ruff check . && ruff format --check ."

logs:          ## Follow the daemon logs (where the Spark runs execute)
	$(COMPOSE) logs -f dagster-daemon

down:          ## Stop the stack (data is kept)
	$(COMPOSE) down

clean:         ## Stop the stack and delete every volume (datalake included)
	$(COMPOSE) down -v
