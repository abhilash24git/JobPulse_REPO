# Schema name as deployed. Development mode prefixes it, e.g. dev_<you>_jobpulse:
# check Catalog Explorer after the first `make deploy` and override with SCHEMA=...
CATALOG ?= workspace
SCHEMA  ?= jobpulse

.PHONY: install test lint kafka-up kafka-down produce produce-file upload deploy run

install:
	uv sync

test:
	uv run pytest -q

lint:
	uv run ruff check .

kafka-up:
	docker compose up -d

kafka-down:
	docker compose down

produce:
	uv run jobpulse-produce --sink kafka --once

produce-file:
	uv run jobpulse-produce --sink file --once

upload:
	databricks fs cp -r data/landing/jobs dbfs:/Volumes/$(CATALOG)/$(SCHEMA)/landing/jobs --overwrite

deploy:
	databricks bundle deploy

run:
	databricks bundle run jobpulse_pipeline
