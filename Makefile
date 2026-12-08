.PHONY: setup collect dbt-run dbt-test dashboard dagster-dev demo test lint format serve

setup:
	uv sync --frozen

collect:
	uv run ridequeues collect

dbt-run:
	uv run ridequeues build

dbt-test:
	uv run ridequeues test

dashboard:
	uv run streamlit run app.py

dagster-dev:
	uv run dagster dev -m ridequeues.orchestration.definitions

demo:
	uv run ridequeues demo

serve:
	uv run python -m ridequeues.service

test:
	uv run pytest

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy

format:
	uv run ruff check --fix .
	uv run ruff format .
