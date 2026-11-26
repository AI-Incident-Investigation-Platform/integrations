.PHONY: help check lint-fix test test-integration test-all migrate upgrade run

UV_RUN := uv run --locked
LOCAL_ENV := $(if $(wildcard .env),--env-file .env)

help:
	@echo "check, lint-fix, test, test-integration, test-all, migrate, upgrade, run"

check:
	$(UV_RUN) ruff format --check src tests
	$(UV_RUN) ruff check src tests
	$(UV_RUN) mypy src tests

lint-fix:
	$(UV_RUN) ruff format src tests
	$(UV_RUN) ruff check --fix src tests

test:
	$(UV_RUN) pytest tests/unit

test-integration:
	$(UV_RUN) pytest tests/integration

test-all:
	$(UV_RUN) pytest tests

migrate:
	$(UV_RUN) $(LOCAL_ENV) alembic revision --autogenerate -m "$(MSG)"

upgrade:
	$(UV_RUN) $(LOCAL_ENV) alembic upgrade head

run:
	$(UV_RUN) $(LOCAL_ENV) python -m src
