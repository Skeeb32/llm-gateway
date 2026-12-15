SHELL := /bin/sh
RUN = docker compose exec -T gateway sh -ec 'export GATEWAY_SECRET=$$(cat /run/keys/secret); export GW_ADMIN=$$(python -m llm_gateway.cli admin) GW_METRICS=$$(python -m llm_gateway.cli metrics);
.PHONY: up smoke demo key load check test-integration test-e2e down
up:
	docker compose up --build -d --wait
smoke demo key load:
	@$(RUN) python scripts/demo.py $@'
check:
	uv sync --frozen
	uv run ruff check
	uv run ruff format --check
	uv run mypy
	PYTHONPATH=src uv run pytest -m "not integration and not e2e"
test-integration:
	@$(RUN) TEST_DATABASE_URL=$$DATABASE_URL TEST_REDIS_URL=redis://redis:6379/8 pytest -m integration'
test-e2e:
	@$(RUN) GW_URL=http://gateway:8000 GW_REPLICA=http://replica:8000 pytest -m e2e'
down:
	docker compose down
