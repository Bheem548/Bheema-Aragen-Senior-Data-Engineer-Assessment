.PHONY: env build up down ps logs test lint validate-static trigger catalog-check recovery-demo

env:
	./scripts/init_env.sh

build:
	docker compose build

up:
	docker compose up -d

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=200

test:
	python -m pytest -q

lint:
	ruff check .

validate-static: test
	python -m compileall -q dags src jobs tests scripts
	python scripts/validate_static.py
	for script in scripts/*.sh; do bash -n "$$script"; done

trigger:
	docker compose exec airflow-scheduler airflow dags trigger adventureworks_onprem_lakehouse --conf '{"batch_id":"demo_batch","simulate_failure":false}'

catalog-check:
	./scripts/check_jdbc_catalog.sh

recovery-demo:
	./scripts/demo_failure_recovery.sh
