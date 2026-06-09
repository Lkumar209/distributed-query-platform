.PHONY: up down seed test bench lint fmt install

up:
	docker-compose up -d

down:
	docker-compose down -v

seed:
	python scripts/seed_kafka.py

test:
	pytest tests/ --cov=. --cov-report=term-missing -q

bench:
	python benchmarks/benchmark_duckdb.py

lint:
	ruff check . --fix
	mypy ingestion/ storage/ query/ api/ --ignore-missing-imports

fmt:
	black .

install:
	pip install -r requirements-dev.txt

create-infra:
	python scripts/create_s3_bucket.py
	python scripts/create_dynamo_table.py
