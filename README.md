# NEXUS — Real-Time E-Commerce Data Platform

Local-first e-commerce data engineering platform with planned batch and streaming paths.

## Phase 1 — Foundation

Deterministic synthetic order events, PostgreSQL development configuration, Python packaging and unit tests. Kafka, Spark, Airflow, object storage, dbt, Snowflake and dashboards are planned.

## Quick start

```bash
python -m pip install -e .
python -m unittest discover -s tests -v
python -m nexus generate --count 1000 --seed 42 --output data/raw/orders.jsonl
cp .env.example .env
# Replace the example password before starting PostgreSQL.
docker compose up -d postgres
```

Database execution requires Docker Compose v2. Generated data and credentials are excluded from Git. See [architecture](docs/architecture.md) and [roadmap](docs/roadmap.md).
