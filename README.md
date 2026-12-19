# NEXUS — Real-Time E-Commerce Data Platform

Local-first e-commerce data engineering platform with planned batch and streaming paths.

## Current milestone: Phase 2 — order ingestion

The synthetic order generator, PostgreSQL development configuration and JSONL loader are implemented. The loader validates event contracts, quarantines malformed records, and uses a transaction and unique event IDs for replay-safe ingestion. Ten local unit tests pass, including mocked database tests. Live database verification and historical dataset import remain pending.

## Quick start

```bash
python -m pip install -e .
python -m unittest discover -s tests -v
python -m nexus generate --count 1000 --seed 42 --output data/raw/orders.jsonl
cp .env.example .env
# Replace the example password before starting PostgreSQL.
docker compose up -d --wait postgres
python -m pip install 'psycopg[binary]>=3.1,<4'
# Set NEXUS_DATABASE_URL locally to your PostgreSQL connection string.
python -m nexus.ingest data/raw/orders.jsonl
```

The loader reports read, inserted, duplicate and rejected counts. Quarantine output is overwritten on each run; use a unique --quarantine path to retain previous rejects. Database execution requires Docker Compose v2. Generated data and credentials are excluded from Git.

See [architecture](docs/architecture.md) and [roadmap](docs/roadmap.md). Kafka, Spark, Airflow, object storage, dbt, Snowflake and dashboards remain planned.
