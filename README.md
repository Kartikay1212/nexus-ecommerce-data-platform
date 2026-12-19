# NEXUS — Real-Time E-Commerce Data Platform

Local-first e-commerce data engineering platform with planned batch and streaming paths.

## Phase 2 — order ingestion

Synthetic JSONL events are validated and loaded transactionally into PostgreSQL. Invalid events are quarantined; replayed event IDs are ignored. Historical Olist orders are merged by order ID, updating only changed payloads. This is a snapshot merge, not CDC: the source CSV is scanned in full and absent rows are not deleted. Historical timestamps retain source-local wall time; synthetic events use UTC. Historical and synthetic records remain separate.

## Quick start

```bash
python -m pip install -e . 'psycopg[binary]>=3.1,<4'
python -m unittest discover -s tests -v
python -m nexus generate --count 1000
cp .env.example .env
# Replace the example password before starting PostgreSQL.
docker compose up -d --wait postgres
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U nexus -d nexus < sql/002_historical.sql
# Set NEXUS_DATABASE_URL locally to your PostgreSQL connection string.
python -m nexus.ingest data/raw/orders.jsonl
# Download and extract Olist separately under its dataset terms.
python -m nexus.historical data/olist/olist_orders_dataset.csv
```

Source: [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). Only the orders CSV is supported at this milestone; the dataset is not committed.

The ingestion loader reports counts and overwrites its quarantine file each run; specify a separate path to preserve prior rejects. Historical invalid rows abort the entire transaction.

## Verification

The previous unit-test workflow passed. The new CI workflow adds a disposable PostgreSQL service to test event replay, historical inserts and updates, and transaction rollback. Check [Actions](https://github.com/Kartikay1212/nexus-ecommerce-data-platform/actions) for execution results. Full historical dataset processing is not yet verified.

See [architecture](docs/architecture.md) and [roadmap](docs/roadmap.md). Kafka, Spark, Airflow, object storage, dbt, Snowflake and dashboards remain planned.
