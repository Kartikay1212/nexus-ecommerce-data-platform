# NEXUS — Real-Time E-Commerce Data Platform

Local-first e-commerce data engineering platform with planned batch and streaming paths.

## Phase 2 — order ingestion

Synthetic JSONL events are validated and loaded transactionally into PostgreSQL. Invalid events are quarantined; replayed event IDs are ignored. Historical Olist orders are merged by order ID, updating only changed payloads. This is a snapshot merge, not CDC: the source CSV is scanned in full and absent rows are not deleted. Historical timestamps retain source-local wall time; synthetic events use UTC. Historical and synthetic records remain separate.

## System architecture

Solid lines represent implemented ingestion, batch orchestration and Kafka code; runtime verification varies by component. Dashed lines represent planned components.

```mermaid
flowchart TD
    O[Olist historical CSV] --> H[Historical snapshot merge]
    E[Synthetic order generator] --> V[Event validation]
    V -->|Valid| P[(PostgreSQL raw)]
    V -->|Invalid| Q[Quarantine JSONL]
    H --> P
    A[Airflow daily DAG] --> E
    E --> S[(S3-compatible raw archive)]
    S --> V
    E --> K[Kafka]
    K --> KC[Python consumer]
    KC -->|Valid| P
    KC -->|Invalid| DLQ[Dead-letter topic]
    K -.-> SP[Spark Structured Streaming]
    P -.-> B[Spark batch processing]
    SP -.-> W[Analytical warehouse]
    B -.-> W
    W -.-> D[dbt models and tests]
    D -.-> BI[BI dashboard]
    classDef planned stroke-dasharray: 5 5
    class SP,B,W,D,BI planned
```

## Ingestion reliability

```mermaid
flowchart LR
    I[Input] --> C{Valid contract?}
    C -->|No| Q[Quarantine]
    C -->|Yes| T[Database transaction]
    T --> U{Event ID exists?}
    U -->|Yes| D[Ignore replay]
    U -->|No| N[Insert event]
    T -->|Database error| R[Rollback]
```

## Phase 3 — batch orchestration

The daily Airflow DAG generates replayable events, archives them under date and checksum keys, verifies object integrity and loads PostgreSQL. See [batch orchestration](docs/batch-orchestration.md) for the workflow diagram and setup. Runtime verification of Airflow and object storage is pending.

## Phase 4 — Kafka streaming

Python producer and PostgreSQL consumer code are implemented, with acknowledged publishing, manual offset commits and a dead-letter topic. Local manual and automated Python-to-Kafka-to-console-consumer smoke tests succeeded. Live PostgreSQL ingestion, independent dead-letter retrieval and deterministic replay have also passed: 21 messages handled, 10 unique rows stored, 10 duplicates ignored and one incompatible event isolated. See [streaming setup and workflow](docs/streaming.md).

## Local execution evidence

On 21 December 2026, a ten-event Python batch was acknowledged by Kafka and all ten new records were observed in the console consumer.

![Kafka local smoke test](assets/kafka-smoke-test.svg)

See [sanitized execution logs and reproducible commands](docs/execution/kafka-local-2026-12-21.md). Run `bash scripts/kafka-produce.sh 10` after completing local broker and Python setup.

### End-to-end streaming verification

![Kafka integration and replay results](assets/kafka-integration-results.svg)

See [integration, troubleshooting and replay evidence](docs/execution/kafka-postgres-replay.md). The local functional test is complete; production-scale performance and crash recovery are not established.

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

The Phase 2 CI workflow passed, including a disposable PostgreSQL service testing event replay, historical inserts and updates, and transaction rollback. Check [Actions](https://github.com/Kartikay1212/nexus-ecommerce-data-platform/actions) for execution results. Full historical dataset processing is not yet verified.

See [architecture](docs/architecture.md) and [roadmap](docs/roadmap.md). Spark, dbt, Snowflake and dashboards remain planned.
