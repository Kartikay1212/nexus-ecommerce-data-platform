# Kafka to PostgreSQL — local integration and replay verification

Verified from supplied terminal output on the local Apple Silicon Mac. This continues the [producer smoke test](kafka-local-2026-12-21.md). Personal paths and credentials are excluded.

## Infrastructure and connection setup

PostgreSQL 16 started successfully using Docker Compose, with a persistent volume and a healthy container. Kafka 4.1.2 was already running. Host ports: Kafka 9092, PostgreSQL 5433. Initial SQL row count: 0.

```bash
cp -n .env.example .env
# Edit .env and choose a local password before initial startup.
docker compose up -d --wait postgres
docker exec nexus-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic nexus.orders.dlq --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
export NEXUS_DATABASE_URL="$(python -c 'from getpass import getpass; from psycopg.conninfo import make_conninfo; print(make_conninfo(host="127.0.0.1", port=5433, dbname="nexus", user="nexus", password=getpass("Database password: ")))')"
python -c 'import os, psycopg; c = psycopg.connect(os.environ["NEXUS_DATABASE_URL"]); print("PostgreSQL connection successful!"); c.close()'
```

The first connection failed with password authentication failed for user nexus. Resetting the role password using the interactive psql command `\password nexus`, updating .env and rebuilding the connection string resolved the issue without deleting the volume. Exact original cause was not established. Changing .env does not itself change an initialized database role password. Never commit credentials.

## Initial consumption

```bash
python -m nexus.streaming --bootstrap 127.0.0.1:9092 consume --max-messages 11
docker compose exec -T postgres psql -U nexus -d nexus -c "SELECT COUNT(*) FROM raw.order_events;"
```

Actual summary:

```json
{"inserted": 10, "duplicate": 0, "rejected": 1}
```

SQL returned 10 rows. The consumer group was the default nexus-postgres-v1. The input consisted of the previous ten valid events and one manually published incompatible laptop order.

## Independent dead-letter verification

```bash
docker exec -it nexus-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic nexus.orders.dlq --from-beginning --max-messages 1 --timeout-ms 10000
```

Actual output:

```json
{"source_topic": "nexus.orders", "source_partition": 1, "source_offset": 0, "reason": "unsupported event contract", "payload_base64": "eyJvcmRlcl9pZCI6MTAxLCJwcm9kdWN0IjoiTGFwdG9wIiwiYW1vdW50Ijo2NTAwMH0="}
```

Processed a total of 1 messages. Decoded payload: `{"order_id":101,"product":"Laptop","amount":65000}`.

## Deterministic replay

```bash
python -m nexus.streaming --bootstrap 127.0.0.1:9092 produce --count 10 --seed 42 --start "2026-12-21T14:16:23.188080+00:00"
python -m nexus.streaming --bootstrap 127.0.0.1:9092 consume --max-messages 10
docker compose exec -T postgres psql -U nexus -d nexus -c "SELECT COUNT(*) FROM raw.order_events;"
```

Actual producer: 10 acknowledged. Actual consumer:

```json
{"inserted": 0, "duplicate": 10, "rejected": 0}
```

SQL returned 10 rows again. This verifies deterministic event identity and idempotent inserts during a deliberate replay, not a simulated process crash.

## Observed partition and offset results

| Partition | Initial offsets | Inserted | Rejected | Replay offsets | Duplicates |
|---|---|---:|---:|---|---:|
| 0 | 0–3 | 4 | 0 | 4–7 | 4 |
| 1 | 0–2 | 2 | 1 | 3–4 | 2 |
| 2 | 0–3 | 4 | 0 | 4–7 | 4 |
| Total | | 10 | 1 | | 10 |

![Integration and replay results](../../assets/kafka-integration-results.svg)

## Limitations

The consumer and DLQ producer logged intermittent IPv6 connection refusals for the broker-advertised localhost address; replay also logged a producer PID acquisition retry. Both consumer runs completed with the expected counts. The underlying network configuration was not changed. These are local functional tests, not throughput or production availability measurements. Single-broker replication, DLQ duplication after a crash, and retention limits remain relevant. The previous documentation commit passed CI ([run 50821161373](https://github.com/Kartikay1212/nexus-ecommerce-data-platform/actions/runs/50821161373)).
