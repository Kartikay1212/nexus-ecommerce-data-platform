# Kafka streaming

A local Kafka broker receives synthetic order events. The producer requires delivery acknowledgements. The consumer stores valid events in PostgreSQL, publishes malformed events to a dead-letter topic, and commits offsets only after the corresponding operation succeeds.

```mermaid
flowchart TD
    G[Python event generator] --> P[Producer]
    P --> K[Kafka orders topic]
    K --> C[Consumer group]
    C --> V{Valid order?}
    V -->|Yes| D[(PostgreSQL transaction)]
    V -->|No| Q[Dead-letter topic]
    D --> A[Commit offset]
    Q --> A
    K -.-> S[Spark streaming planned]
```

## Local smoke test

A broker running in a Docker container named nexus-kafka, with host port 9092, is required. The manual console round trip and Python producer-to-console-consumer smoke test have succeeded on a local Mac. Live automated database consumption, dead-letter retrieval and deterministic replay have succeeded.

```bash
python -m pip install -e . -r requirements-streaming.txt
docker exec nexus-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic nexus.orders --partitions 3 --replication-factor 1
docker exec nexus-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic nexus.orders.dlq --partitions 3 --replication-factor 1
python -m nexus.streaming produce --count 10
```

To observe Python-generated events without a database, open a second terminal:

```bash
docker exec -it nexus-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic nexus.orders --from-beginning
```

For the database consumer, start PostgreSQL using the main README setup, configure NEXUS_DATABASE_URL locally, and run:

```bash
python -m nexus.streaming consume
```

The earlier manual demo message does not satisfy the complete order event contract and will be routed to the dead-letter topic. Use Ctrl+C to stop the consumer. A single local broker with replication factor one is suitable for development, not high availability.

## Delivery guarantees

The sink uses at-least-once processing, not end-to-end exactly-once. If a crash occurs after the database commit but before the Kafka offset commit, replay is safe because event IDs are unique. DLQ publication can repeat in the same failure window; the original topic, partition and offset identify the rejected record. Producer idempotence protects retries within a producer session, not repeated runs. To replay a generated batch, reuse the reported --start value and seed.

Unit tests use mocks for failure paths. Live Kafka-to-PostgreSQL verification succeeded for 11 initial messages and 10 replayed messages. Crash-window behavior is covered by design and unit tests, not a live crash experiment.

## Local execution results

See [actual execution evidence](execution/kafka-local-2026-12-21.md) and the reusable producer script at `scripts/kafka-produce.sh`.

See [integration and replay evidence](execution/kafka-postgres-replay.md) for commands, observed offsets and troubleshooting.
