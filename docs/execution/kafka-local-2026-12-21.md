# Local Kafka execution — 2026-12-21

Observed on an Apple Silicon Mac using user-supplied Terminal 1 logs and Terminal 2 screenshot. Commands and selected results are transcribed and sanitized; personal paths, hostnames, and unrelated installation output are omitted.

## Environment

| Component | Observed version |
|---|---|
| Docker | 29.10.2 |
| Docker Compose | 5.8.1 |
| Kafka | 4.1.2 |
| Python | 3.13.3 |
| confluent-kafka | 2.16.2 |
| psycopg | 3.3.10 |

## Reproduce

Start Docker Desktop, then run the following if the container does not already exist:

```bash
docker run -d --name nexus-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.1.2
```

For an existing stopped container, use `docker start nexus-kafka`.

From the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e . -r requirements-streaming.txt
docker exec nexus-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic nexus.orders --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

In Terminal 2, observe messages:

```bash
docker exec -it nexus-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic nexus.orders --from-beginning
```

In Terminal 1, run the producer (the command actually executed):

```bash
python -m nexus.streaming produce --count 10
```

## Selected producer output (actual)

```text
localhost:9092/bootstrap: Connect to ipv6#[::1]:9092 failed: Connection refused (after 0ms in state CONNECT)
{"acknowledged": 10, "topic": "nexus.orders", "start": "2026-12-21T14:16:23.188080+00:00"}
```

The first connection attempt failed but publishing succeeded. Docker exposed the broker on IPv4 loopback; using `--bootstrap 127.0.0.1:9092` may avoid the initial IPv6 bootstrap attempt. Broker-advertised addresses can still affect subsequent connections.

## Consumer evidence

The console consumer displayed the earlier manual laptop order and ten new structured events from the Python batch. The ten new events have distinct timestamps from 14:16:23 through 14:16:32 UTC. The following table transcribes the displayed timestamp order and amounts in integer minor currency units; the manual demonstration record is excluded.

| Display position | Event timestamp UTC | Total minor units (INR) |
|---:|---|---:|
| 1 | 14:16:27.188080 | 4005 |
| 2 | 14:16:32.188080 | 99558 |
| 3 | 14:16:24.188080 | 58712 |
| 4 | 14:16:25.188080 | 88796 |
| 5 | 14:16:28.188080 | 132674 |
| 6 | 14:16:29.188080 | 130810 |
| 7 | 14:16:23.188080 | 3378 |
| 8 | 14:16:26.188080 | 57475 |
| 9 | 14:16:30.188080 | 275435 |
| 10 | 14:16:31.188080 | 182815 |

The observed global ordering differs from event-time ordering, consistent with a multi-partition topic. The console output did not include partition IDs or offsets, so exact partition assignments are not established.

## Results

![Observed delivery counts](../../assets/kafka-smoke-test.svg)

- Generated: 10
- Broker acknowledgements: 10
- New records observed: 10
- Missing in this sample: 0

This is a ten-event functional smoke test, not a throughput benchmark or evidence of production reliability. At this initial smoke-test milestone, the PostgreSQL sink and DLQ were not yet tested; subsequent [integration and replay verification](kafka-postgres-replay.md) passed. The Phase 4 GitHub Actions workflow succeeded: [run 50533130654](https://github.com/Kartikay1212/nexus-ecommerce-data-platform/actions/runs/50533130654).
