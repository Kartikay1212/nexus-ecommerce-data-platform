# Architecture decisions

- Local-first: validate functionality before adding paid cloud resources.
- Batch and stream paths remain separate until curated contracts converge. Airflow orchestrates finite batch tasks rather than continuously running consumers.
- Event identity: deterministic UUIDs for replayable synthetic inputs.
- UTC timestamps and integer minor currency units. Never mix historical BRL and synthetic INR totals without conversion.
- Reliability goals: incremental extraction, quarantine, checkpoints, replay and quality checks.
- Secrets stay outside Git. Local ports bind to loopback.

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

See [streaming architecture](streaming.md) for offset and replay behavior.
