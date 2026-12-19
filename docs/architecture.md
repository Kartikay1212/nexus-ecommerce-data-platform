# Architecture decisions

- Local-first: validate functionality before adding paid cloud resources.
- Batch and stream paths remain separate until curated contracts converge. Airflow orchestrates finite batch tasks rather than continuously running consumers.
- Event identity: deterministic UUIDs for replayable synthetic inputs.
- UTC timestamps and integer minor currency units. Never mix historical BRL and synthetic INR totals without conversion.
- Reliability goals: incremental extraction, quarantine, checkpoints, replay and quality checks.
- Secrets stay outside Git. Local ports bind to loopback.
