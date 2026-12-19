# Daily batch orchestration

```mermaid
flowchart TD
    T[Daily schedule / manual backfill] --> G[Generate deterministic events]
    G --> S[Archive by date and SHA-256]
    S --> X[Pass object metadata via XCom]
    X --> C[Download and verify checksum]
    C --> L[Validate and load PostgreSQL]
    L --> R{Rejected rows?}
    R -->|No| M[Report ingestion counts]
    R -->|Yes| Q[Upload quarantine and fail task]
    Q --> F[Airflow retry]
    F --> C
```

Use Python 3.12 in a separate virtual environment. From the repository root:

```bash
python -m pip install -e .
python -m pip install -r airflow/requirements.txt --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
export AIRFLOW_HOME="$PWD/.airflow-local"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
# Configure NEXUS_DATABASE_URL and NEXUS_RAW_BUCKET for an existing database and bucket.
# For a local S3-compatible server, set NEXUS_S3_ENDPOINT and its AWS credentials.
# For AWS, leave the endpoint unset and use the standard credential chain.
airflow db migrate
airflow dags list-import-errors
airflow dags test nexus_daily_orders 2025-01-01
```

The bucket must exist before execution. The same daily interval generates the same event identifiers and archive key. PostgreSQL deduplicates event IDs on retries. Quarantine is written after the database transaction; valid records may already be committed when a rejected batch fails. No real object store or Airflow scheduler run has been verified yet. Airflow 2.10.5 is a reproducibility pin for this milestone, not a recommendation for a new production deployment.
