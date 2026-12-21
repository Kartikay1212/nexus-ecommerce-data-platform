# Development roadmap

| Phase | Scope | Status |
|---|---|---|
| 1 | Foundation | Published; CI passed |
| 2 | Historical import and idempotent PostgreSQL ingestion | Integration CI passed; full Olist dataset run pending |
| 3 | Airflow and object storage | DAG and archive code implemented; unit CI passed, runtime verification pending |
| 4 | Kafka streaming | Local functional milestone complete: producer, PostgreSQL sink, DLQ retrieval and replay verified; CI passed on prior commit |
| 5 | PySpark batch and streaming | Planned |
| 6 | Dimensional warehouse | Planned |
| 7 | dbt and quality tests | Planned |
| 8 | Dashboard | Planned |
| 9 | Monitoring and performance tests | Planned |
| 10 | Cloud deployment and release | Planned |
