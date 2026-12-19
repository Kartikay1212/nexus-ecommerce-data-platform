# NEXUS — Real-Time E-Commerce Data Platform

A local-first data engineering platform for e-commerce transactions and events. The project will combine batch ingestion, real-time streaming, distributed processing and analytical data modelling.

## Development status

Phase 1: project foundation. Components are added and verified incrementally; cloud services and streaming are planned.

## Target architecture

Historical files and APIs → Airflow → object storage → Spark → warehouse → dbt → BI.

Synthetic live events → Kafka → Spark Structured Streaming → curated storage.

Local development uses PostgreSQL and Docker before introducing paid cloud services. Generated data and credentials stay out of Git.
