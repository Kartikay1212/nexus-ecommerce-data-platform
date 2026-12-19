"""Daily synthetic batch: generate, archive, validate and load."""
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from airflow import DAG
from airflow.operators.python import PythonOperator
from nexus.events import generate_orders
from nexus.archive import archive_file
from nexus.ingest import ingest


def s3_client():
    import boto3
    return boto3.client('s3', endpoint_url=os.getenv('NEXUS_S3_ENDPOINT') or None)


def generate_and_archive(**context):
    start = context['data_interval_start'].in_timezone('UTC')
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / 'orders.jsonl'
        with path.open('w', encoding='utf-8') as out:
            for event in generate_orders(1000, start=start):
                out.write(json.dumps(event, separators=(',', ':')) + '\n')
        return archive_file(s3_client(), os.environ['NEXUS_RAW_BUCKET'], path, start.date().isoformat())


def load_archive(**context):
    import psycopg
    obj = context['ti'].xcom_pull(task_ids='generate_archive')
    client = s3_client()
    with TemporaryDirectory() as tmp:
        source, bad = Path(tmp)/'orders.jsonl', Path(tmp)/'rejected.jsonl'
        client.download_file(obj['bucket'], obj['key'], str(source))
        with source.open('rb') as stream:
            actual = hashlib.file_digest(stream, 'sha256').hexdigest()
        if actual != obj['sha256']:
            raise ValueError('archive checksum mismatch')
        with psycopg.connect(os.environ['NEXUS_DATABASE_URL']) as conn:
            stats = ingest(conn, source, bad)
        if stats['rejected']:
            client.upload_file(str(bad), obj['bucket'], obj['key'].replace('raw/orders/', 'quarantine/orders/'))
            raise ValueError(f"Rejected {stats['rejected']} records; see quarantine archive")
        return stats


with DAG(
    dag_id='nexus_daily_orders',
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule='@daily',
    catchup=False,
    max_active_runs=1,
    default_args={'retries': 2, 'retry_delay': timedelta(minutes=2)},
    tags=['nexus', 'batch'],
) as dag:
    archive = PythonOperator(task_id='generate_archive', python_callable=generate_and_archive)
    load = PythonOperator(task_id='validate_load', python_callable=load_archive)
    archive >> load
