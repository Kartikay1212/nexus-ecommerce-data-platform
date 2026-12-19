"""Content-addressed S3 archive for deterministic batch inputs."""
import hashlib
from pathlib import Path


def archive_file(client, bucket: str, path: Path, partition: str) -> dict:
    from datetime import date
    day = date.fromisoformat(partition).isoformat()
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    checksum = digest.hexdigest()
    key = f'raw/orders/dt={day}/{checksum}.jsonl'
    with path.open('rb') as stream:
        client.put_object(Bucket=bucket, Key=key, Body=stream,
                          ContentType='application/x-ndjson',
                          Metadata={'sha256': checksum})
    return {'bucket': bucket, 'key': key, 'sha256': checksum}
