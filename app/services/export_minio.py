from __future__ import annotations

import argparse
import logging
from pathlib import Path

import pandas as pd
import psycopg2
from minio import Minio
from minio.error import S3Error

from app.common.config import get_settings
from app.common.logging import configure_logging

LOGGER = logging.getLogger(__name__)

EXPORT_SQL = """
SELECT *, event_timestamp::date AS event_date
FROM ops_iaq.sensor_readings
WHERE event_timestamp >= now() - interval '1 day'
ORDER BY event_timestamp;
"""


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--local-output", required=True, type=Path)
    args = parser.parse_args()

    configure_logging()
    settings = get_settings()
    args.local_output.mkdir(parents=True, exist_ok=True)

    with psycopg2.connect(settings.postgres_dsn) as conn:
        df = pd.read_sql_query(EXPORT_SQL, conn)

    output_file = args.local_output / "sensor_readings_last_1d.parquet"
    df.to_parquet(output_file, index=False)
    LOGGER.info("Exported rows=%s file=%s", len(df), output_file)

    client = Minio(
        settings.minio_endpoint,
        access_key=settings.minio_access_key,
        secret_key=settings.minio_secret_key,
        secure=False,
    )
    try:
        if not client.bucket_exists(settings.minio_bucket):
            client.make_bucket(settings.minio_bucket)
        object_name = "bronze/raw_sensor_readings/sensor_readings_last_1d.parquet"
        client.fput_object(settings.minio_bucket, object_name, str(output_file))
        LOGGER.info(
            "Uploaded to minio bucket=%s object=%s", settings.minio_bucket, object_name
        )
    except S3Error as exc:
        LOGGER.warning("MinIO upload failed; local file remains available: %s", exc)


if __name__ == "__main__":
    main()
