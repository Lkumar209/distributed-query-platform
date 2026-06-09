import io

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import structlog
from pydantic_settings import BaseSettings, SettingsConfigDict

log = structlog.get_logger(__name__)


class StorageSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"
    aws_default_region: str = "us-east-1"
    aws_endpoint_url: str = "http://localhost:4566"
    s3_bucket: str = "distributed-query-events"


_settings = StorageSettings()


def _get_s3_client():
    return boto3.client(
        "s3",
        region_name=_settings.aws_default_region,
        aws_access_key_id=_settings.aws_access_key_id,
        aws_secret_access_key=_settings.aws_secret_access_key,
        endpoint_url=_settings.aws_endpoint_url,
    )


def write_parquet_partition(table: pa.Table, date: str, hour: str) -> str:
    key = f"events/date={date}/hour={hour}/data.parquet"

    buf = io.BytesIO()
    pq.write_table(
        table,
        buf,
        compression="snappy",
        row_group_size=100_000,
    )
    buf.seek(0)

    s3 = _get_s3_client()
    s3.upload_fileobj(buf, _settings.s3_bucket, key)
    s3_path = f"s3://{_settings.s3_bucket}/{key}"
    log.info("s3_write_parquet", path=s3_path, rows=table.num_rows, bytes=buf.tell())
    return s3_path


def list_partitions(date: str) -> list[str]:
    s3 = _get_s3_client()
    prefix = f"events/date={date}/"
    paginator = s3.get_paginator("list_objects_v2")
    paths: list[str] = []
    for page in paginator.paginate(Bucket=_settings.s3_bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            paths.append(f"s3://{_settings.s3_bucket}/{obj['Key']}")
    return paths
