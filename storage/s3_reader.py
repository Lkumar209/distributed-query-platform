import datetime

import boto3
import structlog
from pydantic_settings import BaseSettings, SettingsConfigDict

log = structlog.get_logger(__name__)


class StorageReaderSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"
    aws_default_region: str = "us-east-1"
    aws_endpoint_url: str = "http://localhost:4566"
    s3_bucket: str = "distributed-query-events"


_settings = StorageReaderSettings()


def _get_s3_client():
    return boto3.client(
        "s3",
        region_name=_settings.aws_default_region,
        aws_access_key_id=_settings.aws_access_key_id,
        aws_secret_access_key=_settings.aws_secret_access_key,
        endpoint_url=_settings.aws_endpoint_url,
    )


def _date_range_keys(start: str, end: str) -> list[str]:
    fmt = "%Y-%m-%d"
    start_dt = datetime.datetime.strptime(start, fmt).date()
    end_dt = datetime.datetime.strptime(end, fmt).date()
    dates: list[str] = []
    current = start_dt
    while current <= end_dt:
        dates.append(current.strftime(fmt))
        current += datetime.timedelta(days=1)
    return dates


def get_s3_paths(date_range: tuple[str, str]) -> list[str]:
    s3 = _get_s3_client()
    start, end = date_range
    dates = _date_range_keys(start, end)

    paths: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for date in dates:
        prefix = f"events/date={date}/"
        for page in paginator.paginate(Bucket=_settings.s3_bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if key.endswith(".parquet"):
                    paths.append(f"s3://{_settings.s3_bucket}/{key}")

    log.info("s3_paths_resolved", count=len(paths), start=start, end=end)
    return paths
