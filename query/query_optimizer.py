import re

import boto3
import structlog
from pydantic_settings import BaseSettings, SettingsConfigDict

from query.cache import get_cached_result, make_cache_key, set_cached_result

log = structlog.get_logger(__name__)

_DATE_PATTERN = re.compile(r"date\s*=\s*['\"](\d{4}-\d{2}-\d{2})['\"]", re.IGNORECASE)


class OptimizerSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"
    aws_default_region: str = "us-east-1"
    aws_endpoint_url: str = "http://localhost:4566"
    s3_bucket: str = "distributed-query-events"


_settings = OptimizerSettings()


def prune_partitions(sql: str, all_paths: list[str]) -> list[str]:
    matched_dates = _DATE_PATTERN.findall(sql)
    if not matched_dates:
        return all_paths

    date_set = set(matched_dates)
    pruned = [p for p in all_paths if any(f"date={d}" in p for d in date_set)]
    log.info("partition_pruning", before=len(all_paths), after=len(pruned), dates=list(date_set))
    return pruned if pruned else all_paths


def get_or_cache_result(
    sql: str, date_range: tuple[str, str], fetch_fn
) -> tuple[dict, bool]:
    key = make_cache_key(sql, date_range)
    cached = get_cached_result(key)
    if cached is not None:
        return cached, True

    result = fetch_fn()
    set_cached_result(key, result)
    return result, False


def estimate_scan_size(paths: list[str]) -> int:
    if not paths:
        return 0

    s3 = boto3.client(
        "s3",
        region_name=_settings.aws_default_region,
        aws_access_key_id=_settings.aws_access_key_id,
        aws_secret_access_key=_settings.aws_secret_access_key,
        endpoint_url=_settings.aws_endpoint_url,
    )

    total_bytes = 0
    for path in paths:
        try:
            parts = path.replace("s3://", "").split("/", 1)
            bucket, key = parts[0], parts[1]
            resp = s3.head_object(Bucket=bucket, Key=key)
            total_bytes += resp.get("ContentLength", 0)
        except Exception as exc:
            log.warning("estimate_scan_size_error", path=path, error=str(exc))

    return total_bytes
