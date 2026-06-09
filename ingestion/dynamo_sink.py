import time

import boto3
import structlog
from botocore.exceptions import ClientError

from ingestion.config import settings

log = structlog.get_logger(__name__)

_MAX_RETRIES = 5


def _get_client():
    return boto3.resource(
        "dynamodb",
        region_name=settings.aws_default_region,
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        endpoint_url=settings.aws_endpoint_url,
    )


def _write_single_with_condition(table, item: dict, attempt: int) -> bool:
    """Write one item with conditional expression; return True on success, False on duplicate."""
    from boto3.dynamodb.conditions import Attr

    for retry in range(_MAX_RETRIES):
        try:
            table.put_item(
                Item=item,
                ConditionExpression=Attr("user_id").not_exists() & Attr("window_start").not_exists(),
            )
            return True
        except ClientError as exc:
            code = exc.response["Error"]["Code"]
            if code == "ConditionalCheckFailedException":
                return False
            if code == "ProvisionedThroughputExceededException":
                wait = 2 ** (attempt + retry) * 0.1
                log.warning("dynamo_throttled", retry=retry, wait_s=wait)
                time.sleep(wait)
            else:
                raise

    raise RuntimeError("DynamoDB write failed after retries")


def write_aggregates(records: list[dict]) -> None:
    if not records:
        return

    dynamodb = _get_client()
    table = dynamodb.Table(settings.dynamo_table)

    written = skipped = 0
    for i, record in enumerate(records):
        item = {
            "user_id": str(record["user_id"]),
            "window_start": str(record["window_start"]),
            "event_count": int(record.get("event_count", 0)),
            "payload_size_sum": int(record.get("payload_size_sum", 0)),
            "window_end": str(record.get("window_end", "")),
        }
        if _write_single_with_condition(table, item, attempt=i):
            written += 1
        else:
            skipped += 1

    log.info("dynamo_write_aggregates", written=written, skipped=skipped)
