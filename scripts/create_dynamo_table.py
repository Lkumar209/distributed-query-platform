#!/usr/bin/env python3
"""Create the DynamoDB table in LocalStack."""
import os

import boto3
import structlog
from botocore.exceptions import ClientError

log = structlog.get_logger(__name__)

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
TABLE = os.environ.get("DYNAMO_TABLE", "event-aggregates")
REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")


def main() -> None:
    dynamodb = boto3.client(
        "dynamodb",
        endpoint_url=ENDPOINT,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
        region_name=REGION,
    )
    try:
        dynamodb.create_table(
            TableName=TABLE,
            AttributeDefinitions=[
                {"AttributeName": "user_id", "AttributeType": "S"},
                {"AttributeName": "window_start", "AttributeType": "S"},
            ],
            KeySchema=[
                {"AttributeName": "user_id", "KeyType": "HASH"},
                {"AttributeName": "window_start", "KeyType": "RANGE"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        log.info("dynamo_table_created", table=TABLE)
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ResourceInUseException":
            log.info("dynamo_table_already_exists", table=TABLE)
        else:
            raise


if __name__ == "__main__":
    main()
