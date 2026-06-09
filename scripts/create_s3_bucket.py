#!/usr/bin/env python3
"""Create the S3 bucket in LocalStack with versioning enabled."""
import os

import boto3
import structlog

log = structlog.get_logger(__name__)

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
BUCKET = os.environ.get("S3_BUCKET", "distributed-query-events")
REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")


def main() -> None:
    s3 = boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
        region_name=REGION,
    )
    try:
        s3.create_bucket(Bucket=BUCKET)
        log.info("s3_bucket_created", bucket=BUCKET)
    except s3.exceptions.BucketAlreadyOwnedByYou:
        log.info("s3_bucket_already_exists", bucket=BUCKET)

    s3.put_bucket_versioning(
        Bucket=BUCKET,
        VersioningConfiguration={"Status": "Enabled"},
    )
    log.info("s3_versioning_enabled", bucket=BUCKET)


if __name__ == "__main__":
    main()
