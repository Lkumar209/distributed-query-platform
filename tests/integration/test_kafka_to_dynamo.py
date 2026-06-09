"""Integration test: events → DynamoDB aggregates.

This test bypasses Kafka (requires a live broker) and directly exercises
dynamo_sink.write_aggregates using moto for DynamoDB.
"""
import os
from unittest.mock import patch

import boto3
import pytest
from moto import mock_aws


@pytest.fixture
def dynamo_table():
    os.environ["DYNAMO_TABLE"] = "test-table"
    os.environ["AWS_ACCESS_KEY_ID"] = "test"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "test"
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
    saved_endpoint = os.environ.pop("AWS_ENDPOINT_URL", None)

    with mock_aws():
        dynamodb = boto3.resource(
            "dynamodb",
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
        )
        table = dynamodb.create_table(
            TableName="test-table",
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
        yield table, dynamodb

    if saved_endpoint is not None:
        os.environ["AWS_ENDPOINT_URL"] = saved_endpoint


def _make_aggregates(n: int) -> list[dict]:
    return [
        {
            "user_id": f"user_{i}",
            "window_start": f"2024-01-01 00:0{i}:00",
            "window_end": f"2024-01-01 00:0{i}:59",
            "event_count": i * 10,
            "payload_size_sum": i * 1024,
        }
        for i in range(n)
    ]


def test_write_aggregates_creates_dynamo_rows(dynamo_table):
    table, dynamodb = dynamo_table
    aggregates = _make_aggregates(50)

    with patch("ingestion.dynamo_sink.settings.dynamo_table", "test-table"), \
         patch("ingestion.dynamo_sink._get_client", lambda: dynamodb):
        from ingestion.dynamo_sink import write_aggregates
        write_aggregates(aggregates)

    response = table.scan()
    items = response["Items"]
    assert len(items) == 50


def test_write_aggregates_correct_keys(dynamo_table):
    table, dynamodb = dynamo_table
    aggregates = [
        {
            "user_id": "user_42",
            "window_start": "2024-01-01 01:00:00",
            "window_end": "2024-01-01 01:00:59",
            "event_count": 100,
            "payload_size_sum": 204800,
        }
    ]
    with patch("ingestion.dynamo_sink.settings.dynamo_table", "test-table"), \
         patch("ingestion.dynamo_sink._get_client", lambda: dynamodb):
        from ingestion.dynamo_sink import write_aggregates
        write_aggregates(aggregates)

    resp = table.get_item(Key={"user_id": "user_42", "window_start": "2024-01-01 01:00:00"})
    item = resp.get("Item", {})
    assert item["user_id"] == "user_42"
    assert int(item["event_count"]) == 100
    assert int(item["payload_size_sum"]) == 204800


def test_write_aggregates_empty_noop(dynamo_table):
    table, dynamodb = dynamo_table
    with patch("ingestion.dynamo_sink.settings.dynamo_table", "test-table"), \
         patch("ingestion.dynamo_sink._get_client", lambda: dynamodb):
        from ingestion.dynamo_sink import write_aggregates
        write_aggregates([])

    response = table.scan()
    assert len(response["Items"]) == 0
