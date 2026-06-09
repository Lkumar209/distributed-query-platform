import os
import uuid
from unittest.mock import MagicMock, patch

import boto3
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from moto import mock_aws

os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ENDPOINT_URL", "http://localhost:4566")
os.environ.setdefault("S3_BUCKET", "test-bucket")
os.environ.setdefault("DYNAMO_TABLE", "test-table")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379")
os.environ.setdefault("API_KEY", "test-key")


@pytest.fixture
def sample_events() -> list[dict]:
    return [
        {
            "event_id": str(uuid.uuid4()),
            "timestamp": 1704067200000 + i * 1000,
            "user_id": f"user_{i % 10}",
            "action": ["click", "view", "purchase"][i % 3],
            "payload": b"payload_data_" + str(i).encode(),
            "session_id": str(uuid.uuid4()),
            "metadata": {"platform": "web", "version": "1.0.0"},
        }
        for i in range(50)
    ]


@pytest.fixture
def mock_s3_client():
    with mock_aws():
        client = boto3.client(
            "s3",
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
        )
        client.create_bucket(Bucket="test-bucket")
        yield client


@pytest.fixture
def mock_dynamo_client():
    with mock_aws():
        client = boto3.client(
            "dynamodb",
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
        )
        client.create_table(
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
        yield client


@pytest.fixture
def duckdb_engine() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    yield conn
    conn.close()


@pytest.fixture
def sample_parquet_path(tmp_path, sample_events) -> str:
    schema = pa.schema([
        pa.field("event_id", pa.string()),
        pa.field("timestamp", pa.int64()),
        pa.field("user_id", pa.string()),
        pa.field("action", pa.string()),
        pa.field("session_id", pa.string()),
    ])
    table = pa.table(
        {
            "event_id": [e["event_id"] for e in sample_events],
            "timestamp": [e["timestamp"] for e in sample_events],
            "user_id": [e["user_id"] for e in sample_events],
            "action": [e["action"] for e in sample_events],
            "session_id": [e["session_id"] for e in sample_events],
        },
        schema=schema,
    )
    path = str(tmp_path / "test.parquet")
    pq.write_table(table, path)
    return path


@pytest.fixture
def test_client():
    os.environ["API_KEY"] = "test-key"
    with patch("query.duckdb_engine._conn", None), \
         patch("query.cache._redis", MagicMock(ping=MagicMock(return_value=True))):
        from api.main import app
        with TestClient(app, raise_server_exceptions=False) as client:
            yield client
