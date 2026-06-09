"""Integration test: FastAPI query endpoint via httpx AsyncClient."""
import os
from unittest.mock import MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

os.environ.setdefault("API_KEY", "test-key")


@pytest.fixture
def mock_redis():
    r = MagicMock()
    r.ping.return_value = True
    r.get.return_value = None
    r.setex.return_value = True
    r.incrbyfloat.return_value = 1.0
    return r


@pytest.fixture
def mock_duckdb_results():
    return [{"event_id": "abc", "user_id": "user_1", "action": "click"}]


@pytest.mark.asyncio
async def test_health_endpoint():
    with patch("query.duckdb_engine._conn", None), \
         patch("query.cache._redis", MagicMock(ping=MagicMock(return_value=True))):
        from api.main import app
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.get("/health")

    assert resp.status_code == 200
    data = resp.json()
    assert "status" in data
    assert "duckdb" in data
    assert "redis" in data


@pytest.mark.asyncio
async def test_query_endpoint_returns_200(mock_redis, mock_duckdb_results, sample_parquet_path):
    with patch("query.duckdb_engine._conn", None), \
         patch("query.cache._redis", mock_redis), \
         patch("api.routers.query.get_s3_paths", return_value=[sample_parquet_path]), \
         patch("api.routers.query.execute_query", return_value=mock_duckdb_results):
        from api.main import app
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/v1/query",
                json={
                    "sql": "SELECT * FROM events LIMIT 5",
                    "date_range": ["2024-01-01", "2024-01-01"],
                    "limit": 100,
                },
                headers={"X-API-Key": "test-key"},
            )

    assert resp.status_code == 200
    data = resp.json()
    assert "query_id" in data
    assert "results" in data
    assert "rows_returned" in data
    assert "execution_ms" in data


@pytest.mark.asyncio
async def test_query_endpoint_missing_api_key(sample_parquet_path):
    with patch("query.duckdb_engine._conn", None), \
         patch("query.cache._redis", MagicMock(ping=MagicMock(return_value=True))):
        from api.main import app
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/v1/query",
                json={
                    "sql": "SELECT 1",
                    "date_range": ["2024-01-01", "2024-01-01"],
                },
            )

    assert resp.status_code == 401


@pytest.mark.asyncio
async def test_ingest_single_event():
    mock_producer = MagicMock()
    mock_producer.produce.return_value = None
    mock_producer.poll.return_value = 0

    with patch("query.duckdb_engine._conn", None), \
         patch("query.cache._redis", MagicMock(ping=MagicMock(return_value=True))), \
         patch("api.routers.ingest._producer", mock_producer):
        from api.main import app
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/v1/ingest/event",
                json={
                    "event_id": "test-001",
                    "timestamp": 1704067200000,
                    "user_id": "user_1",
                    "action": "click",
                    "payload": "",
                    "session_id": "sess-001",
                    "metadata": {},
                },
                headers={"X-API-Key": "test-key"},
            )

    assert resp.status_code == 202
    data = resp.json()
    assert data["status"] == "accepted"
