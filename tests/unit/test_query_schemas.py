import pytest
from pydantic import ValidationError

from query.schemas import QueryRequest, QueryResponse


def test_query_request_valid():
    req = QueryRequest(
        sql="SELECT * FROM events LIMIT 10",
        date_range=("2024-01-01", "2024-01-05"),
        limit=100,
    )
    assert req.sql == "SELECT * FROM events LIMIT 10"
    assert req.limit == 100


def test_query_request_default_limit():
    req = QueryRequest(
        sql="SELECT COUNT(*) FROM events",
        date_range=("2024-01-01", "2024-01-01"),
    )
    assert req.limit == 10000


def test_query_request_invalid_date_format():
    with pytest.raises(ValidationError):
        QueryRequest(
            sql="SELECT 1",
            date_range=("not-a-date", "2024-01-05"),
        )


def test_query_request_start_after_end():
    with pytest.raises(ValidationError):
        QueryRequest(
            sql="SELECT 1",
            date_range=("2024-01-10", "2024-01-01"),
        )


def test_query_request_empty_sql():
    with pytest.raises(ValidationError):
        QueryRequest(
            sql="",
            date_range=("2024-01-01", "2024-01-01"),
        )


def test_query_request_limit_too_high():
    with pytest.raises(ValidationError):
        QueryRequest(
            sql="SELECT 1",
            date_range=("2024-01-01", "2024-01-01"),
            limit=200_000,
        )


def test_query_response_valid():
    resp = QueryResponse(
        results=[{"a": 1}, {"a": 2}],
        rows_returned=2,
        execution_ms=12.5,
        cache_hit=False,
        s3_paths_scanned=["s3://bucket/key"],
    )
    assert resp.rows_returned == 2
    assert resp.query_id is not None
    assert len(resp.query_id) > 0


def test_query_response_cache_hit():
    resp = QueryResponse(
        results=[],
        rows_returned=0,
        execution_ms=0.1,
        cache_hit=True,
        s3_paths_scanned=[],
    )
    assert resp.cache_hit is True
