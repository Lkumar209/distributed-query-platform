from unittest.mock import patch

import duckdb
import pytest


def test_execute_query_returns_dict_list(duckdb_engine, sample_parquet_path):
    with patch("query.duckdb_engine._conn", duckdb_engine):
        from query.duckdb_engine import execute_query
        results = execute_query("SELECT * FROM events LIMIT 10", [sample_parquet_path])

    assert isinstance(results, list)
    assert len(results) == 10
    for row in results:
        assert isinstance(row, dict)
        assert "event_id" in row
        assert "user_id" in row


def test_execute_query_aggregation(duckdb_engine, sample_parquet_path):
    with patch("query.duckdb_engine._conn", duckdb_engine):
        from query.duckdb_engine import execute_query
        results = execute_query(
            "SELECT action, COUNT(*) AS cnt FROM events GROUP BY action ORDER BY cnt DESC",
            [sample_parquet_path],
        )

    assert isinstance(results, list)
    assert len(results) > 0
    assert "action" in results[0]
    assert "cnt" in results[0]


def test_execute_query_empty_paths(duckdb_engine):
    with patch("query.duckdb_engine._conn", duckdb_engine):
        from query.duckdb_engine import execute_query
        with pytest.raises(duckdb.Error):
            execute_query("SELECT * FROM events", [])


def test_explain_query_returns_string(duckdb_engine, sample_parquet_path):
    with patch("query.duckdb_engine._conn", duckdb_engine):
        from query.duckdb_engine import explain_query
        plan = explain_query(f"SELECT * FROM read_parquet('{sample_parquet_path}') LIMIT 5")

    assert isinstance(plan, str)
    assert len(plan) > 0


def test_execute_query_raises_on_invalid_sql(duckdb_engine, sample_parquet_path):
    with patch("query.duckdb_engine._conn", duckdb_engine):
        from query.duckdb_engine import execute_query
        with pytest.raises(duckdb.Error):
            execute_query("THIS IS NOT VALID SQL !!!", [sample_parquet_path])
