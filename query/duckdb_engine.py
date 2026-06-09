import time

import duckdb
import structlog
from pydantic_settings import BaseSettings, SettingsConfigDict

log = structlog.get_logger(__name__)


class DuckDBSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"
    aws_default_region: str = "us-east-1"
    aws_endpoint_url: str = "http://localhost:4566"


_settings = DuckDBSettings()
_conn: duckdb.DuckDBPyConnection | None = None


def get_connection() -> duckdb.DuckDBPyConnection:
    global _conn
    if _conn is None:
        _conn = duckdb.connect(database=":memory:", read_only=False)
        _configure(_conn)
    return _conn


def _configure(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute("INSTALL httpfs;")
    conn.execute("LOAD httpfs;")
    endpoint = _settings.aws_endpoint_url.replace("http://", "").replace("https://", "")
    conn.execute(f"SET s3_endpoint='{endpoint}';")
    conn.execute(f"SET s3_access_key_id='{_settings.aws_access_key_id}';")
    conn.execute(f"SET s3_secret_access_key='{_settings.aws_secret_access_key}';")
    conn.execute(f"SET s3_region='{_settings.aws_default_region}';")
    conn.execute("SET s3_use_ssl=false;")
    conn.execute("SET s3_url_style='path';")
    log.info("duckdb_configured", endpoint=endpoint)


def execute_query(sql: str, s3_paths: list[str]) -> list[dict]:
    conn = get_connection()
    t0 = time.perf_counter()

    paths_literal = ", ".join(f"'{p}'" for p in s3_paths)
    full_sql = (
        f"WITH events AS ("
        f"  SELECT * FROM read_parquet([{paths_literal}], hive_partitioning=true)"
        f") {sql}"
    )

    try:
        rel = conn.execute(full_sql)
        columns = [desc[0] for desc in rel.description]
        rows = rel.fetchall()
        results = [dict(zip(columns, row, strict=False)) for row in rows]
    except duckdb.Error as exc:
        log.error("duckdb_query_error", sql=sql[:200], error=str(exc))
        raise

    elapsed_ms = (time.perf_counter() - t0) * 1000
    log.info(
        "duckdb_query_executed",
        rows=len(results),
        paths=len(s3_paths),
        execution_ms=round(elapsed_ms, 2),
    )
    return results


def explain_query(sql: str) -> str:
    conn = get_connection()
    try:
        rel = conn.execute(f"EXPLAIN {sql}")
        rows = rel.fetchall()
        return "\n".join(str(r) for r in rows)
    except duckdb.Error as exc:
        return f"EXPLAIN failed: {exc}"


def close() -> None:
    global _conn
    if _conn is not None:
        _conn.close()
        _conn = None
        log.info("duckdb_connection_closed")
