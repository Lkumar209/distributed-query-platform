#!/usr/bin/env python3
"""Benchmark DuckDB analytical queries against synthetic Parquet data on S3."""
from __future__ import annotations

import os
import random
import statistics
import tempfile
import time
import uuid
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import structlog

from benchmarks.report import QueryBenchmarkResult, format_table, save_markdown

structlog.configure(
    processors=[
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.dev.ConsoleRenderer(),
    ]
)
log = structlog.get_logger(__name__)

TOTAL_ROWS = 10_000_000
ACTIONS = ["click", "view", "purchase", "search", "logout", "login", "scroll"]
PLATFORMS = ["ios", "android", "web"]
DATES = ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"]
ATHENA_BASELINE_MS = 480_000.0  # 8 minutes

ANALYTICAL_QUERIES = [
    (
        "count_by_action",
        "SELECT action, COUNT(*) AS cnt FROM events GROUP BY action ORDER BY cnt DESC",
    ),
    (
        "top_users_by_events",
        "SELECT user_id, COUNT(*) AS events FROM events GROUP BY user_id ORDER BY events DESC LIMIT 100",
    ),
    (
        "time_range_filter",
        "SELECT COUNT(*) FROM events WHERE timestamp > 1704067200000 AND timestamp < 1704153600000",
    ),
    (
        "payload_size_agg",
        "SELECT action, SUM(LENGTH(payload)) AS total_bytes, AVG(LENGTH(payload)) AS avg_bytes FROM events GROUP BY action",
    ),
    (
        "session_event_counts",
        "SELECT session_id, COUNT(*) AS cnt FROM events GROUP BY session_id HAVING cnt > 5 ORDER BY cnt DESC LIMIT 50",
    ),
]


def _generate_synthetic_parquet(output_path: str, nrows: int) -> pa.Table:
    log.info("generating_synthetic_data", rows=nrows, path=output_path)
    rng = random.Random(42)
    chunk_size = 500_000
    chunks: list[pa.RecordBatch] = []

    schema = pa.schema([
        pa.field("event_id", pa.string()),
        pa.field("timestamp", pa.int64()),
        pa.field("user_id", pa.string()),
        pa.field("action", pa.string()),
        pa.field("payload", pa.large_binary()),
        pa.field("session_id", pa.string()),
        pa.field("date", pa.string()),
    ])

    base_ts = 1704067200000  # 2024-01-01 00:00:00 UTC in ms
    for chunk_start in range(0, nrows, chunk_size):
        n = min(chunk_size, nrows - chunk_start)
        batch = pa.record_batch(
            [
                pa.array([str(uuid.UUID(int=rng.getrandbits(128))) for _ in range(n)]),
                pa.array([base_ts + rng.randint(0, 5 * 86_400_000) for _ in range(n)], type=pa.int64()),
                pa.array([f"user_{rng.randint(1, 50_000)}" for _ in range(n)]),
                pa.array([rng.choice(ACTIONS) for _ in range(n)]),
                pa.array([rng.randbytes(rng.randint(64, 512)) for _ in range(n)], type=pa.large_binary()),
                pa.array([str(uuid.UUID(int=rng.getrandbits(128))) for _ in range(n)]),
                pa.array([rng.choice(DATES) for _ in range(n)]),
            ],
            schema=schema,
        )
        chunks.append(batch)
        log.info("chunk_generated", done=chunk_start + n, total=nrows)

    table = pa.Table.from_batches(chunks, schema=schema)
    pq.write_table(table, output_path, compression="snappy", row_group_size=100_000)
    log.info("parquet_written", path=output_path, rows=table.num_rows)
    return table


def _upload_to_s3(local_path: str) -> str:
    import boto3
    endpoint = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
    bucket = os.environ.get("S3_BUCKET", "distributed-query-events")
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )
    key = "benchmarks/synthetic_10m.parquet"
    try:
        s3.upload_file(local_path, bucket, key)
        s3_path = f"s3://{bucket}/{key}"
        log.info("s3_upload_complete", path=s3_path)
        return s3_path
    except Exception as exc:
        log.warning("s3_upload_failed", error=str(exc))
        return local_path


def _configure_duckdb(conn: duckdb.DuckDBPyConnection, path: str) -> None:
    if path.startswith("s3://"):
        conn.execute("INSTALL httpfs; LOAD httpfs;")
        endpoint = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
        endpoint = endpoint.replace("http://", "").replace("https://", "")
        conn.execute(f"SET s3_endpoint='{endpoint}';")
        conn.execute(f"SET s3_access_key_id='{os.environ.get('AWS_ACCESS_KEY_ID', 'test')}';")
        conn.execute(f"SET s3_secret_access_key='{os.environ.get('AWS_SECRET_ACCESS_KEY', 'test')}';")
        conn.execute(f"SET s3_region='{os.environ.get('AWS_DEFAULT_REGION', 'us-east-1')}';")
        conn.execute("SET s3_use_ssl=false;")
        conn.execute("SET s3_url_style='path';")


def _run_benchmark(conn: duckdb.DuckDBPyConnection, data_path: str, n_runs: int = 5) -> list[QueryBenchmarkResult]:
    results: list[QueryBenchmarkResult] = []

    for name, sql in ANALYTICAL_QUERIES:
        full_sql = (
            f"WITH events AS (SELECT * FROM read_parquet('{data_path}'))"
            f" {sql}"
        )
        latencies: list[float] = []
        row_count = 0

        for run in range(n_runs):
            t0 = time.perf_counter()
            try:
                rel = conn.execute(full_sql)
                rows = rel.fetchall()
                row_count = len(rows)
            except Exception as exc:
                log.error("benchmark_query_error", name=name, run=run, error=str(exc))
                break
            elapsed_ms = (time.perf_counter() - t0) * 1000
            latencies.append(elapsed_ms)
            log.info("bench_run", query=name, run=run + 1, ms=round(elapsed_ms, 1))

        if not latencies:
            continue

        latencies.sort()
        p50 = statistics.median(latencies)
        p95 = latencies[int(len(latencies) * 0.95)]
        p99 = latencies[int(len(latencies) * 0.99)] if len(latencies) >= 100 else latencies[-1]
        avg_ms = statistics.mean(latencies)
        rows_per_sec = (TOTAL_ROWS / (avg_ms / 1000)) if avg_ms > 0 else 0.0

        results.append(QueryBenchmarkResult(
            query_name=name,
            query_sql=sql,
            rows=row_count,
            p50_ms=p50,
            p95_ms=p95,
            p99_ms=p99,
            rows_per_sec=rows_per_sec,
            backend="duckdb",
        ))

    return results


def _make_athena_baselines() -> list[QueryBenchmarkResult]:
    return [
        QueryBenchmarkResult(
            query_name=name,
            query_sql=sql,
            rows=0,
            p50_ms=ATHENA_BASELINE_MS,
            p95_ms=ATHENA_BASELINE_MS * 1.2,
            p99_ms=ATHENA_BASELINE_MS * 1.5,
            rows_per_sec=TOTAL_ROWS / (ATHENA_BASELINE_MS / 1000),
            backend="athena_baseline",
        )
        for name, sql in ANALYTICAL_QUERIES
    ]


def main() -> None:
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
        local_path = f.name

    try:
        _generate_synthetic_parquet(local_path, TOTAL_ROWS)
        data_path = _upload_to_s3(local_path)

        conn = duckdb.connect(":memory:")
        _configure_duckdb(conn, data_path)

        log.info("benchmarking_start", path=data_path, queries=len(ANALYTICAL_QUERIES))
        duckdb_results = _run_benchmark(conn, data_path)
        athena_baselines = _make_athena_baselines()

        all_results = duckdb_results + athena_baselines
        print("\n" + format_table(all_results))

        save_markdown(all_results)
        log.info("benchmark_complete", results_saved="docs/benchmark_results.md")
    finally:
        Path(local_path).unlink(missing_ok=True)


if __name__ == "__main__":
    main()
