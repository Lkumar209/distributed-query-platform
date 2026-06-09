"""Benchmark result formatting utilities."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class QueryBenchmarkResult:
    query_name: str
    query_sql: str
    rows: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    rows_per_sec: float
    backend: str = "duckdb"
    extra: dict[str, Any] = field(default_factory=dict)


def format_table(results: list[QueryBenchmarkResult]) -> str:
    header = f"{'Query':<30} {'Backend':<10} {'Rows':>10} {'p50(ms)':>10} {'p95(ms)':>10} {'p99(ms)':>10} {'rows/s':>12}"
    sep = "-" * len(header)
    lines = [header, sep]
    for r in results:
        lines.append(
            f"{r.query_name:<30} {r.backend:<10} {r.rows:>10,} "
            f"{r.p50_ms:>10.1f} {r.p95_ms:>10.1f} {r.p99_ms:>10.1f} "
            f"{r.rows_per_sec:>12,.0f}"
        )
    return "\n".join(lines)


def save_markdown(results: list[QueryBenchmarkResult], path: str = "docs/benchmark_results.md") -> None:
    lines = [
        "# Benchmark Results",
        "",
        "## DuckDB vs Athena Comparison",
        "",
        "| Query | Backend | Rows | p50 (ms) | p95 (ms) | p99 (ms) | rows/s |",
        "|-------|---------|------|----------|----------|----------|--------|",
    ]
    for r in results:
        lines.append(
            f"| {r.query_name} | {r.backend} | {r.rows:,} | "
            f"{r.p50_ms:.1f} | {r.p95_ms:.1f} | {r.p99_ms:.1f} | {r.rows_per_sec:,.0f} |"
        )

    lines += [
        "",
        "## Notes",
        "",
        "- DuckDB reads Parquet directly from S3 via the httpfs extension",
        "- Athena baseline uses known 8-minute (480,000 ms) average scan time",
        "- All DuckDB queries run against local/LocalStack S3-compatible storage",
        "- Benchmarks use 10M synthetic rows with realistic event distribution",
    ]

    Path(path).write_text("\n".join(lines))
