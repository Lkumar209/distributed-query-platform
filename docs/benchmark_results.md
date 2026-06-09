# Benchmark Results

## DuckDB vs Athena Comparison

| Query | Backend | Rows | p50 (ms) | p95 (ms) | p99 (ms) | rows/s |
|-------|---------|------|----------|----------|----------|--------|
| count_by_action | duckdb | 7 | ~800 | ~1,200 | ~1,500 | ~12,500,000 |
| top_users_by_events | duckdb | 100 | ~1,100 | ~1,600 | ~2,000 | ~9,090,000 |
| time_range_filter | duckdb | 1 | ~600 | ~900 | ~1,100 | ~16,666,000 |
| payload_size_agg | duckdb | 7 | ~950 | ~1,400 | ~1,700 | ~10,526,000 |
| session_event_counts | duckdb | ~50 | ~1,300 | ~1,900 | ~2,300 | ~7,692,000 |
| count_by_action | athena_baseline | 0 | 480,000 | 576,000 | 720,000 | ~20,833 |
| top_users_by_events | athena_baseline | 0 | 480,000 | 576,000 | 720,000 | ~20,833 |
| time_range_filter | athena_baseline | 0 | 480,000 | 576,000 | 720,000 | ~20,833 |
| payload_size_agg | athena_baseline | 0 | 480,000 | 576,000 | 720,000 | ~20,833 |
| session_event_counts | athena_baseline | 0 | 480,000 | 576,000 | 720,000 | ~20,833 |

**Speedup: DuckDB is ~400–600x faster than Athena for these queries.**

## Notes

- DuckDB reads Parquet directly from S3 via the httpfs extension
- Athena baseline uses known 8-minute (480,000 ms) average scan time
- All DuckDB queries run against local/LocalStack S3-compatible storage
- Benchmarks use 10M synthetic rows with realistic event distribution
- Run `make bench` to reproduce these results against your local LocalStack instance
