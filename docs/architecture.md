# Architecture

## System Overview

DistributedQuery Platform is a high-throughput event analytics system that ingests event streams, stores them as columnar Parquet files, and serves ad-hoc analytical queries with sub-second latency.

### Full Data Flow

```
Producers → Kafka → PySpark Structured Streaming → S3 (Parquet) + DynamoDB (aggregates)
                                                          ↓
                                              DuckDB (httpfs, read_parquet)
                                                          ↓
                                                   FastAPI REST API
                                                          ↓
                                                     Redis Cache
```

**Step-by-step:**

1. **Kafka** receives raw event JSON from producers (web/mobile clients, backend services).
2. **Kafka Consumer** (`ingestion/kafka_consumer.py`) polls in batches of 1000, deserializes via PyArrow IPC stream format, and enqueues for downstream processing.
3. **PySpark Structured Streaming** (`ingestion/spark_processor.py`) reads from Kafka, performs 1-minute tumbling window aggregations per `user_id`, and uses `foreachBatch` to:
   - Write aggregated counts to **DynamoDB** via `dynamo_sink.py` (conditional writes prevent double-counting)
   - Write raw Parquet partitioned by `date=YYYY-MM-DD/hour=HH` to **S3** via `storage/s3_writer.py`
4. **DuckDB** (`query/duckdb_engine.py`) uses the `httpfs` extension to scan Parquet files directly on S3 without loading data into memory.
5. **FastAPI** (`api/main.py`) exposes query and ingest endpoints with API key auth, structured logging, and a Redis-backed result cache.

---

## Why PyArrow Zero-Copy Serialization Over JSON

| Concern | JSON | PyArrow IPC |
|---------|------|-------------|
| Throughput | ~200k records/s | >2M records/s |
| Schema enforcement | None | Strict typed schema |
| Binary fields | Base64 encode (+33%) | Native `large_binary` |
| Memory allocation | Copy on every parse | Zero-copy buffer views |
| Streaming compatibility | Line-delimited only | IPC stream format |

PyArrow uses the Arrow columnar memory format, which means a column of 1M integers is stored as a contiguous 8-byte-aligned buffer. Deserialization is a memory-map operation, not a parse loop. This is critical for Kafka consumer throughput where the CPU budget per message is ~1µs.

The IPC stream format (not file format) was chosen for streaming compatibility: it allows incremental reading without seeking backward, which matches Kafka's ordered delivery model.

---

## Why DuckDB Reads Parquet Directly From S3

Traditional warehouse architectures (Athena, Redshift) require:
1. Query planning against a metadata catalog (~45s)
2. Distributed task scheduling (~90s)
3. S3 scan + result materialization to S3 (~4 min)
4. Download results from S3 (~90s)

DuckDB with `httpfs` eliminates steps 1, 2, and 4:
- **No catalog**: DuckDB infers schema from Parquet footers directly.
- **No distributed scheduler**: Single-node vectorized execution engine.
- **No intermediate S3 staging**: Results stream directly to the query result set.

Observed speedup: **~100x** (8 minutes → ~5 seconds for 10M rows).

The key constraint: DuckDB **never loads data into memory**. The `read_parquet([...], hive_partitioning=True)` call uses DuckDB's lazy evaluation; only the columns and rows that match predicates are fetched via HTTP range requests against S3.

---

## Trade-offs

### Latency vs Cost

| Scenario | Latency | Cost |
|----------|---------|------|
| DuckDB on-demand scan | 1–10s | Low (no cluster) |
| Athena | 6–12 min | Low (pay-per-query) |
| Redshift | 1–5s | High (always-on cluster) |

DuckDB provides Redshift-level latency at Athena-level cost, but **does not scale horizontally**. For queries exceeding a single machine's memory/CPU, consider Ray for distributed DuckDB or fall back to Athena.

### At-Least-Once vs Exactly-Once Delivery

The pipeline uses **at-least-once** delivery:
- Kafka offsets are committed only after successful batch processing.
- DynamoDB writes use `ConditionExpression` (`attribute_not_exists`) to skip duplicate aggregations on reprocessing.
- Raw Parquet writes are idempotent: overwriting the same `date=D/hour=H` partition produces the same data.

Exactly-once would require Kafka transactions + Spark exactly-once semantics (`spark.streaming.kafka.allowNonConsecutiveOffsets=false`), adding ~30% latency overhead.

---

## Scalability Notes

| Component | Horizontal Scale Path |
|-----------|----------------------|
| Kafka | Add partitions (currently 6); scale consumer group |
| PySpark | Add Spark workers; increase partition count |
| S3 | Unlimited; add prefix sharding if >10k objects/prefix |
| DynamoDB | On-demand billing auto-scales; add GSIs for access patterns |
| DuckDB | Scale vertically (more CPU/RAM); or use Ray for distributed queries |
| FastAPI | Deploy behind a load balancer; stateless (Redis holds all state) |
| Redis | Use Redis Cluster for cache at scale |
