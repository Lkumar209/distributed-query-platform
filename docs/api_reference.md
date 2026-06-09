# API Reference

Base URL: `http://localhost:8000`

All endpoints except `/health` and `/metrics` require the `X-API-Key` header.

---

## Health

### `GET /health`

Returns service health status.

**Response:**
```json
{
  "status": "ok",
  "duckdb": true,
  "redis": true,
  "kafka": true
}
```

### `GET /metrics`

Returns query counters from Redis.

**Response:**
```json
{
  "query_count": 42,
  "avg_latency_ms": 1250.5,
  "cache_hit_rate": 0.3571
}
```

---

## Query

### `POST /api/v1/query`

Execute an analytical SQL query against the event dataset.

**Headers:**
- `X-API-Key: <key>` (required)
- `Content-Type: application/json`

**Request:**
```json
{
  "sql": "SELECT action, COUNT(*) AS cnt FROM events GROUP BY action",
  "date_range": ["2024-01-01", "2024-01-07"],
  "limit": 1000
}
```

**Response:**
```json
{
  "query_id": "550e8400-e29b-41d4-a716-446655440000",
  "results": [
    {"action": "click", "cnt": 1234567},
    {"action": "view", "cnt": 987654}
  ],
  "rows_returned": 2,
  "execution_ms": 1823.4,
  "cache_hit": false,
  "s3_paths_scanned": [
    "s3://distributed-query-events/events/date=2024-01-01/hour=00/data.parquet"
  ]
}
```

**Error Codes:**
- `401` — Missing or invalid API key
- `422` — Malformed SQL or invalid request body
- `504` — Query timed out after 30 seconds

### `GET /api/v1/query/{query_id}`

Retrieve a previously cached query result by ID.

**Response:** Same as `POST /api/v1/query`

---

## Ingest

### `POST /api/v1/ingest/event`

Publish a single event to Kafka.

**Request:**
```json
{
  "event_id": "uuid",
  "timestamp": 1704067200000,
  "user_id": "user_42",
  "action": "click",
  "payload": "",
  "session_id": "sess-uuid",
  "metadata": {"platform": "web"}
}
```

**Response:**
```json
{"status": "accepted", "event_id": "uuid"}
```

### `POST /api/v1/ingest/batch`

Publish up to 1000 events in a single request. Events are serialized as a PyArrow IPC batch.

**Request:** Array of event objects (same schema as single event)

**Response:**
```json
{"status": "accepted", "count": 500}
```
