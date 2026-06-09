import pyarrow as pa

EVENT_PARQUET_SCHEMA = pa.schema([
    pa.field("event_id", pa.string()),
    pa.field("timestamp", pa.int64()),
    pa.field("user_id", pa.string()),
    pa.field("action", pa.string()),
    pa.field("payload", pa.large_binary()),
    pa.field("session_id", pa.string()),
])
