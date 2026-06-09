import time

import pyarrow as pa
import pyarrow.ipc as ipc
import structlog

log = structlog.get_logger(__name__)

EVENT_SCHEMA = pa.schema([
    pa.field("event_id", pa.string()),
    pa.field("timestamp", pa.int64()),
    pa.field("user_id", pa.string()),
    pa.field("action", pa.string()),
    pa.field("payload", pa.large_binary()),
    pa.field("session_id", pa.string()),
    pa.field("metadata", pa.map_(pa.string(), pa.string())),
])


def serialize_batch(records: list[dict]) -> bytes:
    if not records:
        return b""

    t0 = time.perf_counter()

    arrays = [
        pa.array([r.get("event_id", "") for r in records], type=pa.string()),
        pa.array([r.get("timestamp", 0) for r in records], type=pa.int64()),
        pa.array([r.get("user_id", "") for r in records], type=pa.string()),
        pa.array([r.get("action", "") for r in records], type=pa.string()),
        pa.array(
            [r.get("payload", b"") for r in records],
            type=pa.large_binary(),
        ),
        pa.array([r.get("session_id", "") for r in records], type=pa.string()),
        pa.array(
            [list(r.get("metadata", {}).items()) for r in records],
            type=pa.map_(pa.string(), pa.string()),
        ),
    ]

    batch = pa.record_batch(arrays, schema=EVENT_SCHEMA)
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    result = sink.getvalue().to_pybytes()

    elapsed = time.perf_counter() - t0
    throughput = len(records) / elapsed if elapsed > 0 else float("inf")
    log.info("arrow_serialize", records=len(records), bytes=len(result), throughput_rps=round(throughput))
    return result


def deserialize_batch(data: bytes) -> list[dict]:
    if not data:
        return []

    reader = ipc.open_stream(pa.py_buffer(data))
    rows: list[dict] = []
    for batch in reader:
        for i in range(batch.num_rows):
            row = {}
            for col in batch.schema.names:
                val = batch.column(col)[i].as_py()
                if col == "metadata" and val is not None:
                    val = dict(val)
                row[col] = val
            rows.append(row)
    return rows
