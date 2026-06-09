import time
import uuid

from ingestion.arrow_serializer import deserialize_batch, serialize_batch


def _make_records(n: int) -> list[dict]:
    return [
        {
            "event_id": str(uuid.uuid4()),
            "timestamp": 1704067200000 + i * 1000,
            "user_id": f"user_{i}",
            "action": "click",
            "payload": b"data_" + str(i).encode(),
            "session_id": str(uuid.uuid4()),
            "metadata": {"k": "v"},
        }
        for i in range(n)
    ]


def test_round_trip_100_records():
    records = _make_records(100)
    serialized = serialize_batch(records)
    assert isinstance(serialized, bytes)
    assert len(serialized) > 0

    recovered = deserialize_batch(serialized)
    assert len(recovered) == 100


def test_round_trip_zero_data_loss():
    records = _make_records(100)
    recovered = deserialize_batch(serialize_batch(records))

    for orig, recv in zip(records, recovered, strict=False):
        assert recv["event_id"] == orig["event_id"]
        assert recv["timestamp"] == orig["timestamp"]
        assert recv["user_id"] == orig["user_id"]
        assert recv["action"] == orig["action"]
        assert recv["payload"] == orig["payload"]
        assert recv["session_id"] == orig["session_id"]
        assert dict(recv["metadata"]) == orig["metadata"]


def test_serialize_empty_returns_empty_bytes():
    assert serialize_batch([]) == b""


def test_deserialize_empty_bytes_returns_empty_list():
    assert deserialize_batch(b"") == []


def test_serialize_throughput():
    records = _make_records(10_000)
    t0 = time.perf_counter()
    for _ in range(5):
        serialize_batch(records)
    elapsed = time.perf_counter() - t0
    throughput = (10_000 * 5) / elapsed
    assert throughput > 10_000, f"Throughput too low: {throughput:.0f} records/s"


def test_metadata_round_trip():
    records = [{
        "event_id": "abc",
        "timestamp": 123,
        "user_id": "u1",
        "action": "click",
        "payload": b"",
        "session_id": "s1",
        "metadata": {"platform": "ios", "version": "2.0"},
    }]
    recovered = deserialize_batch(serialize_batch(records))
    assert recovered[0]["metadata"] == {"platform": "ios", "version": "2.0"}
