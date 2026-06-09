import time

import structlog
from confluent_kafka import Producer
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from ingestion.arrow_serializer import serialize_batch

log = structlog.get_logger(__name__)
router = APIRouter()


class IngestSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "event-logs"


_settings = IngestSettings()
_producer: Producer | None = None


def _get_producer() -> Producer:
    global _producer
    if _producer is None:
        _producer = Producer({"bootstrap.servers": _settings.kafka_bootstrap_servers})
    return _producer


class EventPayload(BaseModel):
    event_id: str
    timestamp: int
    user_id: str
    action: str
    payload: bytes = Field(default=b"")
    session_id: str
    metadata: dict[str, str] = Field(default_factory=dict)


@router.post("/ingest/event", status_code=202)
async def ingest_single_event(event: EventPayload) -> dict:
    producer = _get_producer()
    try:
        serialized = serialize_batch([event.model_dump()])
        producer.produce(
            topic=_settings.kafka_topic,
            value=serialized,
            callback=lambda err, msg: log.warning("kafka_produce_error", error=str(err)) if err else None,
        )
        producer.poll(0)
    except Exception as exc:
        log.error("ingest_single_error", error=str(exc))
        raise HTTPException(status_code=500, detail=f"Failed to publish event: {exc}") from exc

    return {"status": "accepted", "event_id": event.event_id}


@router.post("/ingest/batch", status_code=202)
async def ingest_batch(events: list[EventPayload]) -> dict:
    if len(events) > 1000:
        raise HTTPException(status_code=422, detail="Batch size exceeds maximum of 1000 events")

    producer = _get_producer()
    t0 = time.perf_counter()

    try:
        records = [e.model_dump() for e in events]
        serialized = serialize_batch(records)
        producer.produce(
            topic=_settings.kafka_topic,
            value=serialized,
            callback=lambda err, msg: log.warning("kafka_produce_error", error=str(err)) if err else None,
        )
        producer.flush(timeout=10)
    except Exception as exc:
        log.error("ingest_batch_error", error=str(exc))
        raise HTTPException(status_code=500, detail=f"Failed to publish batch: {exc}") from exc

    elapsed_ms = (time.perf_counter() - t0) * 1000
    log.info("ingest_batch_complete", count=len(events), elapsed_ms=round(elapsed_ms, 2))
    return {"status": "accepted", "count": len(events)}
