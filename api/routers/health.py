import structlog
from fastapi import APIRouter

import query.duckdb_engine as engine
from query.cache import get_metrics, get_redis

log = structlog.get_logger(__name__)
router = APIRouter()


@router.get("/health")
async def health_check() -> dict:
    duckdb_ok = False
    redis_ok = False
    kafka_ok = False

    try:
        conn = engine.get_connection()
        conn.execute("SELECT 1").fetchone()
        duckdb_ok = True
    except Exception as exc:
        log.warning("health_duckdb_fail", error=str(exc))

    try:
        r = get_redis()
        r.ping()
        redis_ok = True
    except Exception as exc:
        log.warning("health_redis_fail", error=str(exc))

    try:
        from confluent_kafka.admin import AdminClient

        from ingestion.config import settings as ingestion_settings
        admin = AdminClient({"bootstrap.servers": ingestion_settings.kafka_bootstrap_servers})
        meta = admin.list_topics(timeout=2)
        kafka_ok = meta is not None
    except Exception as exc:
        log.warning("health_kafka_fail", error=str(exc))

    return {
        "status": "ok" if (duckdb_ok and redis_ok) else "degraded",
        "duckdb": duckdb_ok,
        "redis": redis_ok,
        "kafka": kafka_ok,
    }


@router.get("/metrics")
async def get_metrics_endpoint() -> dict:
    return get_metrics()
