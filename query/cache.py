import hashlib
import json

import redis as redis_client
import structlog
from pydantic_settings import BaseSettings, SettingsConfigDict

log = structlog.get_logger(__name__)

_CACHE_TTL_SECONDS = 300  # 5 minutes


class CacheSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    redis_url: str = "redis://localhost:6379"


_settings = CacheSettings()
_redis: redis_client.Redis | None = None


def get_redis() -> redis_client.Redis:
    global _redis
    if _redis is None:
        _redis = redis_client.from_url(_settings.redis_url, decode_responses=True)
    return _redis


def make_cache_key(sql: str, date_range: tuple[str, str]) -> str:
    normalized = sql.strip().lower()
    payload = json.dumps({"sql": normalized, "date_range": list(date_range)}, sort_keys=True)
    return "query:" + hashlib.sha256(payload.encode()).hexdigest()


def get_cached_result(key: str) -> dict | None:
    try:
        r = get_redis()
        data = r.get(key)
        if data:
            log.info("cache_hit", key=key[:20])
            return json.loads(data)
    except Exception as exc:
        log.warning("cache_get_error", error=str(exc))
    return None


def set_cached_result(key: str, result: dict) -> None:
    try:
        r = get_redis()
        r.setex(key, _CACHE_TTL_SECONDS, json.dumps(result))
        log.info("cache_set", key=key[:20], ttl=_CACHE_TTL_SECONDS)
    except Exception as exc:
        log.warning("cache_set_error", error=str(exc))


def increment_counter(name: str, value: float = 1.0) -> None:
    try:
        r = get_redis()
        r.incrbyfloat(f"metrics:{name}", value)
    except Exception as exc:
        log.warning("metrics_increment_error", name=name, error=str(exc))


def get_metrics() -> dict:
    try:
        r = get_redis()
        query_count = float(r.get("metrics:query_count") or 0)
        latency_sum = float(r.get("metrics:latency_sum") or 0)
        cache_hits = float(r.get("metrics:cache_hits") or 0)
        avg_latency = (latency_sum / query_count) if query_count > 0 else 0.0
        cache_hit_rate = (cache_hits / query_count) if query_count > 0 else 0.0
        return {
            "query_count": int(query_count),
            "avg_latency_ms": round(avg_latency, 2),
            "cache_hit_rate": round(cache_hit_rate, 4),
        }
    except Exception as exc:
        log.warning("metrics_get_error", error=str(exc))
        return {"query_count": 0, "avg_latency_ms": 0.0, "cache_hit_rate": 0.0}
