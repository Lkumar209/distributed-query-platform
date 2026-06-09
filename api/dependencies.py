from typing import Annotated

import redis as redis_client
from fastapi import Header, HTTPException

import query.duckdb_engine as engine
from query.cache import get_redis


def get_duckdb():
    return engine.get_connection()


def get_redis_client() -> redis_client.Redis:
    return get_redis()


async def require_api_key(x_api_key: Annotated[str | None, Header()] = None) -> str:
    import os
    expected = os.environ.get("API_KEY", "dev-secret-key")
    if x_api_key != expected:
        raise HTTPException(status_code=401, detail="Invalid or missing API key")
    return x_api_key
