import os
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

import query.duckdb_engine as duckdb_engine
from api.middleware.auth import APIKeyMiddleware
from api.middleware.logging import StructuredLoggingMiddleware
from api.routers import health, ingest, query

structlog.configure(
    processors=[
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer(),
    ],
    wrapper_class=structlog.make_filtering_bound_logger(20),
    context_class=dict,
    logger_factory=structlog.PrintLoggerFactory(),
)

log = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("startup_begin")

    try:
        conn = duckdb_engine.get_connection()
        conn.execute("SELECT 1").fetchone()
        log.info("duckdb_ready")
    except Exception as exc:
        log.error("duckdb_startup_failed", error=str(exc))

    try:
        from query.cache import get_redis
        r = get_redis()
        r.ping()
        log.info("redis_ready")
    except Exception as exc:
        log.warning("redis_startup_failed", error=str(exc))

    try:
        import boto3
        s3 = boto3.client(
            "s3",
            endpoint_url=os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566"),
            aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
            aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
            region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        )
        bucket = os.environ.get("S3_BUCKET", "distributed-query-events")
        s3.head_bucket(Bucket=bucket)
        log.info("s3_ready", bucket=bucket)
    except Exception as exc:
        log.warning("s3_startup_failed", error=str(exc))

    log.info("startup_complete")
    yield

    duckdb_engine.close()
    log.info("shutdown_complete")


app = FastAPI(
    title="DistributedQuery Platform",
    description="High-performance analytical query platform over S3 Parquet via DuckDB",
    version="0.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(StructuredLoggingMiddleware)
app.add_middleware(APIKeyMiddleware)

app.include_router(health.router, tags=["Health"])
app.include_router(query.router, prefix="/api/v1", tags=["Query"])
app.include_router(ingest.router, prefix="/api/v1", tags=["Ingest"])


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("api.main:app", host="0.0.0.0", port=8000, reload=False)
