import asyncio
import time
import uuid

import structlog
from fastapi import APIRouter, HTTPException

from query.cache import (
    get_cached_result,
    increment_counter,
    make_cache_key,
    set_cached_result,
)
from query.duckdb_engine import execute_query
from query.query_optimizer import prune_partitions
from query.schemas import QueryRequest, QueryResponse
from storage.s3_reader import get_s3_paths

log = structlog.get_logger(__name__)
router = APIRouter()

_QUERY_TIMEOUT_SECONDS = 30.0


@router.post("/query", response_model=QueryResponse)
async def run_query(request: QueryRequest) -> QueryResponse:
    query_id = str(uuid.uuid4())
    cache_key = make_cache_key(request.sql, request.date_range)

    cached = get_cached_result(cache_key)
    if cached is not None:
        increment_counter("query_count")
        increment_counter("cache_hits")
        increment_counter("latency_sum", cached.get("execution_ms", 0))
        return QueryResponse(
            query_id=query_id,
            results=cached["results"],
            rows_returned=cached["rows_returned"],
            execution_ms=cached["execution_ms"],
            cache_hit=True,
            s3_paths_scanned=cached["s3_paths_scanned"],
        )

    all_paths = get_s3_paths(request.date_range)
    if not all_paths:
        return QueryResponse(
            query_id=query_id,
            results=[],
            rows_returned=0,
            execution_ms=0.0,
            cache_hit=False,
            s3_paths_scanned=[],
        )

    pruned_paths = prune_partitions(request.sql, all_paths)

    limited_sql = request.sql.rstrip().rstrip(";")
    if request.limit and "limit" not in limited_sql.lower():
        limited_sql = f"{limited_sql} LIMIT {request.limit}"

    t0 = time.perf_counter()
    try:
        results = await asyncio.wait_for(
            asyncio.get_event_loop().run_in_executor(
                None, execute_query, limited_sql, pruned_paths
            ),
            timeout=_QUERY_TIMEOUT_SECONDS,
        )
    except TimeoutError as exc:
        log.error("query_timeout", query_id=query_id, timeout=_QUERY_TIMEOUT_SECONDS)
        raise HTTPException(status_code=504, detail="Query timed out after 30 seconds") from exc
    except Exception as exc:
        log.error("query_execution_error", query_id=query_id, error=str(exc))
        raise HTTPException(status_code=422, detail=f"Query execution failed: {exc}") from exc

    execution_ms = (time.perf_counter() - t0) * 1000

    cache_payload = {
        "results": results,
        "rows_returned": len(results),
        "execution_ms": round(execution_ms, 2),
        "s3_paths_scanned": pruned_paths,
    }
    set_cached_result(cache_key, cache_payload)

    increment_counter("query_count")
    increment_counter("latency_sum", execution_ms)

    response = QueryResponse(
        query_id=query_id,
        results=results,
        rows_returned=len(results),
        execution_ms=round(execution_ms, 2),
        cache_hit=False,
        s3_paths_scanned=pruned_paths,
    )
    log.info("query_complete", query_id=query_id, rows=len(results), execution_ms=round(execution_ms, 2))
    return response


@router.get("/query/{query_id}", response_model=QueryResponse)
async def get_query_result(query_id: str) -> QueryResponse:
    cached = get_cached_result(f"qid:{query_id}")
    if cached is None:
        raise HTTPException(status_code=404, detail=f"No cached result for query_id={query_id}")
    return QueryResponse(
        query_id=query_id,
        results=cached["results"],
        rows_returned=cached["rows_returned"],
        execution_ms=cached["execution_ms"],
        cache_hit=True,
        s3_paths_scanned=cached["s3_paths_scanned"],
    )
