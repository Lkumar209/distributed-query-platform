import uuid

from pydantic import BaseModel, Field, field_validator


class QueryRequest(BaseModel):
    sql: str = Field(..., min_length=1, description="SQL query to execute against the events dataset")
    date_range: tuple[str, str] = Field(..., description="Date range as (start, end) in YYYY-MM-DD format")
    limit: int = Field(default=10000, ge=1, le=100000)

    @field_validator("date_range")
    @classmethod
    def validate_date_range(cls, v: tuple[str, str]) -> tuple[str, str]:
        import datetime
        fmt = "%Y-%m-%d"
        start, end = v
        try:
            s = datetime.datetime.strptime(start, fmt)
            e = datetime.datetime.strptime(end, fmt)
        except ValueError as exc:
            raise ValueError(f"date_range must be YYYY-MM-DD strings: {exc}") from exc
        if s > e:
            raise ValueError("start date must be <= end date")
        return v


class QueryResponse(BaseModel):
    query_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    results: list[dict]
    rows_returned: int
    execution_ms: float
    cache_hit: bool
    s3_paths_scanned: list[str]
