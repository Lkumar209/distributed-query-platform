from pydantic_settings import BaseSettings, SettingsConfigDict


class IngestionSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "event-logs"
    kafka_group_id: str = "distributed-query-consumer"
    kafka_batch_size: int = 1000
    kafka_poll_timeout_ms: float = 1.0

    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"
    aws_default_region: str = "us-east-1"
    aws_endpoint_url: str = "http://localhost:4566"

    s3_bucket: str = "distributed-query-events"
    dynamo_table: str = "event-aggregates"

    spark_checkpoint_dir: str = "/tmp/spark-checkpoints"


settings = IngestionSettings()
