import datetime

import structlog
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BinaryType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from ingestion.config import settings
from ingestion.dynamo_sink import write_aggregates
from storage.s3_writer import write_parquet_partition

log = structlog.get_logger(__name__)

EVENT_SPARK_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("timestamp", LongType(), True),
    StructField("user_id", StringType(), True),
    StructField("action", StringType(), True),
    StructField("payload", BinaryType(), True),
    StructField("session_id", StringType(), True),
    StructField("metadata", MapType(StringType(), StringType()), True),
])


def _create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("DistributedQueryIngestion")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.261,"
            "org.apache.hadoop:hadoop-aws:3.3.4",
        )
        .config("spark.hadoop.fs.s3a.endpoint", settings.aws_endpoint_url)
        .config("spark.hadoop.fs.s3a.access.key", settings.aws_access_key_id)
        .config("spark.hadoop.fs.s3a.secret.key", settings.aws_secret_access_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


def _process_micro_batch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    log.info("spark_micro_batch", batch_id=batch_id, count=batch_df.count())

    ts_col = F.from_unixtime(F.col("timestamp") / 1000).cast("timestamp")
    batch_with_ts = batch_df.withColumn("event_ts", ts_col)

    aggregated = (
        batch_with_ts
        .groupBy(
            "user_id",
            F.window("event_ts", "1 minute").alias("window"),
        )
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.length(F.col("payload"))).alias("payload_size_sum"),
        )
        .select(
            "user_id",
            F.col("window.start").cast("string").alias("window_start"),
            F.col("window.end").cast("string").alias("window_end"),
            "event_count",
            "payload_size_sum",
        )
    )

    agg_records = [row.asDict() for row in aggregated.collect()]
    if agg_records:
        write_aggregates(agg_records)

    import pyarrow as pa

    now = datetime.datetime.utcnow()
    date_str = now.strftime("%Y-%m-%d")
    hour_str = now.strftime("%H")

    pandas_df = batch_df.drop("metadata").toPandas()
    arrow_table = pa.Table.from_pandas(pandas_df, preserve_index=False)
    write_parquet_partition(arrow_table, date_str, hour_str)


def run_streaming_job() -> None:
    spark = _create_spark_session()
    log.info("spark_session_created")

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.kafka_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_stream = raw_stream.select(
        F.from_json(
            F.col("value").cast("string"),
            EVENT_SPARK_SCHEMA,
        ).alias("data")
    ).select("data.*")

    query = (
        parsed_stream.writeStream
        .foreachBatch(_process_micro_batch)
        .option("checkpointLocation", settings.spark_checkpoint_dir)
        .trigger(processingTime="30 seconds")
        .start()
    )

    log.info("spark_streaming_started")
    query.awaitTermination()


if __name__ == "__main__":
    run_streaming_job()
