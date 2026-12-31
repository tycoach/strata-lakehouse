"""Stream a pipeline's raw topic into its Bronze Delta table, and keep it small.

Every event is stored exactly as received. The checkpoint records broker offsets
together with the Delta commit, so a restart neither skips nor repeats them.
Rows are kept for bronze_retention_hours, then deleted and their files removed.

Run only one of these per pipeline: it is the table's single writer.
"""
import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from session import PIPELINE, bucket_of, build_session

CONFIG = Path("/etc/strata/pipeline.yaml")
TRIGGER = "30 seconds"
MAX_EVENTS_PER_BATCH = 100_000  # bounds memory while catching up after a break
MAINTENANCE_EVERY_SECONDS = 3600
VACUUM_HOURS = 1  # how long a deleted file survives, for readers still using it
HOUR_FORMAT = "yyyy-MM-dd-HH"


def table_path() -> str:
    return f"s3a://{bucket_of(PIPELINE)}/delta/bronze/events"


def checkpoint_path() -> str:
    return f"s3a://{bucket_of(PIPELINE)}/delta/checkpoints/bronze"


def retention_hours(config: str) -> int:
    found = re.search(r"^bronze_retention_hours:\s*([1-9]\d*)\s*(?:#.*)?$", config, re.MULTILINE)
    if not found:
        raise SystemExit("pipeline.yaml needs bronze_retention_hours")
    return int(found.group(1))


def cutoff(now: datetime, hours: int) -> str:
    """Partitions before this hour are older than the retention period."""
    return (now.astimezone(timezone.utc) - timedelta(hours=hours)).strftime("%Y-%m-%d-%H")


def to_bronze(events: DataFrame) -> DataFrame:
    """Kafka records to Bronze rows. Nothing is parsed or filtered here."""
    return events.select(
        F.col("key").cast("string").alias("event_key"),
        F.col("value").cast("string").alias("payload"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_time"),
        F.current_timestamp().alias("ingested_at"),
        F.date_format(F.current_timestamp(), HOUR_FORMAT).alias("ingest_hour"),
    )


def create_table(spark: SparkSession, path: str) -> None:
    from delta.tables import DeltaTable

    (
        DeltaTable.createIfNotExists(spark)
        .location(path)
        .addColumn("event_key", "STRING")
        .addColumn("payload", "STRING")
        .addColumn("kafka_partition", "INT")
        .addColumn("kafka_offset", "BIGINT")
        .addColumn("kafka_time", "TIMESTAMP")
        .addColumn("ingested_at", "TIMESTAMP")
        .addColumn("ingest_hour", "STRING")
        .partitionedBy("ingest_hour")
        .property("delta.logRetentionDuration", "interval 1 day")
        .property("delta.deletedFileRetentionDuration", f"interval {VACUUM_HOURS} hours")
        .execute()
    )


def maintain(spark: SparkSession, path: str, hours: int, vacuum_hours: int | None = None) -> None:
    """Delete whole old partitions, then remove the files nothing refers to."""
    from delta.tables import DeltaTable

    started = time.monotonic()
    table = DeltaTable.forPath(spark, path)
    oldest = cutoff(datetime.now(timezone.utc), hours)
    table.delete(F.col("ingest_hour") < oldest)
    # With no argument, Delta uses the table's deletedFileRetentionDuration.
    if vacuum_hours is None:
        table.vacuum()
    else:
        table.vacuum(vacuum_hours)
    print(f"bronze maintenance: removed partitions before {oldest} "
          f"in {time.monotonic() - started:.0f}s", flush=True)


def kafka_stream(spark: SparkSession) -> DataFrame:
    env = os.environ
    login = (
        "org.apache.kafka.common.security.scram.ScramLoginModule required "
        f'username="{env["KAFKA_USER"]}" password="{env["KAFKA_PASSWORD"]}";'
    )
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "redpanda:9092")
        .option("kafka.security.protocol", "SASL_PLAINTEXT")
        .option("kafka.sasl.mechanism", "SCRAM-SHA-256")
        .option("kafka.sasl.jaas.config", login)
        .option("subscribe", f"{PIPELINE}.raw")
        # The broker only accepts this pipeline's own group names.
        .option("groupIdPrefix", f"{PIPELINE}.bronze")
        .option("startingOffsets", "earliest")  # first run only; then the checkpoint
        .option("maxOffsetsPerTrigger", MAX_EVENTS_PER_BATCH)
        # The broker may have expired old events during a long stop. Carry on;
        # bronze_check.py reports the gap in the offsets.
        .option("failOnDataLoss", "false")
        .load()
    )


def report(progress: dict | None) -> None:
    if not progress:
        return
    source = (progress.get("sources") or [{}])[0]
    behind = (source.get("metrics") or {}).get("maxOffsetsBehindLatest", "?")
    took = progress.get("durationMs", {}).get("triggerExecution", 0) / 1000
    print(f"bronze batch {progress.get('batchId')}: {progress.get('numInputRows')} events "
          f"in {took:.1f}s, behind {behind} offsets", flush=True)


def main() -> None:
    hours = retention_hours(CONFIG.read_text())
    spark = build_session("bronze")
    path = table_path()
    create_table(spark, path)
    maintain(spark, path, hours)
    query = (
        to_bronze(kafka_stream(spark))
        .coalesce(1)  # one file per batch, not one per broker partition
        .writeStream.format("delta")
        .outputMode("append")
        .partitionBy("ingest_hour")
        .option("checkpointLocation", checkpoint_path())
        .trigger(processingTime=TRIGGER)
        .start(path)
    )
    due = time.monotonic() + MAINTENANCE_EVERY_SECONDS
    while query.isActive:
        query.awaitTermination(30)
        report(query.lastProgress)
        if time.monotonic() >= due:
            maintain(spark, path, hours)
            due = time.monotonic() + MAINTENANCE_EVERY_SECONDS
    query.awaitTermination()  # raises the error that stopped the stream


if __name__ == "__main__":
    main()
