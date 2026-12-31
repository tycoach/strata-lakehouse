"""Is the Bronze table complete, current and small? Read only."""
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from bronze import table_path
from session import build_session


def main() -> None:
    spark = build_session("bronze-check")
    path = table_path()
    # Pin one version, so every figure describes the same data while the stream writes.
    version = DeltaTable.forPath(spark, path).history(1).collect()[0]["version"]
    rows = spark.read.format("delta").option("versionAsOf", version).load(path)
    total, keys, newest, age = rows.agg(
        F.count("*"),
        F.countDistinct("event_key"),
        F.max("kafka_time"),
        F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp(F.max("kafka_time")),
    ).collect()[0]
    if not total:
        sys.exit("Bronze is empty")

    # Offsets are consecutive in the topic, so any hole means events were not stored.
    partitions = rows.groupBy("kafka_partition").agg(
        F.min("kafka_offset").alias("first"),
        F.max("kafka_offset").alias("last"),
        F.count("*").alias("rows"),
        F.countDistinct("kafka_offset").alias("offsets"),
    ).orderBy("kafka_partition").collect()
    missing = sum(p["last"] - p["first"] + 1 - p["offsets"] for p in partitions)
    repeated = sum(p["rows"] - p["offsets"] for p in partitions)
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0]

    print(f"rows {total}, distinct event ids {keys}")
    for p in partitions:
        print(f"  partition {p['kafka_partition']}: offsets {p['first']} to {p['last']}")
    print(f"newest event {newest} UTC ({age}s ago)")
    print(f"current files {detail['numFiles']}, {detail['sizeInBytes'] / 1e6:.0f} MB, "
          f"{detail['sizeInBytes'] / total:.0f} bytes per event")
    print(f"{'PASS' if not missing else 'FAIL'}  no offsets missing ({missing})")
    print(f"{'PASS' if not repeated else 'FAIL'}  no offset stored twice ({repeated})")
    spark.stop()
    sys.exit(1 if missing or repeated else 0)


if __name__ == "__main__":
    main()
