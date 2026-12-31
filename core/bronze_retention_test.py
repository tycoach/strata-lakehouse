"""The retention step deletes old rows and their files. Uses a throwaway table."""
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

import bronze
from session import PIPELINE, bucket_of, build_session


def main() -> None:
    spark = build_session("retention-test")
    path = f"s3a://{bucket_of(PIPELINE)}/delta/_retention_test"
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    filesystem.delete(hadoop_path, True)  # left by an earlier run
    bronze.create_table(spark, path)

    now = datetime.now(timezone.utc).strftime("%Y-%m-%d-%H")
    rows = spark.createDataFrame(
        [("old", "2000-01-01-00"), ("new", now)], "event_key string, ingest_hour string")
    columns = [c for c in spark.read.format("delta").load(path).columns if c not in rows.columns]
    for column in columns:
        kind = spark.read.format("delta").load(path).schema[column].dataType
        rows = rows.withColumn(column, F.lit(None).cast(kind))
    rows.write.format("delta").mode("append").save(path)
    old_folder = spark._jvm.org.apache.hadoop.fs.Path(f"{path}/ingest_hour=2000-01-01-00")

    def old_files() -> int:
        return len(filesystem.listStatus(old_folder)) if filesystem.exists(old_folder) else 0

    before = old_files()
    # Zero hours of grace for removed files, so the test does not have to wait.
    # Delta refuses that unless told otherwise; safe on a throwaway table.
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    bronze.maintain(spark, path, 24, vacuum_hours=0)
    left = [r.event_key for r in spark.read.format("delta").load(path).collect()]

    ok_rows, ok_files = left == ["new"], before > 0 and old_files() == 0
    print(f"{'PASS' if ok_rows else 'FAIL'}  old rows are deleted, recent rows kept ({left})")
    print(f"{'PASS' if ok_files else 'FAIL'}  their files are removed ({before} before, {old_files()} after)")
    filesystem.delete(hadoop_path, True)
    spark.stop()
    sys.exit(0 if ok_rows and ok_files else 1)


if __name__ == "__main__":
    main()
