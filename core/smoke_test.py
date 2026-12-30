"""One Delta table and one Iceberg table, written and read back as one pipeline.

Safe to rerun: both tables are replaced each time.
"""
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from session import PIPELINE, bucket_of, build_session

DELTA_PATH = f"s3a://{bucket_of(PIPELINE)}/delta/_smoke"
ICEBERG_TABLE = f"lake.{PIPELINE}.smoke_events"


def check_delta(spark: SparkSession) -> None:
    rows = spark.createDataFrame([(1, "new"), (2, "new"), (3, "new")], "id int, status string")
    rows.write.format("delta").mode("overwrite").save(DELTA_PATH)

    # MERGE is what Silver will depend on: update id 3, insert id 4.
    changes = spark.createDataFrame([(3, "updated"), (4, "new")], "id int, status string")
    (
        DeltaTable.forPath(spark, DELTA_PATH).alias("t")
        .merge(changes.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    result = {r.id: r.status for r in spark.read.format("delta").load(DELTA_PATH).collect()}
    expected = {1: "new", 2: "new", 3: "updated", 4: "new"}
    assert result == expected, f"Delta mismatch: {result}"


def check_iceberg(spark: SparkSession) -> None:
    spark.range(100).writeTo(ICEBERG_TABLE).using("iceberg").createOrReplace()

    count = spark.table(ICEBERG_TABLE).count()
    assert count == 100, f"Iceberg row count was {count}"


def main() -> None:
    spark = build_session("smoke-test")
    check_delta(spark)
    print("PASS delta: write, merge, read")
    check_iceberg(spark)
    print("PASS iceberg: catalog, write, read")
    spark.stop()


if __name__ == "__main__":
    main()