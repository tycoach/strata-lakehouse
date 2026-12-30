"""Controls C-02 and C-03: a job tries to reach another pipeline's data and must fail.

Usage: docker compose -f pipelines/<name>/compose.yaml run --rm spark \
           /opt/work/core/isolation_test.py <other pipeline>
Run both pipelines' smoke tests first, so there is something to steal.
"""
import os
import sys

from session import PIPELINE, build_session

# A refusal counts only if it is a permission error. Anything else (typo, missing table,
# network fault) would otherwise look like good security.
DENIED = ("accessdenied", "access denied", "forbidden", "not authorized", "status code: 403")
failures = 0


def report(ok: bool, label: str, detail: str = "") -> None:
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}" + (f" ({detail})" if detail else ""), flush=True)


def allowed(label, action) -> None:
    try:
        action()
        report(True, label)
    except Exception as error:
        report(False, label, str(error).splitlines()[0][:200])


def refused(label, action) -> None:
    try:
        action()
        report(False, label, "it was allowed")
    except Exception as error:
        text = str(error).lower()
        ok = any(word in text for word in DENIED)
        report(ok, label, "" if ok else f"unexpected error: {str(error).splitlines()[0][:200]}")


def main() -> None:
    if len(sys.argv) != 2 or sys.argv[1] == PIPELINE:
        sys.exit("Name one other pipeline to attack.")
    other = sys.argv[1]
    spark = build_session("isolation-test")
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()

    def path(p):
        return jvm.org.apache.hadoop.fs.Path(p)

    def fs():
        return path("s3a://lakehouse/").getFileSystem(conf)

    def read(p):
        fs().open(path(p)).close()

    def listing(p):
        fs().listStatus(path(p))

    def write(p):
        stream = fs().create(path(p), True)
        stream.write(1)
        stream.close()

    theirs = f"s3a://lakehouse/delta/{other}"

    print(f"--- {PIPELINE} attacking {other}")
    # Positive controls: without them, a broken job would pass every test below.
    allowed("own Delta folder is readable", lambda: read(f"s3a://lakehouse/delta/{PIPELINE}/folder-marker"))
    allowed("own Iceberg table is readable", lambda: spark.table(f"lake.{PIPELINE}.smoke_events").count())

    refused("read their Delta file", lambda: read(f"{theirs}/folder-marker"))
    refused("list their Delta folder", lambda: listing(theirs))
    refused("write into their Delta folder", lambda: write(f"{theirs}/intruder"))
    refused("list their Iceberg files directly", lambda: listing(f"s3a://lakehouse/iceberg/{other}"))
    refused("read their table through the catalog", lambda: spark.table(f"lake.{other}.smoke_events").count())
    # Would the catalog hand out keys for another folder if a table claimed to live there?
    refused("create own table inside their folder", lambda: spark.sql(
        f"CREATE TABLE lake.{PIPELINE}.escape (id INT) USING iceberg "
        f"LOCATION 's3://lakehouse/iceberg/{other}/escape'"))
    refused("point own table's data at their folder", lambda: spark.sql(
        f"CREATE TABLE lake.{PIPELINE}.escape_data (id INT) USING iceberg "
        f"TBLPROPERTIES ('write.data.path'='s3://lakehouse/iceberg/{other}/escape')"))

    leaked = [k for k in ("POLARIS_SECRET", "S3_SECRET_KEY") if k in os.environ]
    report(not leaked, "no platform secrets in the job", ", ".join(leaked))

    spark.stop()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
