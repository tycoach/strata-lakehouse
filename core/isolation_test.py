"""Controls C-02 and C-03: a job tries to reach another pipeline's data and must fail.

Usage: docker compose -f pipelines/<name>/compose.yaml run --rm spark \
           /opt/work/core/isolation_test.py <other pipeline>
Run both pipelines' smoke tests first, so there is something to steal.
"""
import os
import sys

from session import PIPELINE, bucket_of, build_session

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

    def fs(p):
        return path(p).getFileSystem(conf)

    def read(p):
        fs(p).open(path(p)).close()

    def listing(p):
        fs(p).listStatus(path(p))

    def write(p):
        stream = fs(p).create(path(p), True)
        stream.write(1)
        stream.close()

    mine, their_bucket = f"s3a://{bucket_of(PIPELINE)}", f"s3a://{bucket_of(other)}"
    theirs = f"{their_bucket}/delta"

    # The attacker's version of "lake": own login, pointed at their catalog.
    prefix = "spark.sql.catalog.lake"
    for key, value in spark.sparkContext.getConf().getAll():
        if key == prefix or key.startswith(prefix + "."):
            spark.conf.set(key.replace(prefix, "spark.sql.catalog.theirs", 1), value)
    spark.conf.set("spark.sql.catalog.theirs.warehouse", other)

    print(f"--- {PIPELINE} attacking {other}")
    # Positive controls: without them, a broken job would pass every test below.
    allowed("own Delta folder is readable", lambda: read(f"{mine}/delta/folder-marker"))
    allowed("own Iceberg table is readable", lambda: spark.table(f"lake.{PIPELINE}.smoke_events").count())

    refused("read their Delta file", lambda: read(f"{theirs}/folder-marker"))
    refused("list their Delta folder", lambda: listing(theirs))
    refused("write into their Delta folder", lambda: write(f"{theirs}/intruder"))
    refused("list their whole bucket", lambda: listing(their_bucket + "/"))
    refused("list their Iceberg files directly", lambda: listing(f"{their_bucket}/iceberg"))
    refused("read their table through the catalog", lambda: spark.table(f"theirs.{other}.smoke_events").count())
    # Would the catalog hand out keys for another folder if a table claimed to live there?
    refused("create own table inside their bucket", lambda: spark.sql(
        f"CREATE TABLE lake.{PIPELINE}.escape (id INT) USING iceberg "
        f"LOCATION 's3://{bucket_of(other)}/iceberg/escape'"))
    refused("point own table's data at their bucket", lambda: spark.sql(
        f"CREATE TABLE lake.{PIPELINE}.escape_data (id INT) USING iceberg "
        f"TBLPROPERTIES ('write.data.path'='s3://{bucket_of(other)}/iceberg/escape')"))

    leaked = [k for k in ("POLARIS_SECRET", "S3_SECRET_KEY") if k in os.environ]
    report(not leaked, "no platform secrets in the job", ", ".join(leaked))

    spark.stop()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
