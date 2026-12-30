"""Spark session for one pipeline. The pipeline comes from the job's env file."""
import os
import sys

from pyspark.sql import SparkSession

PIPELINE = os.environ.get("PIPELINE")
if not PIPELINE:
    sys.exit("No pipeline selected. Run jobs with: docker compose -f pipelines/<name>/compose.yaml run ...")


def bucket_of(pipeline: str) -> str:
    """Same naming rule as infra/scripts/polaris.py."""
    return f"lake-{pipeline.replace('_', '-')}"


def build_session(app: str) -> SparkSession:
    # In code, not spark-defaults.conf: one is a secret, the other differs per pipeline.
    credential = f"{os.environ['POLARIS_CLIENT_ID']}:{os.environ['POLARIS_CLIENT_SECRET']}"
    return (
        SparkSession.builder.appName(f"{PIPELINE}-{app}")
        .config("spark.sql.catalog.lake.credential", credential)
        .config("spark.sql.catalog.lake.warehouse", PIPELINE)
        .getOrCreate()
    )
