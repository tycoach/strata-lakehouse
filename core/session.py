"""Spark session for one pipeline. The pipeline comes from the job's env file."""
import os
import sys

from pyspark.sql import SparkSession

PIPELINE = os.environ.get("PIPELINE")
if not PIPELINE:
    sys.exit("No pipeline selected. Run jobs with: docker compose -f pipelines/<name>/compose.yaml run ...")


def build_session(app: str) -> SparkSession:
    # The only setting that lives in code, because it is a secret.
    credential = f"{os.environ['POLARIS_CLIENT_ID']}:{os.environ['POLARIS_CLIENT_SECRET']}"
    return (
        SparkSession.builder.appName(f"{PIPELINE}-{app}")
        .config("spark.sql.catalog.lake.credential", credential)
        .getOrCreate()
    )
