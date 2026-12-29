#!/usr/bin/env bash
# Creates the bucket and one Delta folder per pipeline. Safe to rerun.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

s3() { docker compose run --rm -T awscli s3api "$@" >/dev/null; }

s3 head-bucket --bucket lakehouse 2>/dev/null || s3 create-bucket --bucket lakehouse

# A marker object makes each folder exist, so Spark never has to look above it.
for config in pipelines/*/pipeline.yaml; do
  name=$(basename "$(dirname "$config")")
  s3 put-object --bucket lakehouse --key "delta/$name/folder-marker"
  echo "storage ready: delta/$name/"
done
