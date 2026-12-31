#!/usr/bin/env bash
# Creates one bucket per pipeline and sets its quota. Safe to rerun, and rerun it after
# changing storage_quota_mb.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

s3() { docker compose run --rm -T awscli s3api "$@" >/dev/null; }
# The storage admin shell is only reachable from inside the storage network.
admin_shell() {
  docker compose exec -T s3-store weed shell -master=s3-store:9333 -filer=s3-store:8888
}
# Name and quota come from the same code the other setup scripts use.
settings() {
  python3 -c 'import sys; sys.path.insert(0, "infra/scripts"); import polaris as p
for n in p.pipelines(): print(n, p.bucket(n), p.quota_mb(n))'
}

# Read on file descriptor 3: the docker commands below would otherwise consume the list.
list=$(settings)
while read -r -u 3 name bucket quota; do
  s3 head-bucket --bucket "$bucket" 2>/dev/null || s3 create-bucket --bucket "$bucket"
  # A marker object makes the folder exist, so Spark never has to look above it.
  s3 put-object --bucket "$bucket" --key delta/folder-marker
  result=$(echo "s3.bucket.quota -name=$bucket -op=set -sizeMB=$quota" | admin_shell 2>&1)
  grep -q "updated quota" <<<"$result" || { echo "quota not set on $bucket: $result"; exit 1; }
  echo "storage ready: $bucket (quota ${quota} MB)"
done 3<<<"$list"
