#!/usr/bin/env bash
# Control C-12: a pipeline over its quota is stopped, cannot lift the limit, and does not
# affect another pipeline. Lowers one quota for a few minutes, then restores it.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
set -a; . ./.env; set +a
S3=http://127.0.0.1:8333

names=(); for c in pipelines/*/pipeline.yaml; do names+=("$(basename "$(dirname "$c")")"); done
[ "${#names[@]}" -ge 2 ] || { echo "need at least two pipelines"; exit 2; }
mine=${names[0]} other=${names[1]}
bucket="lake-${mine//_/-}" other_bucket="lake-${other//_/-}"

# as PIPELINE curl-args...: a signed request with that pipeline's keys. Prints the status.
as() {
  local upper=${1^^}; shift
  local key="PIPELINE_${upper}_S3_ACCESS_KEY" secret="PIPELINE_${upper}_S3_SECRET_KEY"
  curl -s -o /dev/null -w "%{http_code}" --max-time 60 --aws-sigv4 "aws:amz:us-east-1:s3" \
    -H "x-amz-content-sha256: UNSIGNED-PAYLOAD" \
    -K <(printf 'user = "%s:%s"\n' "${!key}" "${!secret}") "$@"
}

failures=0
expect() {  # expect LABEL WANTED ACTUAL
  if [[ "$3" =~ ^($2)$ ]]; then echo "PASS  $1"; else echo "FAIL  $1 (got $3)"; failures=1; fi
}

set_quota() {
  echo "s3.bucket.quota -name=$bucket -op=set -sizeMB=$1" \
    | docker compose exec -T s3-store weed shell -master=s3-store:9333 -filer=s3-store:8888 >/dev/null 2>&1
}

payload=$(mktemp); head -c 3000000 /dev/urandom >"$payload"
restore() {
  as "$mine" -X DELETE "$S3/$bucket/delta/_quota_probe" >/dev/null || true
  set_quota "$(python3 -c 'import sys; sys.path.insert(0, "infra/scripts"); import polaris as p; print(p.quota_mb(sys.argv[1]))' "$mine")" || echo "WARNING: rerun init-storage.sh to restore the quota"
  rm -f "$payload"
  # The bucket stays blocked until the next check, so wait: later jobs must not hit it.
  for _ in $(seq 36); do
    if [ "$(as "$mine" -X PUT --data-binary x "$S3/$bucket/delta/_quota_restored")" = 200 ]; then
      as "$mine" -X DELETE "$S3/$bucket/delta/_quota_restored" >/dev/null
      echo "quota restored, writes work again"; return
    fi
    sleep 5
  done
  echo "WARNING: $bucket is still read-only; rerun init-storage.sh"
}
trap restore EXIT

expect "writes under quota succeed" 200 \
  "$(as "$mine" -T "$payload" "$S3/$bucket/delta/_quota_probe")"
set_quota 1  # the bucket is now over it

for action in PUT DELETE; do
  expect "pipeline cannot $action its own quota" 403 \
    "$(as "$mine" -X $action "$S3/$bucket?seaweedfs-quota=" \
       -d '<BucketQuota><Size>999999999999</Size></BucketQuota>')"
done

echo "waiting for the quota check (up to 3 minutes)"
status=200
for _ in $(seq 36); do
  status=$(as "$mine" -X PUT --data-binary x "$S3/$bucket/delta/_quota_small")
  [ "$status" = 200 ] || break
  sleep 5
done
expect "writes over quota are refused" 403 "$status"
expect "reads still work" 200 "$(as "$mine" "$S3/$bucket/delta/folder-marker")"
expect "the other pipeline can still write" 200 \
  "$(as "$other" -X PUT --data-binary x "$S3/$other_bucket/delta/_quota_probe")"
as "$other" -X DELETE "$S3/$other_bucket/delta/_quota_probe" >/dev/null
expect "deletes still work, so the pipeline can recover" "200|204" \
  "$(as "$mine" -X DELETE "$S3/$bucket/delta/_quota_probe")"
as "$mine" -X DELETE "$S3/$bucket/delta/_quota_small" >/dev/null
exit $failures
