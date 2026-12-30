#!/usr/bin/env bash
# Creates one Iceberg catalog per pipeline, tied to that pipeline's bucket and storage role.
# Safe to rerun. Secrets reach curl through stdin or a pipe, never its command line.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
set -a; . ./.env; set +a
API=http://127.0.0.1:8181/api

# The catalog takes a little while to answer after its container starts.
TOKEN=$(printf %s "$POLARIS_SECRET" \
  | curl -sf --retry 30 --retry-delay 2 --retry-all-errors --max-time 30 \
      $API/catalog/v1/oauth/tokens -H "Polaris-Realm: default-realm" \
      -d grant_type=client_credentials -d client_id=root -d scope=PRINCIPAL_ROLE:ALL \
      --data-urlencode client_secret@- \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])')

# send METHOD URL BODY: succeed on 200, 201 or 409 (already exists), otherwise stop.
send() {
  local status
  status=$(curl -s -o /dev/null -w "%{http_code}" --max-time 30 -X "$1" "$2" \
    -H @<(printf 'Authorization: Bearer %s\n' "$TOKEN") \
    -H "Polaris-Realm: default-realm" -H "Content-Type: application/json" -d "$3")
  case "$status" in
    200|201|409) echo "$status" ;;
    *) echo "$status from $1 $2"; exit 1 ;;
  esac
}

for config in pipelines/*/pipeline.yaml; do
  name=$(basename "$(dirname "$config")")
  bucket="lake-${name//_/-}"
  echo -n "catalog $name: "
  send POST $API/management/v1/catalogs '{"catalog":{
    "name":"'"$name"'","type":"INTERNAL",
    "properties":{"default-base-location":"s3://'"$bucket"'/iceberg"},
    "storageConfigInfo":{"storageType":"S3",
      "allowedLocations":["s3://'"$bucket"'/iceberg"],
      "endpoint":"http://s3:8333","endpointInternal":"http://s3:8333",
      "pathStyleAccess":true,"stsUnavailable":false,"kmsUnavailable":true,
      "roleArn":"arn:aws:iam::000000000000:role/iceberg-'"$name"'"}}}'
  echo -n "  root may manage it: "
  send PUT $API/management/v1/catalogs/"$name"/catalog-roles/catalog_admin/grants \
    '{"grant":{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}}'
done
