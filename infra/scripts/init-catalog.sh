#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
set -a; . ./.env; set +a
API=http://127.0.0.1:8181/api

TOKEN=$(curl -sf $API/catalog/v1/oauth/tokens -H "Polaris-Realm: default-realm" \
  -d grant_type=client_credentials -d client_id=root \
  -d client_secret="$POLARIS_SECRET" -d scope=PRINCIPAL_ROLE:ALL \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])')

call() { curl -s -o /dev/null -w "%{http_code}\n" -H "Authorization: Bearer $TOKEN" \
  -H "Polaris-Realm: default-realm" -H "Content-Type: application/json" "$@"; }

echo -n "create catalog: "
call -X POST $API/management/v1/catalogs -d '{"catalog":{
  "name":"lake","type":"INTERNAL",
  "properties":{"default-base-location":"s3://lakehouse/iceberg"},
  "storageConfigInfo":{"storageType":"S3",
    "allowedLocations":["s3://lakehouse/iceberg"],
    "endpoint":"http://s3:8333","endpointInternal":"http://s3:8333",
    "pathStyleAccess":true,"stsUnavailable":false,"kmsUnavailable":true,
    "roleArn":"arn:aws:iam::000000000000:role/polaris-iceberg"}}}'

echo -n "grant access: "
call -X PUT $API/management/v1/catalogs/lake/catalog-roles/catalog_admin/grants \
  -d '{"grant":{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}}'
