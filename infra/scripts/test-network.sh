#!/usr/bin/env bash
# Runs test_network.py in a throwaway container on the data network only.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

store=$(docker compose ps -q s3-store)
[ -n "$store" ] || { echo "s3-store is not running"; exit 2; }
store_ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$store")

docker run --rm --network lakehouse_default -v "$PWD/infra/scripts:/probe:ro" python:3.12-slim \
  sh -c "pip install -q --root-user-action=ignore grpcio==1.86.1 && python /probe/test_network.py s3 $store_ip redpanda"
