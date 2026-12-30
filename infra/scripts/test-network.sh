#!/usr/bin/env bash
# Runs test_network.py in a throwaway container on one pipeline's network, where a
# compromised job would sit. That network has no internet, so the probe is built first.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

store=$(docker compose ps -q s3-store)
[ -n "$store" ] || { echo "s3-store is not running"; exit 2; }
store_ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$store")

printf 'FROM python:3.12-slim\nRUN pip install -q --root-user-action=ignore grpcio==1.86.1\n' \
  | docker build -q -t strata-probe:local - >/dev/null

first=$(ls pipelines/*/pipeline.yaml | head -n 1)
network="lakehouse_pipe_$(basename "$(dirname "$first")")"

docker run --rm --network "$network" -v "$PWD/infra/scripts:/probe:ro" strata-probe:local \
  python /probe/test_network.py s3 "$store_ip" redpanda
