#!/usr/bin/env bash
# Control C-04. Starts a throwaway listener on every pipeline network, then probes from
# inside each pipeline's real job container.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

names=()
for config in pipelines/*/pipeline.yaml; do names+=("$(basename "$(dirname "$config")")"); done
[ "${#names[@]}" -ge 2 ] || { echo "need at least two pipelines"; exit 2; }

ip_of() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"; }
cleanup() { for n in "${names[@]}"; do docker rm -f "strata-listener-$n" >/dev/null 2>&1 || true; done; }
trap cleanup EXIT
cleanup

# These two are on one network each, so each has exactly one address.
database=$(docker compose ps -q postgres)
store=$(docker compose ps -q s3-store)
[ -n "$database" ] && [ -n "$store" ] || { echo "the platform is not running"; exit 2; }
database_ip=$(ip_of "$database")
store_ip=$(ip_of "$store")

declare -A listener
for n in "${names[@]}"; do
  docker run -d --name "strata-listener-$n" --network "lakehouse_pipe_$n" \
    python:3.12-slim python3 -m http.server 8000 >/dev/null
  listener[$n]=$(ip_of "strata-listener-$n")
done
sleep 2

# Without this, "no internet" would also pass on a laptop that is offline.
docker run --rm python:3.12-slim python3 -c \
  'import socket; socket.create_connection(("1.1.1.1", 443), timeout=5)' \
  || { echo "this machine has no internet; cannot test that jobs lack it"; exit 2; }

# Jobs must not be able to use any producer's way out.
proxies=()
for n in "${names[@]}"; do
  proxy=$(docker compose ps -q "egress-$n" 2>/dev/null) || proxy=""
  [ -z "$proxy" ] && continue
  ip=$(docker inspect -f "{{(index .NetworkSettings.Networks \"lakehouse_egress_$n\").IPAddress}}" "$proxy")
  proxies+=("deny:$n's egress proxy=$ip:3128")
done

status=0
for n in "${names[@]}"; do
  echo "== $n"
  targets=(allow=s3:8333 allow=polaris:8181 allow=redpanda:9092
           "deny:the database=$database_ip:5432"
           "deny:storage internals=$store_ip:8888"
           "deny:the internet=1.1.1.1:443" "${proxies[@]}")
  for other in "${names[@]}"; do
    # Reaching its own listener proves the listeners work and the refusals mean something.
    if [ "$other" = "$n" ]; then targets+=("allow:its own network=${listener[$other]}:8000")
    else targets+=("deny:$other's containers=${listener[$other]}:8000"); fi
  done
  docker compose -f "pipelines/$n/compose.yaml" run --rm -T --entrypoint python3 \
    -v "$PWD/infra/scripts:/probe:ro" spark /probe/test_segmentation.py "${targets[@]}" || status=1
done
exit $status
