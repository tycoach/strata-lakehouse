#!/usr/bin/env bash
# Control C-13. Probes from inside each producer's real container, where an attacker
# who broke the parser would sit.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

database=$(docker compose ps -q postgres)
[ -n "$database" ] || { echo "the platform is not running"; exit 2; }
database_ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$database")

status=0
tested=0
for config in pipelines/*/pipeline.yaml; do
  n=$(basename "$(dirname "$config")")
  hosts=$(python3 -c 'import sys; sys.path.insert(0, "infra/scripts"); import polaris as p; print(*p.egress_hosts(sys.argv[1]))' "$n")
  [ -n "$hosts" ] || continue
  tested=1
  echo "== $n"
  # shellcheck disable=SC2086  # one argument per host
  docker compose -f "pipelines/$n/compose.yaml" run --rm -T --no-deps --entrypoint python3 \
    -v "$PWD/infra/scripts:/probe:ro" producer -B /probe/test_egress.py "$database_ip" $hosts || status=1
done
[ "$tested" = 1 ] || { echo "no pipeline declares egress"; exit 2; }
exit $status
