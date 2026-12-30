#!/usr/bin/env bash
# Records the checksum of every library in the built job image. Commit the result.
# This is trust on first use: it detects later changes, not a bad first download.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

docker run --rm --network none --entrypoint sh strata-job:local \
  -c 'cd /opt/strata/jars && sha256sum *.jar' > infra/images/job/jars.sha256
echo "locked $(wc -l < infra/images/job/jars.sha256) libraries"
