#!/usr/bin/env bash
# Records the checksum of every library the job image build downloads. Commit the result.
# This is trust on first use: it detects later changes, not a bad first download.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

docker build --quiet --target resolve -t strata-job-resolve infra/images/job > /dev/null
docker run --rm --network none --entrypoint sh strata-job-resolve \
  -c 'cd /tmp/ivy/jars && sha256sum *.jar' > infra/images/job/jars.sha256
echo "locked $(wc -l < infra/images/job/jars.sha256) libraries"
