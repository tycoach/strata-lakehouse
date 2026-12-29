#!/usr/bin/env bash
# Control C-01: prove the commit hook rejects a secret. Uses a random, fake GitHub-style token.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

probe="secret-probe.txt"
cleanup() { git rm --cached --quiet --force "$probe" 2>/dev/null || true; rm -f "$probe"; }
trap cleanup EXIT

printf 'token = "ghp_%s"\n' "$(openssl rand -hex 18)" > "$probe"
git add "$probe"

if output=$(pre-commit run gitleaks 2>&1); then
  echo "FAIL C-01: the fake secret was NOT blocked"; exit 1
elif grep -q "leaks found" <<<"$output"; then
  echo "PASS C-01: the fake secret was blocked"
else
  echo "ERROR C-01: the scanner did not run properly"; echo "$output"; exit 2
fi
