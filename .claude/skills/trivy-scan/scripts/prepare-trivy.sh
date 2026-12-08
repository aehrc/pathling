#!/usr/bin/env bash
# Prepares for a local Trivy scan that is comparable with CI. Checks that the
# local Trivy version matches the version pinned in the trivy-scan GitHub
# action, then forces a refresh of the vulnerability database and checks that
# it is less than 24 hours old.
#
# Exits non-zero if Trivy is missing, the versions differ, or the database
# could not be refreshed.
#
# Usage: prepare-trivy.sh
#
# Author: John Grimes

set -euo pipefail

action_file="$(git rev-parse --show-toplevel)/.github/actions/trivy-scan/action.yml"

if ! command -v trivy > /dev/null; then
  echo "Trivy is not installed. Install it with: brew install trivy" >&2
  exit 1
fi

# Trivy's pom parser behaves differently between versions, so a local result
# only matches CI when the versions are aligned.
local_version="v$(trivy --version | awk '/^Version:/ { print $NF; exit }')"
ci_version="$(grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' "$action_file" | head -1)"
echo "Trivy version - local: ${local_version}, CI: ${ci_version}"
if [[ "$local_version" != "$ci_version" ]]; then
  echo "Version mismatch between local Trivy and ${action_file}" >&2
  exit 1
fi

# The DB image is ~100 MiB, which can exceed the default 5 minute timeout on
# slow links.
TRIVY_TIMEOUT=15m trivy image --download-db-only

if [[ "$(uname)" == "Linux" ]]; then
  db_meta=~/.cache/trivy/db/metadata.json
else
  db_meta=~/Library/Caches/trivy/db/metadata.json
fi

# The DB is regenerated daily, so anything older than 24 hours is stale and
# will miss recently disclosed vulnerabilities.
updated_at="$(jq -r '.UpdatedAt' "$db_meta")"
timestamp="${updated_at:0:19}"
updated_epoch="$(date -u -j -f "%Y-%m-%dT%H:%M:%S" "$timestamp" +%s 2> /dev/null ||
  date -u -d "${timestamp}Z" +%s)"
age_hours=$((($(date -u +%s) - updated_epoch) / 3600))
echo "Vulnerability DB updated at ${updated_at} (age: ${age_hours}h)"
if ((age_hours >= 24)); then
  echo "Vulnerability DB is stale" >&2
  exit 1
fi
