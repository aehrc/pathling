#!/usr/bin/env bash
# Resolves Spark packages into Ivy's cache once, before the tests that request them start.
#
# Every Spark session that a test starts resolves its spark.jars.packages again. When Maven Central
# cannot be reached, each of those sessions fails after a long wait, so a suite fails slowly and
# reports nothing about the cause. Resolving here first, with retries, means that the sessions find
# the packages in the cache, and that a failure ends the job early, with the HTTP status that Maven
# Central returned for each package. Ivy reports only that it tried.
#
# Spark must be set up first, with SPARK_HOME set, and python3 must be on the path.
#
# Usage: resolve-spark-packages.sh <comma-separated Maven coordinates>
#
# Author: Piotr Szul

set -euo pipefail

readonly PACKAGES="${1:?Usage: resolve-spark-packages.sh <comma-separated Maven coordinates>}"
readonly ATTEMPTS=4
readonly CENTRAL_URL="https://repo1.maven.org/maven2"

# Prints the status that Maven Central returns for the POM of each requested package, as a check
# that the runner can reach Central. Pathling's packages are skipped, because they come from the
# local Maven repository. Transitive dependencies are not checked: Ivy's log above names the
# dependency that it could not resolve.
report_central_status() {
  local coordinates group artifact version url
  IFS=',' read -ra coordinates <<<"${PACKAGES}"
  for coordinate in "${coordinates[@]}"; do
    IFS=':' read -r group artifact version <<<"${coordinate}"
    [[ "${group}" == "au.csiro.pathling" ]] && continue
    url="${CENTRAL_URL}/${group//.//}/${artifact}/${version}/${artifact}-${version}.pom"
    echo "Maven Central status for ${url}:"
    curl --silent --show-error --head --output /dev/null --max-time 30 \
      --write-out "  HTTP %{http_code} from %{remote_ip}\n" "${url}" || true
  done
}

# spark-submit resolves its packages before it runs the application, so an empty Python script is
# enough to fill the cache.
app="$(mktemp -d)/resolve.py"
touch "${app}"

for attempt in $(seq 1 "${ATTEMPTS}"); do
  echo "Resolving ${PACKAGES} (attempt ${attempt} of ${ATTEMPTS})"
  if "${SPARK_HOME}/bin/spark-submit" --packages "${PACKAGES}" "${app}"; then
    exit 0
  fi
  report_central_status
  if [[ "${attempt}" -lt "${ATTEMPTS}" ]]; then
    delay=$((30 * 2 ** (attempt - 1)))
    echo "Retrying in ${delay} seconds."
    sleep "${delay}"
  fi
done

echo "::error::Could not resolve the Spark packages ${PACKAGES} after ${ATTEMPTS} attempts."
exit 1
