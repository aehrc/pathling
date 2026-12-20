#!/bin/bash
#
# Shows which runs of scripts/isolated.sh count as nested (research.md, R9). A run that inherits the
# script's own SPARK_CONF_DIR, but finds no configuration written there, must write it, or Spark
# falls back to the shared Ivy cache. A run nested inside another must keep the configuration that
# the outer run wrote, with the user's settings in it. Usage: evidence/nested-run-without-config.sh.
# It tests the isolated.sh of the checkout it is in, in a temporary git repository that it removes,
# running only "true" under it. It exits with 1 if either case fails.
#
set -euo pipefail

script=$(cd "$(dirname "$0")/../../.." && pwd)/scripts/isolated.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/repo/scripts" "$work/user-conf"
cp "$script" "$work/repo/scripts/"
git -C "$work/repo" init -q
cd "$work/repo"
conf="$(pwd -P)/.private/mvn-isolated/spark-conf"
failed=0

echo "== Inherited SPARK_CONF_DIR is the script's own, with nothing written there:"
SPARK_CONF_DIR="$conf" scripts/isolated.sh true
if grep -q '^spark.jars.ivy ' "$conf/spark-defaults.conf" 2> /dev/null; then
  echo "written"
else
  echo "FAIL: spark-defaults.conf missing, so Spark uses the shared Ivy cache"
  failed=1
fi

echo "== Run nested inside an outer run that carried over the user's configuration:"
echo "spark.user.setting  kept" > "$work/user-conf/spark-defaults.conf"
echo "# user logging" > "$work/user-conf/log4j2.properties"
SPARK_CONF_DIR="$work/user-conf" scripts/isolated.sh scripts/isolated.sh true
if grep -q '^spark.user.setting' "$conf/spark-defaults.conf" && [[ -f "$conf/log4j2.properties" ]]; then
  echo "kept"
else
  echo "FAIL: the nested run removed the user's configuration"
  failed=1
fi
exit "$failed"
