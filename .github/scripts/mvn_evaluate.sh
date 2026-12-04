#!/usr/bin/env bash
#
# Prints the value of a Maven expression, such as project.version, and nothing else.
#
# Usage: mvn_evaluate.sh <expression> [Maven arguments...]
#
# The help plugin is named by its full coordinates. Called by its prefix, Maven looks up the prefix
# and the latest version of the plugin in metadata on Maven Central whenever its copy is more than a
# day old, and a failed lookup fails the job.
#
# Maven runs quietly so that only the value is printed. If it fails, it is run again without
# --quiet, so that the error is in the log rather than lost in the caller's command substitution.

set -euo pipefail

readonly HELP_PLUGIN="org.apache.maven.plugins:maven-help-plugin:3.6.0:evaluate"

expression="$1"
shift

if ! value=$(mvn --batch-mode --quiet "${HELP_PLUGIN}" -Dexpression="${expression}" \
  -DforceStdout "$@"); then
  echo "::error::Could not evaluate ${expression}. Maven's output follows." >&2
  mvn --batch-mode "${HELP_PLUGIN}" -Dexpression="${expression}" "$@" >&2 || true
  exit 1
fi
echo "${value}"
