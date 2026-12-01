#!/usr/bin/env bash
# Checks that every module depending on a given module was selected for testing.
#
# The test suites are selected from a module graph that module_graph.py reads from the POMs
# without Maven. This fails if Maven finds a module that depends on the given one but is not
# among the selected modules, which would let a change skip a suite that it can affect. A module
# selected only by the graph is expected, because the graph errs towards running more suites.
#
# Maven plans the build of the module and every module that depends upon it, then runs the
# pre-clean phase, to which no plugin is bound. Its log names the module by its POM alone, and
# each dependent by the absolute path of its POM. A dependent that cannot be read from the log
# fails the check too, so that a change to the format of the log cannot make it pass without
# checking anything.
#
# Usage: check_dependents.sh <module directory> <selected module directory>...
# Run it from the root of the repository.

set -euo pipefail

readonly MODULE="${1:?Usage: check_dependents.sh <module directory> <selected module directory>...}"
shift

output=$(mvn --batch-mode --projects "${MODULE}" --also-make-dependents pre-clean)
dependents=$(sed -n "s|^\[INFO\]   from ${PWD}/\(.*\)/pom\.xml\$|\1|p" <<<"${output}")

# Maven prints one of these lines for each module that it plans to build, the given one included.
# Grep exits with an error when it counts nothing, so that is allowed.
builds=$(grep --count '^\[INFO\]   from ' <<<"${output}" || true)
if [ "$(grep --count . <<<"${dependents}" || true)" -ne "$((builds - 1))" ]; then
  echo "::error::The modules that depend on ${MODULE} could not be read from the Maven log."
  exit 1
fi

missing=$(comm -23 <(sort <<<"${dependents}") <(printf '%s\n' "$@" | sort))
if [ -n "${missing}" ]; then
  echo "::error::Maven finds modules that depend on ${MODULE} but were not selected:" ${missing}
  exit 1
fi
