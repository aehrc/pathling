#!/usr/bin/env bash
# Checks that a selection of modules includes every module that depends on one of them.
#
# The test suites are selected from a module graph that module_graph.py reads from the POMs
# without Maven. This fails if Maven finds a module that depends on a selected module but is not
# selected itself, which would let a change skip a suite that it can affect. A module selected
# only by the graph is expected, because the graph errs towards running more suites.
#
# Maven plans the build of the selected modules and every module that depends upon one of them,
# then runs the pre-clean phase, to which no plugin is bound. Its log names the first module that
# it builds by its POM alone, and each of the others by the absolute path of its POM. A module
# that cannot be read from the log fails the check too, so that a change to the format of the log
# cannot make it pass without checking anything.
#
# Usage: check_dependents.sh <selected module directory>...
# Run it from the root of the repository.

set -euo pipefail

if [ "$#" -eq 0 ]; then
  echo "Usage: check_dependents.sh <selected module directory>..." >&2
  exit 1
fi

output=$(mvn --batch-mode --projects "$(IFS=,; echo "$*")" --also-make-dependents pre-clean)
planned=$(sed -n "s|^\[INFO\]   from ${PWD}/\(.*\)/pom\.xml\$|\1|p" <<<"${output}")

# Maven prints one of these lines for each module that it plans to build. Grep exits with an
# error when it counts nothing, so that is allowed.
builds=$(grep --count '^\[INFO\]   from ' <<<"${output}" || true)
if [ "$(grep --count . <<<"${planned}" || true)" -ne "$((builds - 1))" ]; then
  echo "::error::The modules that Maven plans to build could not be read from its log."
  exit 1
fi

missing=$(comm -23 <(sort <<<"${planned}") <(printf '%s\n' "$@" | sort))
if [ -n "${missing}" ]; then
  echo "::error::Maven finds modules that depend on a selected module but were not selected:" \
    ${missing}
  exit 1
fi
