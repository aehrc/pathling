#!/bin/bash
#
# Shows how Maven orders MAVEN_ARGS against command-line arguments, and which value wins when both
# set the same property (research.md, R4). Usage: evidence/maven-args-precedence.sh. Needs Maven
# 3.9+ on the PATH and maven-help-plugin in the default local repository. It works offline in a
# temporary directory, which it removes.
#
set -euo pipefail

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"

home=$(mvn -v | sed -n 's/^Maven home: //p')
echo "== $(mvn -v | head -1)"
echo "== Where the launcher puts MAVEN_ARGS ($home/bin/mvn):"
grep -n 'MAVEN_ARGS' "$home/bin/mvn"

echo "== A property set in MAVEN_ARGS (env) and on the command line (cli) resolves to:"
MAVEN_ARGS="-Dx=env" mvn -q -o -Dx=cli help:evaluate -Dexpression=x -DforceStdout
echo

# The help plugin is not in either repository, so the run fails; only the repository directory that
# Maven creates matters.
echo "== maven.repo.local set in MAVEN_ARGS (from-env) and on the command line (from-cli):"
MAVEN_ARGS="-Dmaven.repo.local=$work/from-env" \
  mvn -q -o "-Dmaven.repo.local=$work/from-cli" help:help > /dev/null 2>&1 || true
for d in from-env from-cli; do
  if [[ -d "$work/$d" ]]; then echo "$d: used"; else echo "$d: not used"; fi
done
