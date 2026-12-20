#!/bin/bash
#
# Runs Maven isolated from the other checkouts on this machine: the same as
# "scripts/isolated.sh mvn <Maven arguments>". See isolated.sh.
#
# Usage: scripts/mvn-isolated.sh <Maven arguments>.
#

# isolated.sh sits beside this script, which may be run through a symbolic link.
self=$0
while [[ -L "$self" ]]; do
  link=$(readlink "$self")
  [[ "$link" == /* ]] && self=$link || self=$(dirname "$self")/$link
done
exec "$(dirname "$self")/isolated.sh" mvn "$@"
