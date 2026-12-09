# E21: What `scripts/mvn-isolated.sh` does and does not do

- **Claim:** The script gives the checkout its own Maven local repository under `.private/mvn-isolated/m2`, with the shared `~/.m2/repository` as a read-only fallback (`-Dmaven.repo.local.tail`), and gives the Python and R tests their own Ivy cache and Ivy settings through a generated `SPARK_CONF_DIR`; Pathling modules are resolved only from the isolated repository. It then runs `mvn` with every argument passed through unchanged. It sets no fork count, no ANSI property and no test selection, and does nothing to limit load on the machine.
- **Status:** verified (unreviewed)
- **Source:** cold solver, round 1. `origin/issue/2884-sync` at `ea01f16c28`.
- **How to check:** `git show 'origin/issue/2884-sync:scripts/mvn-isolated.sh'`; the last line is `exec mvn "-Dmaven.repo.local=$state/m2" "-Dmaven.repo.local.tail=$shared_repo" "$@"`.
- **Does not show:** how long a first build in a fresh checkout takes on a warm shared repository (E07 gives 2:52 for `install -pl fhirpath -am -DskipTests` in a fresh worktree under heavy load).
