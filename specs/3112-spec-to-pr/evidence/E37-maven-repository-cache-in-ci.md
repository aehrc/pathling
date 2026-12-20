# E37: CI jobs restore the Maven repository from a cache that only a separate workflow on the default branch saves

- **Claim:** Every test job sets up through `.github/actions/setup-build-tools`, which calls `setup-java-maven`. That action restores `~/.m2/repository` with `actions/cache/restore` and never saves it. Its comments say the cache is saved by the "Warm Maven cache" workflow "on the default branch so that every pull request can restore it", and that a restore takes the most recent entry for the same POMs, or else the most recent entry for any POMs. The same file notes that the Maven distribution download hit HTTP 429 "often enough to fail jobs" and is cached for that reason.
- **Status:** verified (unreviewed), requested by the round 4 solver, run by the orchestrator 2026-12-08
- **Source:** `origin/issue/2884:.github/actions/setup-java-maven/action.yml` at `b52e05112f`
- **How to check:** `git show origin/issue/2884:.github/actions/setup-java-maven/action.yml`
- **Does not show:** why dependency resolution still hit HTTP 429 on spec #2884's runs (E35). A possible cause, not checked: the default branch is older than the release branch and lacks some of its modules (E04), so a cache saved there may not hold everything the release branch's POMs need.
