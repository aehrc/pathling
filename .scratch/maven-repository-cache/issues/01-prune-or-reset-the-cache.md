# Decide whether and how to prune the Maven repository cache

Status: needs-triage

Raised from the review of #3024 (Optimize CI build speed).

## Problem

The Warm Maven cache workflow restores the most recent `maven-repo-v2-` entry, resolves the
current build on top of it, and saves the result as a new entry. Nothing is ever removed, so the
entry keeps every dependency and plugin version that has ever been resolved, until the `v2`
prefix is changed by hand. Every job restores the whole entry.

The first entry, from the trial run of #3024, was 2.5 GB. The repository's Actions cache limit is
10 GB, shared with the Spark, Trivy, R package, Sonar and Maven distribution caches, and was at
9.98 GB when this was raised (2026-11-29). The warm workflow saves one entry per run on `main`
and on each `release/**` branch, and a replaced entry stays until it goes 7 days without being
accessed or is evicted. Eviction is least recently used first, so an oversized Maven entry can
push out the other caches and cause random cache misses.

## Options to decide between

- **Reset on a POM change.** The warm job restores only `maven-repo-v2-<pom-hash>-`, with no
  fallback to the bare prefix, so after a POM change it starts from an empty repository and saves
  only what the current build needs. The build jobs keep the fallback. Costs one full download
  (about 2.5 GB) from Maven Central in that one job after each POM change. Relies on the POM hash
  being stable, which #3024 ensures by excluding `target/`.
- **Periodic reset.** Restore nothing on the scheduled run, for example monthly, and keep the
  current behaviour otherwise.
- **Prune by use.** Remove artifacts that the warm build did not read, for example by access time.
  Access times on the runner may not be reliable enough for this.
- **Do nothing.** Bump the `v2` prefix by hand when the entry grows too large.

Separately: whether the warm job should delete the older `maven-repo-v2-` entries on its own branch
after a successful save (`gh cache delete`, which needs `actions: write`), so that each warmed
branch holds exactly one entry instead of relying on eviction.

## Comments
