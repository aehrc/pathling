# E39: Where the R CI job's time goes, across runs

- **Claim:** The R job's time depends almost entirely on whether the R package cache hits. On a miss (4 of the 10 runs) `install-dependencies` takes 12 to 17 minutes and the job 20 to 30 minutes; on a hit (6 of 10) it takes about 80 seconds and the job 9 to 14 minutes. Tests take 2.7 to 4.8 minutes (testthat `Duration:` 160 to 290 s) whichever way. Packages are cached (`actions/cache@v4`, key `r-packages-<OS>-<hash of lib/R/DESCRIPTION.src>`), but all four misses came from a cache that had not been saved yet, either because it was the first run on the branch or because another run was still creating it. The logs show the miss time is spent compiling 47 packages from source (about 600 s of 724 s in run 47977303558), one at a time, not waiting on downloads; the reason a cold cache exists so often is an inference from the run timings (see below).
- **Status:** verified (unreviewed), collected by a subagent on 2026-12-08
- **Source:** GitHub Actions logs of aehrc/pathling; workflow files on origin/issue/2884
- **How to check:**
    - `gh run list --repo aehrc/pathling --workflow test.yml --event pull_request --status completed --limit 40 --json databaseId,headBranch,createdAt,conclusion`
    - `gh api repos/aehrc/pathling/actions/runs/<run>/jobs --paginate --jq '.jobs[] | select(.name|test("R API")) | {id, conclusion, started_at, completed_at}'`
    - `gh run view <run> --repo aehrc/pathling --log --job <job>` and read timestamps from the line containing `(install-dependencies) @ r` to the next ` @ r ---` line, likewise for `(test) @ r`.
    - `git show origin/issue/2884:.github/actions/setup-r/action.yml`
- **Does not show:** Why a given run missed the cache beyond what its own log says (no cache list was queried; the Post-step messages are the evidence). The workflow files were read on origin/issue/2884, which may differ from the commit each of the ten runs built. Cache scoping rules (a PR can only restore caches from its own branch and the base branch) are GitHub behaviour I am recalling, not something the logs state. Per-package times are from `* installing` to `* DONE` lines and include compilation only. The 10 runs are all from 7 to 8 December 2026 and mostly from one effort (issue/2884 branches), so they say little about a longer period.

## Per run

Ten most recent completed `pull_request` runs of `test.yml` in which "Test R API" succeeded. Job total is `completed_at - started_at`. Times to the nearest second or tenth of a minute.

| Run         | Date (UTC)  | Head branch           | Job total | install-dependencies | test execution | testthat Duration | R package cache                                              |
| ----------- | ----------- | --------------------- | --------- | -------------------- | -------------- | ----------------- | ------------------------------------------------------------ |
| 48002099991 | 8 Dec 06:25 | issue/2884-3          | 20.5 min  | 711 s (11.9 min)     | 178 s          | 176.6 s           | miss; save failed ("another job may be creating this cache") |
| 47998940979 | 8 Dec 06:02 | issue/2884-3          | 30.2 min  | 1016 s (16.9 min)    | 242 s          | 240.6 s           | miss; saved                                                  |
| 47977303558 | 8 Dec 03:15 | issue/2884-sync       | 21.1 min  | 724 s (12.1 min)     | 194 s          | 192.4 s           | miss; not saved (the post step shows no save)                |
| 47975710692 | 8 Dec 03:03 | issue/2884-sync       | 23.5 min  | 760 s (12.7 min)     | 190 s          | 189.2 s           | miss; saved                                                  |
| 47960352517 | 8 Dec 01:11 | chore/core-test-speed | 9.4 min   | 81 s                 | 161 s          | 160.4 s           | hit (primary key)                                            |
| 47957472659 | 8 Dec 00:51 | issue/2884-2          | 12.8 min  | 78 s                 | 259 s          | 257.8 s           | hit                                                          |
| 47951360355 | 8 Dec 00:14 | issue/2884-2          | 11.8 min  | 77 s                 | 226 s          | 225.5 s           | hit                                                          |
| 47949564316 | 8 Dec 00:01 | issue/2884-2          | 14.3 min  | 95 s                 | 291 s          | 289.2 s           | hit                                                          |
| 47949348922 | 7 Dec 23:58 | issue/2884-2          | 12.3 min  | 78 s                 | 242 s          | 241.3 s           | hit                                                          |
| 47949102736 | 7 Dec 23:56 | issue/3029            | 9.8 min   | 79 s                 | 193 s          | 191.9 s           | hit                                                          |

Other caches in the same jobs: the Maven repository and Maven distribution caches missed in 8 of 10 runs (they hit only in 47960352517 and 47949102736); the Spark cache missed in 2 runs (47998940979 and 47975710692) and hit in 8. These are separate from the R cache.

Run 47977303558 (the run examined earlier): install-dependencies 12:04 (03:20:21 to 03:32:25), test execution 194 s, testthat 192.4 s.

## Caching of R packages

On origin/issue/2884:

- `.github/actions/setup-r/action.yml` lines 31 to 36: step "Cache R packages", `actions/cache@v4`, `path: ${{ runner.temp }}/Library`, `key: r-packages-${{ runner.os }}-${{ hashFiles('lib/R/DESCRIPTION.src') }}`, `restore-keys: r-packages-${{ runner.os }}-`. So the key changes only when `DESCRIPTION.src` changes. This path is the `/home/runner/work/_temp/Library` seen in the log (the r-lib `setup-r` action puts the R user library there).
- The cache is saved by the action's automatic post step at the end of the job, only if the primary key was missed and the job succeeds. It is restored before the build and saved after it, so a run cannot use a cache that is still being saved by another run.
- `.github/actions/setup-build-tools/action.yml` lines 60 to 65 call `setup-r` when `r: "true"`; the "Test R API" job (`.github/workflows/test.yml` lines 389 to 422, `runs-on: ubuntu-24.04`) passes `r: "true"` and `spark: "true"` and then runs `mvn --batch-mode install -pl lib/R` with a 45-minute timeout.
- `lib/R/pom.xml` lines 211 to 244: the `install-dependencies` execution (phase `initialize`) runs `Rscript --verbose` with these expressions in order: set `CXX11`, `CXX11STD`, `CXXFLAGS`; `install.packages("devtools", type="source")`; `install.packages("remotes", type="source")`; `devtools::install_dev_deps(type="source")`; `remotes::install_version("dbplyr", version = "2.5.2", type = "source", upgrade = "never")`; print `installed.packages()` and `sessionInfo()`; and `sparklyr::spark_install(...)` only if `SPARK_HOME` is empty. A comment in the pom says the dbplyr step runs after `install_dev_deps` "so the pin holds regardless of what the package cache restored", so a restored cache is expected.
- In the six runs that hit, the same execution still ran for 77 to 95 s: it reinstalled 3 packages from source (`openssl`, `devtools`, and one more; 2 installed as binary, `dbplyr` and `remotes`), because `install.packages(..., type="source")` and the dbplyr pin are not skipped by a warm library.

## What happens during the install

Method: scripted over the log text between the `(install-dependencies) @ r` line and the next ` @ r ---` line. A "gap" is the time between two consecutive timestamped log lines.

**Run 47977303558 (cache miss, 724 s).** The Rscript downloads and installs 118 package tarballs (118 `trying URL` lines, from the Posit package manager `__linux__/noble` path and CRAN), one install at a time (`MAKEFLAGS=` is empty in the make lines I saw, so no parallel make). It installed 72 packages as `*binary*` and 47 as `*source*`. The 72 binary installs take about 0 s each in total; the 47 source installs add up to about 603 s of the 724 s. The longest are `ragg` 115 s, `pak` 95 s, `sass` 85 s, `httpuv` 50 s, `stringi` 39 s, `textshaping` 27 s, `systemfonts` 19 s, `Rcpp` 17 s. The log has 391 lines containing `gcc` or `g++`. Downloads ran from 03:20:33 to 03:31:40 interleaved with installs, and no download timeout, retry or `cannot open URL` message appears; the only `Warning` lines are compiler warnings.
The long gap you saw, `trying URL ...testthat_3.3.2.tar.gz` at 03:21:01 to `* installing *binary* package 'testthat'` at 03:30:56, is not a stall: the log between them (lines 7435 to 9349) is about 1,900 lines of other packages being downloaded, compiled and installed, because testthat is downloaded early and installed late in dependency order. The largest gap between any two consecutive lines is 25 s, between two `g++ ... ragg` compile lines (`-I./agg/include`, one of the heavy C++ files); the next are another 25 s of the same kind and 19 s between `gcc ... cleancall.c` and the `gcc -shared ... processx.so` link line (processx). So the time is compilation, not waiting. Note the tarball URL path says `src/contrib` even for the binary installs, because the Posit `__linux__` mirror serves binaries at that path; which of the 118 are binary is taken from the `* installing *binary*` lines.

**Run 47998940979 (slowest, cache miss, 1016 s, job 30.2 min).** Same pattern: 72 binary, 47 source, 118 download lines. Source installs total about 804 s (`ragg` 147 s, `sass` 119 s, `pak` 112 s, `httpuv` 71 s, `stringi` 57 s). Largest gaps 32 s twice between two `g++ ... ragg` lines and 28 s between `gcc ... unix/named_pipe.c` and `gcc ... cleancall.c`. Same packages, about 33% slower than 47977303558; I did not look at the runner differences, so the cause of that spread is unknown.

**Run 47957472659 (fastest install, cache hit, 78 s).** Only 4 download lines and 5 package installs: 2 binary (`dbplyr`, `remotes`) and 3 source (`openssl` 5 s, `devtools` 3 s, and one at 0 s), 9 s of compilation in all. The largest gaps are 14 s, 13 s and 13 s, each between a `(as 'lib' is unspecified)` line and the next `trying URL` line, or after `downloaded_packages`: that is `install_dev_deps` resolving dependencies and checking versions, not compiling. The rest of the 78 s is Rscript start-up, dependency resolution and the `sessionInfo()` and package-list output.

**Counts across the ten runs.** Misses: 72 binary and 47 source installs each time. Hits: 2 binary and 3 source.

**Inference, not shown directly by the logs.** The cache key never changed across these runs, yet four runs missed. Each miss was on a branch (issue/2884-sync, issue/2884-3) whose first run was still running when the next started, and the later run's Post step even reported "Unable to reserve cache ... another job may be creating this cache" (48002099991). That fits a cache that a branch needs once, built by whichever run finishes first, with runs that start earlier missing. It also fits the branch scoping of GitHub caches, since the two `issue/2884-*` branches that missed are different branches from `issue/2884-2`, which hit. I did not check the Actions cache list to confirm which scope each cache sits in.
