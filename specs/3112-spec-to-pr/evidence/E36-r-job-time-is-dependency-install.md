# E36: About 12 of the R job's 16 build-and-test minutes go on installing R packages; the tests take about 3

- **Claim:** In CI run 47977303558 the R job's "Build and test R API" step ran from 03:20:20 to 03:36:15 (15:55 by Maven's own total). The `install-dependencies` execution ran from 03:20:21 to about 03:32:25, some 12 minutes, of which about 10 minutes (03:21:01 to 03:30:56) passed between the download of `testthat`'s dependencies starting and `testthat` being installed. Formatting and lint checks took about 30 s. The test execution ran from 03:32:55 to 03:36:08; testthat reported `Duration: 192.4 s`, 489 passed, 0 failed.
- **Status:** verified (unreviewed), requested by the round 4 solver, run by the orchestrator 2026-12-08
- **Source:** `gh run view 47977303558 --repo aehrc/pathling --log --job 147177835565`
- **How to check:** in that log, the timestamps of the `exec:3.2.0:exec (install-dependencies) @ r` and `exec:3.2.0:exec (test) @ r` lines and of the `Duration:` line
- **Does not show:** why the install took that long (packages compiled from source, or slow downloads), whether R packages are cached at all, or whether other runs look the same. E02 gives the R job as 12.8–21.1 min across runs, which would fit an install time that varies. One run only.
