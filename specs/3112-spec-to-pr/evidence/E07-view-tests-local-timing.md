# E07: Local time of the SQL on FHIR view tests

- **Claim:** On the development machine, all test classes in `au.csiro.pathling.views` (395 tests, including the 124 of `FhirViewShareableComplianceTest`) run in about 1 minute per ANSI setting, and pass under both.
- **Status:** verified, by a subagent; one point re-checked by the orchestrating agent (the ANSI-off property reaching the test JVM, see E03).
- **Source:** detached worktree of `origin/issue/2884` at `b52e05112f`, 2026-12-08. Raw results: `E07-view-tests-local-timing.raw.md`.
- **Measurements:**
    - Command: `scripts/mvn-isolated.sh test -pl fhirpath -Dtest='au.csiro.pathling.views.**.*'`, plus `-Dpathling.test.ansiEnabled=false` for ANSI off.
    - Wall time: 1:03 ANSI on cold, 0:58 ANSI on warm, 1:04 ANSI off. About 10–15 s of each is Maven start-up and spotless.
    - Slowest class: the compliance suite, 45–51 s. Classes run in parallel forks.
    - One-off setup in a fresh worktree: `git submodule update --init`, then `install -pl fhirpath -am -DskipTests`, 2:52.
- **Does not show:** times on a quiet machine. The load average was 35–85 on 11 cores during the runs, so the figures are pessimistic. The selector misses `views.ansi.AnsiSqlTypeParserTest`. No full-module suite has been timed locally.
