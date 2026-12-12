# Local timing of the fhirpath view tests (issue/2884)

Worktree: <worktrees>/measure/view-tests (detached at origin/issue/2884, b52e05112f, submodule sql-on-fhir at 238d9b2be4).

## Machine state

- `sysctl -n hw.ncpu` -> 11
- `uptime` before setup: load averages 34.81 49.94 39.41; rose during runs to 59 / 84 / 73 (other sessions building). Timings below are therefore under heavy contention (load far above 11 cores) and likely pessimistic.
- Java 21.0.3 (Oracle HotSpot 64-Bit, LTS); Maven 3.9.9.

## Setup needed

1. `git fetch origin issue/2884`, then `git worktree add --detach .../measure/view-tests origin/issue/2884` (a few seconds plus checkout of 4290 files).
2. `git submodule update --init` (cloned sql-on-fhir fresh).
3. `scripts/mvn-isolated.sh install -pl fhirpath -am -DskipTests`: 2:52 wall (172.4 s; Maven reported 02:51). Per module: Pathling parent 9.4 s, Utilities 16.9 s, FHIR Schema 7.5 s, Encoders 1:12, IO 20.8 s, Terminology 29.1 s, FHIRPath 14.9 s. Includes downloading everything into the empty per-checkout repo and spotless:check. Exit 0.
4. Nothing unanticipated was needed. `-Dtest` DOES override the POM exclusion of FhirViewShareableComplianceTest (verified: report file and 124 tests present, no profile used).

## Commands (run from the worktree root)

Selector that works: `-Dtest='au.csiro.pathling.views.**.*'` (matches package and subpackages; picks up all view classes including the compliance class).

- Setup: `scripts/mvn-isolated.sh install -pl fhirpath -am -DskipTests`
- ANSI on: `scripts/mvn-isolated.sh test -pl fhirpath -Dtest='au.csiro.pathling.views.**.*'`
- ANSI off: `scripts/mvn-isolated.sh test -pl fhirpath -Dtest='au.csiro.pathling.views.**.*' -Dpathling.test.ansiEnabled=false`
- Warm ANSI on: same as ANSI on, run again as the third run.
  Run order: ANSI on (cold), ANSI off, ANSI on (warm). All exit 0, `Tests run: 395, Failures: 0, Errors: 0, Skipped: 1`, BUILD SUCCESS.

## Results

Wall time of the whole Maven invocation (`time`), with Maven's own "Total time":

| Run           | Wall    | Maven total |
| ------------- | ------- | ----------- |
| ANSI on, cold | 1:03.35 | 1:02 min    |
| ANSI off      | 1:03.76 | 1:01 min    |
| ANSI on, warm | 0:58.45 | 57.2 s      |

Per-class (Surefire "Time elapsed", s; classes run in parallel forks so the times overlap, they are not additive). Tests run / failures / errors / skipped are identical across runs:

| Class                              | Tests | F   | E   | S   | ANSI on cold | ANSI off | ANSI on warm |
| ---------------------------------- | ----- | --- | --- | --- | ------------ | -------- | ------------ |
| ColumnTest                         | 3     | 0   | 0   | 0   | 0.241        | 0.077    | 0.113        |
| Iso8601StringAdapterTest           | 10    | 0   | 0   | 0   | 0.367        | 0.158    | 0.217        |
| FhirViewBuilderUnitTest            | 22    | 0   | 0   | 0   | 0.229        | 0.329    | 0.172        |
| ConstantDeclarationTypeAdapterTest | 20    | 0   | 0   | 0   | 0.923        | 0.875    | 0.721        |
| FhirViewExperimentalComplianceTest | 1     | 0   | 0   | 1   | 0.002        | 0.035    | 0.002        |
| FhirViewValidationTest             | 17    | 0   | 0   | 0   | 2.528        | 1.909    | 1.560        |
| FhirViewExecutorTest               | 1     | 0   | 0   | 0   | 3.635        | 3.040    | 2.713        |
| FhirViewIntegrationTest            | 1     | 0   | 0   | 0   | 18.04        | 17.05    | 15.84        |
| ReferenceKeyJoinTest               | 3     | 0   | 0   | 0   | 23.77        | 23.66    | 20.86        |
| DivergentSchemaViewTest            | 2     | 0   | 0   | 0   | 24.23        | 24.46    | 19.39        |
| FhirViewExtraTest                  | 69    | 0   | 0   | 0   | 45.06        | 43.51    | 39.77        |
| AnsiTypeHintingTest                | 122   | 0   | 0   | 0   | 46.06        | 44.08    | 41.62        |
| FhirViewShareableComplianceTest    | 124   | 0   | 0   | 0   | 51.37        | 48.71    | 45.24        |

FhirViewShareableComplianceTest: 124 tests, 0 failed, with exclusions on (no profile); report `fhirpath/target/surefire-reports/au.csiro.pathling.views.FhirViewShareableComplianceTest.txt` exists. Test classes in `views/ansi` (AnsiSqlTypeParserTest) were not reported as run by this selector; only the `views` package classes above ran. FhirViewTest is an abstract base, no report.

## Failures

None. One logged `[ERROR] ... Executor - Exception in task 0.0 ... Expecting a collection with a single element but it has many` appeared in the cold ANSI-on log; it is an expected-error case inside a passing test (no test failed).

## Notes

- The per-class numbers show the slowest class (the compliance suite, ~45-51 s) dominates; the total wall (~58-64 s) is roughly that plus ~10-15 s of Maven start-up, spotless:check, and (on all three runs) "Nothing to compile" since the setup install had already compiled main and test classes. So compilation contributed ~0 to the measured runs; the test phase is about 46-52 s of ~60 s.
- Cold vs warm differ by ~5 s, within noise given load average 60-85 on 11 cores.
- ANSI on vs off made no measurable difference (63.4 vs 63.8 s). That the property took effect was not independently verified from the log; the code path is `AnsiTestSupport` in encoders tests (reads `pathling.test.ansiEnabled`, asserts `spark.sql.ansi.enabled` resolves to false).
- Contrast with CI: non-compliance classes took ~5.5 min there; here all view classes including compliance finished in about 1 min, because forks run in parallel (one per processor).
