# E13: Local time of the view tests and the full fhirpath suite on a quiet machine

- **Claim:** On an 11-core machine, the fhirpath view tests took 39.4 s (ANSI on) and 40.7 s (ANSI off), and the full fhirpath suite with ANSI on took 2:13 (133.5 s). All passed with no failures or errors.
- **Status:** verified (unreviewed), by a subagent
- **Source:** worktree `<worktrees>/measure/view-tests`, commit b52e05112f (`origin/issue/2884`), measured 2026-12-08 about 15:13-15:17 (+10:00). Source files were clean. `hw.ncpu` = 11.
- **Measurements:**

| Run                     | Command (all via `scripts/mvn-isolated.sh`)               | Wall time | Maven total | Tests / failures / errors / skipped | Load avg (1-min) before -> after |
| ----------------------- | --------------------------------------------------------- | --------- | ----------- | ----------------------------------- | -------------------------------- |
| a. View tests, ANSI on  | `test -pl fhirpath -Dtest='au.csiro.pathling.views.**.*'` | 39.431 s  | 38.538 s    | 395 / 0 / 0 / 1                     | 2.65 -> 18.09                    |
| b. View tests, ANSI off | same plus `-Dpathling.test.ansiEnabled=false`             | 40.704 s  | 40.030 s    | 395 / 0 / 0 / 1                     | 16.72 -> 28.98                   |
| c. Full suite, ANSI on  | `test -pl fhirpath`                                       | 2:13.49   | 02:12 min   | 8808 / 0 / 0 / 868                  | 27.30 -> 52.85                   |

Exit code 0 and BUILD SUCCESS for all three. Run c ran 176 distinct test classes (177 surefire report files).

Ten slowest classes of run c (Surefire "Time elapsed"):

| Seconds | Class                                                          |
| ------- | -------------------------------------------------------------- |
| 64.75   | au.csiro.pathling.test.NonConformantQueryTest                  |
| 57.76   | au.csiro.pathling.fhirpath.collection.AnnotatedTypesParityTest |
| 53.83   | au.csiro.pathling.fhirpath.yaml.YamlReferenceImplTest          |
| 42.58   | au.csiro.pathling.fhirpath.collection.DateRangeComparisonTest  |
| 39.91   | au.csiro.pathling.fhirpath.yaml.YamlFhirPathTest               |
| 34.19   | au.csiro.pathling.search.JoinConditionTest                     |
| 33.67   | au.csiro.pathling.test.yaml.YamlTestArgumentProviderTest       |
| 32.63   | au.csiro.pathling.fhirpath.collection.DecimalCollectionTest    |
| 32.21   | au.csiro.pathling.fhirpath.AbsentElementTest                   |
| 30.62   | au.csiro.pathling.test.AnnotationFreeSuiteTest                 |

- **How to check:** from the worktree, run `scripts/mvn-isolated.sh test -pl fhirpath -Dtest='au.csiro.pathling.views.**.*'`, the same with `-Dpathling.test.ansiEnabled=false`, and `scripts/mvn-isolated.sh test -pl fhirpath`, each under `time`, noting `uptime` before and after.
- **Does not show:**
    - One run of each, so no variance estimate. The earlier view run on this machine was a cold run; these were warm (upstream modules already installed).
    - No ANSI-off run of the full suite.
    - The machine was not fully quiet. The 1-minute load was 2.65 at the start, but the later "before" values (16.7, 27.3) mostly include the load from the preceding run (about 8 cores busy, 780-930% CPU). The load averages lag, so they overstate and mix in our own runs.
    - Load rose to 52.85 by the end of run c, above what this run alone explains. No other Maven (plexus-classworlds) process was seen by `pgrep` before runs b and c, but other non-Maven work on the machine may have overlapped.
    - Run c's wall time could therefore be slightly inflated.
