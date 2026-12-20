# E42: Local run times of the Python and R test slices

- **Claim:** On an 11-core shared Mac under a 1-minute load of 3 to 11, with `library-runtime` already built, the Python slices took 85 s (P1, all library tests bar CLI and terminology, 186 tests), 41 s (P2, hand-picked slice, 31 tests), 21 s (P3, three tests) and 98 s (P4, all library tests bar CLI, 212 tests), all passing, with three xdist workers. The prerequisite `library-runtime` build took 90 s (a rebuild of sources over a warm isolated repository) and the Python set-up 2.5 s. The R library's Maven build and test took 162 s (489 testthat expectations passing), of which the tests alone, re-run without the dependency step, took 113 s.
- **Status:** verified (unreviewed), measured by a subagent on 2026-12-08 in the worktree at b52e05112f
- **Source:** logs under /private/tmp/claude-502/s/343105352317/scratchpad/e42/ (`step1.log`, `step2.log`, `P1.log` to `P4.log`, `R1.log`, `R1b.log`, `R2.log`, `diag1.log`; helper `runpy.sh`)
- **How to check:** from the worktree root (`<worktrees>/measure/view-tests`):
    1. `scripts/mvn-isolated.sh install -pl library-runtime -am -DskipTests`
    2. `scripts/mvn-isolated.sh generate-resources -pl lib/python`
    3. From `lib/python`, with `SPARK_CONF_DIR=<root>/.private/mvn-isolated/spark-conf PYTHONPATH=$PWD PYSPARK_PYTHON=$PWD/.venv/bin/python`: `uv run pytest -x --numprocesses=3 --dist=loadfile -v <selection>` (selections below; `runpy.sh` in the log directory wraps this).
    4. `scripts/mvn-isolated.sh install -pl lib/R`
    5. From `lib/R`, with the same `SPARK_CONF_DIR`: `Rscript -e 'library(sparklyr)' -e 'devtools::test(stop_on_failure = TRUE)'`
- **Does not show:** one run of each, not repeated, on a machine with other users (load varied from 3 to 11 during the runs). The prerequisite build was a recompile over a warm isolated repository, not a cold build. The Python runs omit the POM's `--cov` options and `-x`-independent extras (coverage reports), so they are a little faster than the POM's own test step. The Python tests were not run through the POM, only through pytest with the POM's environment. Not measured: the R filtered slice, the P2 slice with the four terminology files (excluded by instruction), per-execution times for the first R build (Maven prints none), and a cold Ivy cache.

## Timings

Load is the 1-minute load average from `uptime` before and after. "Other mvn" is `pgrep -fl "maven|mvn"`. This pattern also matches the Spark JVMs and Python workers of these runs, because their command lines contain `.private/mvn-isolated`, so the counts of 2 or 3 after a Python run are very probably my own leftover processes rather than other users' Maven builds. It was 0 before every Maven step and before the first Python run.

| Step                  | Command (abbreviated)                                                     | Wall time                                     | Tests run / passed / failed / skipped       | Workers                      | Load before / after | Other mvn before / after |
| --------------------- | ------------------------------------------------------------------------- | --------------------------------------------- | ------------------------------------------- | ---------------------------- | ------------------- | ------------------------ |
| Prerequisite          | `mvn-isolated.sh install -pl library-runtime -am -DskipTests`             | 89.6 s (Maven: 1:28)                          | n/a                                         | n/a                          | 2.88 / 5.45         | 0 / 0                    |
| Python set-up         | `mvn-isolated.sh generate-resources -pl lib/python`                       | 2.5 s (Maven: 1.8 s)                          | n/a                                         | n/a                          | 5.09 / 5.09         | 0 / 0                    |
| P1                    | `pytest tests --ignore=tests/cli` plus four terminology files ignored     | 84.9 s (pytest: 82.0 s)                       | 186 / 186 / 0 / 0                           | 3                            | 4.78 / 5.81         | 0 / 3                    |
| P2, first try         | E41 slice minus the four terminology files                                | 35.8 s                                        | stopped by `-x` after 19 of 30 / 18 / 1 / 0 | 3                            | 4.82 / 11.04        | 0 / 2                    |
| P2                    | E41 slice minus the four terminology files, plus `test_datasource_ndjson` | 41.2 s (pytest: 40.8 s)                       | 31 / 31 / 0 / 0                             | 3                            | 8.76 / 10.63        | 0 / 3                    |
| P3                    | three-test smoke option                                                   | 21.0 s (pytest: 20.5 s)                       | 3 / 3 / 0 / 0                               | 3                            | 10.02 / 8.67        | 0 / 3                    |
| P4                    | `pytest tests --ignore=tests/cli`                                         | 97.7 s (pytest: 97.4 s)                       | 212 / 212 / 0 / 0                           | 3                            | 8.67 / 7.86         | 3 / 3                    |
| R1                    | `mvn-isolated.sh install -pl lib/R`                                       | 162 s (Maven: 2:40)                           | 489 expectations / 489 / 0 / 0              | 1 Spark session (`local[1]`) | 7.55 / 3.89         | 0 / 0                    |
| R2                    | `devtools::test(stop_on_failure = TRUE)` in `lib/R`                       | 112.7 s                                       | 489 / 489 / 0 / 0                           | n/a                          | 3.69 / 4.03         | 0 / 0                    |
| R1 again (timestamps) | `install -pl lib/R` with `showDateTime`                                   | 162 s; tests passed, then failed at packaging | 489 / 489 / 0 / 0                           | n/a                          | 4.67 / 9.69         | 0 / 0                    |

R1 per-execution durations. Maven prints no per-execution times by default, and no testthat `Duration:` line appears in either log (the output ends in `[ FAIL 0 | WARN 0 | SKIP 0 | PASS 489 ]`). The second run, with timestamps on, gives: `install-dependencies` 18 s (18:25:57 to 18:26:15, packages already installed), `generate-docs` 3 s, `styler-check` under 1 s, `lintr-check` 3 s, `test` 136 s (18:26:21 to about 18:28:37, at load 4.7 to 9.7; R2 took 113 s at load 4 for the same tests). For the first run, `install-dependencies` was longer because it downloaded and compiled packages (devtools and its dependencies) from CRAN; it is not separated by timestamps, but the first run's total (162 s) less a test step of roughly 113 s leaves about 50 s for everything else.

The Python selections:

- P1: `tests --ignore=tests/cli --ignore=tests/test_udfs.py --ignore=tests/test_terminology_relations.py --ignore=tests/test_terminology_import.py --ignore=tests/test_local_terminology_config.py`
- P2: the 27 node ids of E41's "Python: proposed slice" command without `test_udfs.py`, `test_terminology_relations.py`, the two `test_terminology_import.py` tests and `test_local_terminology_config.py`, plus `tests/test_datasource.py::test_datasource_ndjson` (see below). Some of the node ids are parametrised and expand to more than one test, which is why 31 tests ran for 27 node ids.
- P3: `tests/test_search.py::test_search_to_column_apply_to_dataframe tests/test_view.py::test_view_on_ndjson tests/test_datasource.py::test_ndjson_write_returns_details`
- P4: `tests --ignore=tests/cli`

## How the tests were pointed at this checkout's jar

- `scripts/mvn-isolated.sh` writes `.private/mvn-isolated/spark-conf/spark-defaults.conf` with `spark.jars.ivy` and `spark.jars.ivySettings` pointing at this checkout's own Ivy directory and settings file, which resolve `au.csiro.pathling` only from `.private/mvn-isolated/m2`. The pytest runs export `SPARK_CONF_DIR` to that directory.
- The pytest output does not show Ivy resolution lines (the workers' Spark output is captured), apart from `:: loading settings :: file = .../.private/mvn-isolated/ivysettings.xml` in the captured setup output of the failing first P2 attempt, which confirms the isolated settings file was used.
- After the first pytest run, `.private/mvn-isolated/ivy/jars/au.csiro.pathling_library-runtime-11.0.0-SNAPSHOT.jar` (130048135 bytes, modified 18:15, when the first test ran) was byte-identical (`cmp`) to `.private/mvn-isolated/m2/au/csiro/pathling/library-runtime/11.0.0-SNAPSHOT/library-runtime-11.0.0-SNAPSHOT.jar`, the jar installed in step 1. The Ivy tree was this checkout's own (`ivy/cache` held `au.csiro.pathling`), so the `~/.ivy2*` caches were not used.
- The R tests ran through the Maven script (R1) and, for R2, with the same `SPARK_CONF_DIR`; they resolve the jar through the same Ivy settings.

## Failures and anything skipped

- E41's P2 slice, as written, fails: `tests/test_datasource.py::test_datasource_ndjson_mapper` fails on its own with `IllegalArgumentException: No data found for resource type: Condition`. It reads a module-scoped temporary directory that the preceding test, `test_datasource_ndjson`, writes to, so it depends on that test running first. Fix applied (the one fix tried): add `tests/test_datasource.py::test_datasource_ndjson` before it, after which all 31 passed. The first attempt's log (`P2.log`) was overwritten by the rerun; the 11 s single-test diagnosis is in `diag1.log`. E41's slice, and its command, need that test added.
- The second R build (R1 again) failed after its tests had passed, in `maven-source-plugin:jar-no-fork (attach-sources)`: `A zip file cannot include itself`. This is a leftover from the first build's artefact inside `lib/R` and is unrelated to the tests; it only affects running `install -pl lib/R` twice without cleaning. I did not clean or fix it.
- R1 ran the project's own `install-dependencies` step, which installed R packages from CRAN into the user's R library on its first run (this is the project's build, as the instructions allowed). I installed nothing by hand.
- Not run: the filtered R slice from E41, because the unfiltered R2 already showed the full test step is about 113 s and the slice saves about 14% by E41's own estimate.

## What a developer would wait for

- Python, from a checkout where `library-runtime` is already built and the venv exists: P1 about 85 s, P2 about 41 s, P3 about 21 s, at three workers. P1 is much shorter than CI's 375 s for the full run, because this machine has more headroom and no coverage reporting.
- Python, from a checkout that needs the Java prerequisite as measured here: about 90 s (build) + 2.5 s (set-up) + 85 s (P1) = about 3 min, or about 2.2 min with P2. A cold build would be longer; this build recompiled every module but found its dependencies cached.
- R: about 162 s through Maven (`install -pl lib/R`), or about 113 s for the tests alone once the dependencies are installed (R2). The Maven figure includes documentation generation, linting, styler, and, on a first run, package installation.
- Running both Python (P1) and R (R2) in sequence, after the Java build: about 85 + 113 = about 3.3 minutes.
