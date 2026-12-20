# Research: run any command in the isolated build environment

Issue [#3149](https://github.com/aehrc/pathling/issues/3149). Each decision below was agreed with
the owner in a grilling session on 2026-12-21. The issue first proposed a redesign around environment
variables; the session scoped it down to the minimal change in [`spec.md`](spec.md), and moved the
redesign to [#3163](https://github.com/aehrc/pathling/issues/3163).

## Sources

| Ref    | Source                                                              |
| ------ | ------------------------------------------------------------------- |
| SCRIPT | `scripts/mvn-isolated.sh` on `release/11.0.0` (commit `42fca5b5af`) |
| MVN    | The Maven 3.9.9 launcher, `libexec/bin/mvn`                         |
| RCTX   | `lib/R/R/context.R` and `lib/R/tests/testthat/helper_default.R`     |
| PYPOM  | `lib/python/pom.xml`                                                |
| RPOM   | `lib/R/pom.xml`                                                     |
| CLI    | `lib/python/pathling/cli/fhirpath.py`                               |

## R1. Scope: generalise the existing script, not the redesign

- **Finding**: SCRIPT already sets up the whole isolation before its last line, which is the only
  Maven-specific part: `exec mvn "-Dmaven.repo.local=…" "-Dmaven.repo.local.tail=…" "$@"`. pyspark and
  sparklyr both start Spark through `spark-submit`, which reads the generated `SPARK_CONF_DIR`.
  Running another command in place of `mvn` therefore isolates it.
- **Decision**: change the ending of the script so it runs any command. No change to the Ivy
  settings, the Spark configuration it generates, or any library code.
- **Rejected**: the issue's original proposal (environment variables `MAVEN_ARGS`,
  `PYSPARK_SUBMIT_ARGS` and `SPARKLYR_CONFIG_FILE`, a committed path-free `ivysettings.xml`, and an R
  change to build the connection config from `sparklyr::spark_config()`). It also removes the
  generated configuration's problems (R9), but needs a library change in R and more verification,
  and the main need, running single tests and expressions directly, does not depend on it. Moved to
  #3163 with its evidence.

## R2. R needs no code change

- **Finding**: the R tests are isolated today when Maven starts them, through the same
  `SPARK_CONF_DIR`. RCTX passes only `spark.sql.*` and Delta options in `sparklyr.shell.conf`, and no
  Ivy option, so the generated `spark-defaults.conf` applies unchanged. The original proposal needed
  an R change only because it dropped `SPARK_CONF_DIR`: sparklyr reads no `PYSPARK_SUBMIT_ARGS`, and
  the bare `list(...)` RCTX passes as its config makes sparklyr skip `SPARKLYR_CONFIG_FILE`.
- **Decision**: no R change. A direct R run needs one Maven run of `lib/R` through the script first,
  because Maven generates `lib/R/DESCRIPTION` and copies the test data into
  `lib/R/tests/testthat/testdata` (RPOM, line 217). Maven runs the tests with `devtools::test()`
  after `library(sparklyr)`, which loads the package from source, so a direct run does the same and a
  change to the R code needs no rebuild. This is documented, not changed.
- **Verified**: `devtools::test("lib/R", filter = "udfs-member_of")` under the script passed, and Ivy
  recorded `library-runtime` as resolved by `isolated-m2` during the run. Without
  `library(sparklyr)` the test fails with `could not find function "sdf_sql"`.

## R3. `isolated.sh` holds the logic; `mvn-isolated.sh` becomes a wrapper

- **Decision**: `scripts/isolated.sh <command…>` is the implementation, and `scripts/mvn-isolated.sh`
  becomes `exec "$(dirname "$0")/isolated.sh" mvn "$@"`.
- **Rejected**: removing `mvn-isolated.sh` and updating every reference to `isolated.sh mvn …`. It
  gives one name, but breaks documentation, skills, habits and other branches that use the old one.

## R4. Maven options travel in `MAVEN_ARGS`, and on the command line for `mvn`

- **Finding**: MVN builds its arguments as `${CLASSWORLDS_LAUNCHER} ${MAVEN_ARGS} "$@"` (line 207),
  so `MAVEN_ARGS` comes before the command line. When both set the same property, the later one wins:
  with `MAVEN_ARGS="-Dx=env"` and `-Dx=cli`, `help:evaluate -Dexpression=x` printed `cli`, and with
  `maven.repo.local` set both ways, Maven created only the directory given on the command line.
  Reproduced with Maven 3.9.9 by
  [`evidence/maven-args-precedence.sh`](evidence/maven-args-precedence.sh); output in
  [`evidence/maven-args-precedence.out`](evidence/maven-args-precedence.out).
  Today SCRIPT leaves the user's `MAVEN_ARGS` alone, so Maven sees the user's `MAVEN_ARGS`, then the
  script's options, then the user's command-line arguments. The script's options override a
  repository set in `MAVEN_ARGS`, and a repository given on the command line overrides the script.
- **Decision**: export `MAVEN_ARGS` with the repository options appended to the user's own, so that
  any Maven started under the wrapper is isolated, including one started by another process. When
  the command is `mvn`, also pass them on the command line, as today. The order Maven sees, and so
  the precedence above, is unchanged; the duplicate options are harmless.
- **Rationale for both**: Maven older than 3.9 ignores `MAVEN_ARGS`, and would install into the shared
  repository without an error. CONTRIBUTING.md requires 3.9, but the guard costs one condition.
- **Rejected**: `MAVEN_ARGS` only, which relies on 3.9; the command line only, as today, which leaves
  a nested Maven unisolated.

## R5. Settings that affect test outcomes are not pinned

- **Question**: raised in a comment on #3149 about #2927. The user's `log4j2.xml` reaches the tests
  under the script, and a logging configuration that writes to stdout fails a CLI logging test.
- **Decision**: isolation covers caches and jars only. The user's `SPARK_CONF_DIR` is carried over as
  today, and a test that depends on a setting isolates it itself, as #3143 does.
- **Rejected**: having the environment drop or override outcome-affecting settings. It needs its own
  mechanism and a rule for which settings count.

## R6. Behaviour kept as it is

- **Decision**: `MVN_ISOLATED_SHARED_REPO` keeps working. The checkout is still worked out from the
  current directory, as SCRIPT does so that a run from a submodule isolates the checkout containing
  it. `isolated.sh` with no command prints its usage and fails, rather than starting a shell.

## R7. What a direct run needs, and what it gives

- **Finding**: a direct Python run needs `library-runtime` installed into the checkout's repository,
  and `lib/python/pathling/_version.py`, which Maven generates from the POM (PYPOM, line 164) and git
  ignores; it goes stale only when the version changes. The test data comes from
  `library-api/src/test/resources`, already in the checkout. Maven also sets `PYTHONPATH` and
  `PYSPARK_PYTHON` for its pytest run (PYPOM, line 273); `uv run` puts the project's `.venv` first on
  the `PATH`, which gives the same result: `test_context_configuration.py` run directly under the
  script passed, 9 tests in 29 seconds, with `library-runtime` found in `isolated-m2`.
- **Finding**: the isolation applies to any Spark session the command starts, so it covers scripts,
  interactive sessions, `PathlingContext.evaluate_fhirpath`, `fhirpath_to_column`, `datasource.view`,
  and in R `pathling_evaluate_fhirpath`, `pathling_filter` and `ds_view`. The `pathling fhirpath`
  command takes one expression per run (CLI, line 86), and each run starts a new Spark session.
- **Decision**: document the one-time preparation for each language and the commands for tests and
  exploration, run from the checkout root. Only a Java change, a version change, or for R a change to
  the package needs Maven again.

## R8. Where the guidance lives

- **Decision**: CONTRIBUTING.md holds the full instructions. `.claude/CLAUDE.md` holds two short rules,
  each opening with the moment it applies to and carrying one example command, because it is the only
  instruction file an agent is sure to read: one for checking Python and R changes, in the gotchas,
  and one for seeing what an expression returns, in the FHIRPath section, with one sentence on
  batching several expressions into one script. `implement-pathling` gets one line.
- **Rejected**: a separate skill, such as one for testing expressions. A skill helps only once it is
  loaded, and the failure being fixed is an agent defaulting to Maven without loading anything; the
  content is a rule and a few commands, which a skill would duplicate. A skill becomes worthwhile if
  a method emerges for evaluating expressions on a checkout's build, such as for review (R11).
- **Rejected**: the `pathling-python` skill, which the issue listed. It is a cheat sheet for users of
  the Python API, so development workflow there reaches the wrong readers.

## R9. What the minimal change leaves

Recorded so that #3163 can weigh them. Unchanged from today:

- The user's own Spark configuration, `log4j2.xml` included, still reaches the tests (R5).
- A bare `pytest`, `Rscript` or `pathling fhirpath` still silently uses the shared caches.
- Every run writes the generated configuration, so concurrent runs in one checkout with different
  `SPARK_CONF_DIR` values replace each other's settings.

New with this change:

- Everything the command starts inherits the isolation, which is broader than Maven's children.
- A run that finds its own generated directory in `SPARK_CONF_DIR`, because it is nested inside
  another or because the directory was exported for a shell, leaves the generated configuration as it
  is. Before, it treated that as having no configuration of the user's own, and deleted the copies of
  the user's files and settings, for the outer run too. Nesting is more likely now that any command,
  such as a shell, can run under the script, so this is fixed here rather than left to #3163. If
  the directory holds no generated configuration, for example because `.private` was cleared inside
  such a shell, the run writes it, or Spark would fall back to the shared Ivy cache. Reproduced by
  [`evidence/nested-run-without-config.sh`](evidence/nested-run-without-config.sh).
- A hook or permission allowlist outside the repository that matches `scripts/mvn-isolated.sh` does
  not match `scripts/isolated.sh`. Within the repository, only `.claude/CLAUDE.md` and
  `implement-pathling` name the script, and both keep working.

## R10. Verification is by hand

- **Decision**: SC-1 to SC-6, with the commands and key output in the pull request, including fresh
  agents as a check that the guidance changes what they do.
- **Rejected**: a CI smoke check, which adds CI time and upkeep for developer tooling that CI does not
  use.
- **Verified (SC-6)**: two fresh interactive sessions, one asked whether a Python test file passes
  after a Java change and one asked to check a FHIRPath review finding, each ran it directly through
  `scripts/isolated.sh`, the first after one preparing Maven run. Tasks and reports in
  [`evidence/sc6-probes.md`](evidence/sc6-probes.md).

## R11. Related issues

- **Decision**: #3149 is rewritten to this scope. #3163 carries the original proposal and its
  evidence word for word, and #3160's proposal to load `library-runtime` from a given jar as a second
  option. #3160 is closed as superseded by #3163: this change covers its need, evaluating an
  expression on a checkout's own build without a hand-built session, and what it still adds,
  evaluating a jar the checkout did not build, is weighed in #3163.
- **Decision**: a method or skill for evaluating expressions on a checkout's build, for review, is
  filed only if SC-6 shows the guidance is not enough.
- **Decision**: the pull request targets `release/11.0.0`.
