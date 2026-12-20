# Spec: run any command, not only Maven, in the isolated build environment

Issue [#3149](https://github.com/aehrc/pathling/issues/3149). Decisions agreed with the owner on
2026-12-21 and recorded in [`research.md`](research.md). The fuller redesign that this spec leaves
out is [#3163](https://github.com/aehrc/pathling/issues/3163).

## Problem Statement

`scripts/mvn-isolated.sh` (#2875) isolates a checkout's build from the other checkouts on the
machine, but only for what Maven starts. A Python or R test, a script or a FHIRPath evaluation run
directly resolves `library-runtime` from the shared `~/.m2` and Ivy cache, which may hold another
checkout's build. It passes without error, because the version string matches.

So agents and developers check Python and R changes through full Maven runs, because that is the
only isolated route, and the agent guidance tells them to. In the #2922 session the Python and R
work spent about 28 minutes in Maven runs, and in #2918 a Python fix went through ten consecutive
Maven runs. For the same reason, review findings about FHIRPath behaviour are reasoned about rather
than run on the code under review: in the review of #3145, three of five Required findings were
posted unrun.

## Solution

A developer or agent can run any command in the same isolated environment that `mvn-isolated.sh`
gives Maven, so a single test file, a script or an expression evaluation uses the checkout's own
build without a Maven run. The existing script keeps working as it does today. The agent guidance
says when to run things directly and how.

## User Stories

1. As an agent fixing a Python test, I want to run that one test file directly against the
   checkout's build, so that each iteration takes seconds rather than a Maven run.
2. As an agent fixing an R test, I want the same for one R test file, once the R package and its
   test data are prepared.
3. As a reviewer, I want to evaluate a FHIRPath expression on the checkout's build, through the
   `pathling fhirpath` command or `PathlingContext.evaluate_fhirpath`, so that a finding rests on an
   executed result.
4. As a developer exploring behaviour, I want to run a script or an interactive session against the
   checkout's build.
5. As a developer, I want `scripts/mvn-isolated.sh` to behave exactly as it does today, so that
   existing documentation, skills and habits keep working.
6. As an agent, I want the always-loaded guidance to tell me to run single tests and expressions
   directly after a Java change, so that I do not default to a full Maven run.

## Requirements

- **FR-1.** `scripts/isolated.sh <command…>` runs the command in the isolated environment of the
  checkout it is run from: the checkout's own Maven local repository with the shared one as a
  read-only fallback, and Spark resolving Pathling only from that repository through the checkout's
  own Ivy cache.
- **FR-2.** Any Maven started under `isolated.sh`, directly or by another process, uses the
  checkout's own Maven local repository.
- **FR-3.** A Maven older than 3.9 run as the command itself is isolated too, and never installs into
  the shared repository.
- **FR-4.** Any Spark session started under `isolated.sh` through `spark-submit`, including pyspark
  and sparklyr, resolves `library-runtime` from the checkout's own repository, and picks up a rebuilt
  jar without any cache being cleared.
- **FR-5.** `scripts/mvn-isolated.sh <args>` behaves as before, and is equivalent to
  `scripts/isolated.sh mvn <args>`.
- **FR-6.** These keep their current behaviour: the user's own `SPARK_CONF_DIR` is carried over, with
  the isolated Ivy settings taking precedence; `MVN_ISOLATED_SHARED_REPO` selects the shared
  repository; options in the user's `MAVEN_ARGS` still reach Maven; an option given on Maven's
  command line still overrides the script's; a nested run is safe.
- **FR-7.** `isolated.sh` with no command prints its usage and fails.
- **FR-8.** No POM, library or test code changes.
- **FR-9.** CONTRIBUTING.md's "Isolated builds" section describes `isolated.sh`; the one-time
  preparation for Python and for R, and what makes it stale; the commands for a single test file and
  for exploration; that commands run from the checkout root; and that the suites still run through
  Maven once before pushing. "Clearing the Ivy cache" points to it.
- **FR-10.** `.claude/CLAUDE.md` replaces its stale-jar gotcha with a rule, beside its rule to run
  Maven through `scripts/mvn-isolated.sh` in a worktree, to check Python and R changes with single
  direct runs, with example commands. Its FHIRPath section gains a
  rule to run an expression to see what it returns, rather than reason about it, noting that each
  run starts a Spark session, so several expressions belong in one script.
- **FR-11.** The `implement-pathling` skill names `scripts/isolated.sh` for direct Python and R runs.

## Success Criteria

Checked by hand, with the commands and key output in the pull request:

- **SC-1.** A direct pytest file resolves `library-runtime` from `.private/mvn-isolated/m2`.
- **SC-2.** A direct R test file does too.
- **SC-3.** A direct `pathling fhirpath` or `evaluate_fhirpath` run works.
- **SC-4.** After a rebuild of `library-runtime`, a direct run picks up the new jar.
- **SC-5.** `scripts/mvn-isolated.sh` and a nested run behave as before.
- **SC-6.** Fresh agents, asked to check or fix a Python test and to check a FHIRPath review
  finding, run them directly rather than through Maven or by reasoning. If they do not, the
  guidance is revised.

## Out of Scope

- Isolating through environment variables and a committed `ivysettings.xml`, which would remove the
  generated `SPARK_CONF_DIR` and its remaining problems, and loading `library-runtime` from a given
  jar (formerly #3160). Both are in #3163.
- Pinning Spark settings that affect test outcomes, such as logging. A test that depends on one
  isolates it itself, as #3143 does.
- Making isolation the default for a bare `pytest`, `Rscript` or `mvn`.
- A skill for evaluating expressions on a checkout's build, unless SC-6 shows the guidance is not
  enough.
