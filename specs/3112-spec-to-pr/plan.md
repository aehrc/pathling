# Plan: from a finished slice to a mergeable pull request

Consolidated on 2026-12-08 by the judge, not solved cold. It is the round-4 design in [research.md](research.md) with the
refinements of round 5 (in [spec.md](spec.md)) and the evidence gathered after round 4 (E36–E42)
folded in. Where this file is silent, [research.md](research.md) stands, including its decision
register D1–D42; the decisions this file changes are listed in section 9. Figures carry an
evidence id or are marked **(estimate)**. Spec #2884 is "Check schemas early, and read
invalid values as empty".

## 1. Summary

- **CI is the only place the merge requirements (V1–V3) are verified.** The local full
  build, run twice per slice today (E08), is dropped.
- **A local check runs before each push as an early warning.** It takes about 3–6 minutes
  for a typical slice **(estimate)** and about 7–10 minutes for a slice that changes what
  the Python and R wrappers call **(estimate)**.
- **The local check has three triggered parts:** the tests the slice changed, always; the
  SQL on FHIR view tests, when `fhirpath` is affected (TP1); a slice of the Python and R
  tests, when the slice changes a Java class a wrapper calls, a wrapper, or its tests (TP2).
- **CI gains an ANSI-off pass and a failing compliance run,** and a final job that fails if
  any required step did not run.
- **Review starts when the code is complete** and runs alongside the local check and CI.
- **Every test run reports to the test telemetry** (AC1): what ran, how it ended, and
  which module failed relative to the modules the slice changed. The telemetry decides
  which local checks stay.
- **A CI failure is reproduced locally before the next push** (AC2). Infrastructure
  failures are re-run, not re-pushed.
- **A change to an ask-first path in `.github/protected-paths.yml` needs the owner's
  approval before the commit.** The owner approves each slice once, by merging.
- **The floor is CI, and the largest gains left are two cache fixes in CI,** not design
  changes (section 7).

## 2. Flow

```mermaid
flowchart TD
  A["Slice's code complete, committed locally"] --> R["Review agent starts"]
  A --> L["Local check before push"]
  L --> L1["Protected-change check; compile and format"]
  L1 --> L2["Tests the slice changed, both ANSI settings"]
  L2 --> Q1{"fhirpath affected?"}
  Q1 -->|yes| L3["View tests, both ANSI settings"]
  Q1 -->|no| Q2
  L3 --> Q2{"Changes a class a wrapper calls, a wrapper, or its tests?"}
  Q2 -->|yes| L4["Python slice and R tests"]
  Q2 -->|no| P
  L4 --> P["Push; draft pull request; older CI run cancelled"]
  L -->|"any part fails"| F1["Record; fix locally; run the check again"]
  P --> C["CI: suites, ANSI-off pass, compliance, Verify gates"]
  C -->|"infrastructure failure"| F2["Record; wait; re-run failed jobs, no push"] --> C
  C -->|"test or build failure"| F3["Record; reproduce locally in the same ANSI setting; fix; see it pass"] --> L
  R -->|findings| F4["Fix"] --> L
  C -->|green| G["Ready check: CI green, no open findings, telemetry complete"]
  R -->|"no open findings"| G
  G --> S["Pull request marked ready; one summary posted"]
  S --> O["Owner reads the summary and merges"]
```

A fix that changes a protected expectation, an exclusion or a gate goes to the owner
before it is committed, from any of the fix boxes.

## 3. The local check

One script, `scripts/slice-check.sh`, runs the parts in this order and stops at the first
failure. Every Maven call goes through `scripts/mvn-isolated.sh` (E15).

| Part                   | Runs when                                                               | Command or selection                                                                                                          | Time                                                              |
| ---------------------- | ----------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| Protected-change check | always                                                                  | compares the commits with the protected-path list and approval files                                                          | seconds                                                           |
| Compile and format     | a Java module changed                                                   | `install -pl library-runtime -am -DskipTests`                                                                                 | 90 s incremental (E42); 2:52 in a fresh worktree under load (E07) |
| Changed tests          | always                                                                  | the test classes or files the slice added or changed; both ANSI settings in `encoders`, `io`, `fhirpath`, `library-api` (E03) | 0.5–2 min **(estimate)**                                          |
| View tests             | `fhirpath` is among the affected modules                                | `test -pl fhirpath -Dtest='au.csiro.pathling.views.**.*'` plus `AnsiSqlTypeParserTest` by name, once per ANSI setting         | about 40 s per setting quiet (E13), about 60 s loaded (E07)       |
| Python slice           | the slice changes a Java class a wrapper calls, a wrapper, or its tests | `tests` without `tests/cli` (DC5); without the four terminology files unless terminology changed (DC4); 3 workers             | 85 s without terminology, 98 s with (E42)                         |
| R tests                | same trigger as the Python slice                                        | all R tests                                                                                                                   | 113 s alone, 162 s through Maven (E42)                            |

Notes:

- **The Python selection is a rule, not a list.** A hand-picked list of 31 tests ran in 41 s
  but failed as first written, because one test depends on another (E42). The rule costs
  44 s more and needs no upkeep.
- **Leaving out terminology saves 13 s locally** (E42). It is kept because the owner asked
  for it (DC4).
- **R runs whole.** Its tests take under 2 minutes, and a slice would save about 14% (E41).
- **The wrapper trigger is a list of Java source paths,** kept in the repository beside the
  protected-path list and seeded from E41's entry-point tables. About 30 of the Python
  wrapper's roughly 75 Java calls go to classes outside `library-api` (E41), so the module
  boundary is not a usable trigger.
- **R on a machine without its packages** would install and compile them, which took
  12–17 minutes in CI (E39). The script checks for them first and, if they are missing,
  skips the R part and records that it was skipped.

What each kind of slice runs:

| Slice changes                                                 | Changed tests                              | View tests                | Python slice and R tests | Expected time           |
| ------------------------------------------------------------- | ------------------------------------------ | ------------------------- | ------------------------ | ----------------------- |
| `fhirpath` or a module it depends on, no wrapper-called class | yes                                        | yes                       | no                       | 3–6 min **(estimate)**  |
| A Java class a wrapper calls (in any module)                  | yes                                        | if `fhirpath` is affected | yes                      | 7–10 min **(estimate)** |
| `lib/python` or `lib/R`, or their tests                       | yes                                        | no                        | yes                      | 4–6 min **(estimate)**  |
| Build configuration                                           | yes                                        | if `fhirpath` is affected | no                       | 3–6 min **(estimate)**  |
| Release sync                                                  | full `fhirpath` suite, ANSI on (2:13, E13) | yes                       | yes                      | 9–12 min **(estimate)** |
| Documentation or specs only                                   | no                                         | no                        | no                       | seconds                 |

## 4. CI

As in [research.md](research.md), section 3, stage 3:

- A second step with `-Dpathling.test.ansiEnabled=false` in each Java test job of
  `encoders`, `io`, `fhirpath` and `library-api`, in the same job so that no extra
  dependency resolution is added (E35).
- `FhirViewShareableComplianceTest` run by name under both settings, exclusions in force,
  a failure failing the job (E14). The job already checks out the submodule (E31).
- A step that lists failing classes on failure, for the test telemetry.
- A final "Verify gates" job that fails unless every selected suite passed, every ANSI-off
  step ran and passed, and the compliance steps ran the expected number of tests.
- Superseded runs on the same pull request are cancelled.

The compliance class is run as its own steps with `-Dtest`, not through the shard table:
a shard's include file adds to the POM's patterns, and the POM excludes the class (E44).
Named with `-Dtest` it ran 124 tests with no failures under each ANSI setting, in about
30 s each locally (E44).

## 5. Failures, approval and the ready check

Unchanged from [research.md](research.md), sections 4 and 5, except the protected-path
list and the ready check:

- An infrastructure failure in CI is re-run after a short wait, failed jobs only, twice at
  most, then it goes to the owner. Maven Central rate limiting was 5 of 14 failed runs
  (E35).
- A test or build failure in CI must be reproduced locally in the same ANSI setting, fixed,
  and seen to pass under both settings before the next push. A `pre-push` hook refuses the
  push otherwise (AC2).
- A failure that will not reproduce gets one CI re-run. If that passes, an issue is opened
  for a suspected flaky test and the test is left alone. If not, it goes to the owner.
- The same class failing on three CI runs, or review findings open after three rounds, go
  to the owner.
- **The protected paths are the ones in `.github/protected-paths.yml`,** the list the
  repository already has, with its three levels. Round 4's `.github/protected-paths.txt`
  and its E12 candidate list are dropped, so agents, hooks and CI read one list:
    - **frozen:** never changed. The existing "Check protected paths" CI job already fails
      a pull request that changes one; nothing is added.
    - **ask-first:** any change needs the owner's approval before the commit. The approval
      is recorded as round 4 describes: an approval file under
      `specs/expectation-approvals/`, and a commit trailer
      `Expectation-Approval: <file>` naming it. A `pre-commit` hook and the "Check
      protected paths" job both check that each commit touching an ask-first path has a
      trailer naming an approval file that covers the paths and precedes the commit. The
      level includes `.github/**`, so the gate files under A2 and the list itself are
      covered.
    - **review-at-merge:** changed freely. The ready summary lists the modified and
      deleted tests, as the pull request description does today.

    Changes to existing tests under `fhirpath/src/test/java/` are therefore listed at merge,
    not approved before the commit, which narrows A1 to the list's ask-first level. Agents
    and the owner share one GitHub identity (E34), so this guards against forgetting, not
    forgery; the owner's reading of the summary before merging is the control.

- The ready check confirms CI is green on the head commit, the review has no open findings
  and the telemetry is complete, then marks the pull request ready and posts one summary. The
  owner's merge is the approval. Agents never merge.
- **The telemetry is complete** when every check `slice-check.sh` would select for the head
  commit has a passing record for that commit, made on a clean working tree, and every
  failed CI run of the pull request is recorded. A record from an earlier commit of the
  branch does not count: a dependent module's tests that passed before a later slice
  changed a module they depend on say nothing about the pushed code. A check that was
  skipped, or run outside the script without a record, shows up as a missing record.
- **The summary quotes those records** (check, ANSI setting, result and short commit hash)
  instead of describing the checks in prose, so that the owner can see that each one ran on
  the head commit.

## 6. Test telemetry, and how often a dependent module fails

"Test telemetry" is the name for the record AC1 asks for: every test run reports what it
ran and how it ended, automatically, to one place, from which failures can be counted by
kind. Round 4 called it the AC1 log. Each record
holds the stage, the check, the ANSI setting, the result, the kind and the failing
classes. Three fields are added. The first ties each record to the code it tested:

- **commit:** `git rev-parse HEAD` at the start of the run, with a dirty flag when the
  working tree has uncommitted changes.

Without it, records cannot be grouped by push, a failure cannot be matched with the push
where it was first seen, and the ready check cannot tell a run on the head commit from one
on an earlier commit of the branch (section 5).

The other two are there so that failures in dependent modules can be counted:

- **changed modules:** the modules the slice's diff touches, from `module_graph.py`;
- **failing module:** the module (or `python`, `r`) the failing check belongs to.

From these the report derives a **relation** for every failure:

| Relation    | Meaning                                                            | What it tells us                              |
| ----------- | ------------------------------------------------------------------ | --------------------------------------------- |
| `changed`   | the failing module is one the slice changed                        | the slice's own tests caught it               |
| `dependent` | the failing module depends on a changed module but was not changed | an upstream change broke something downstream |
| `unrelated` | neither                                                            | flaky test, infrastructure, or a broken base  |

`slice-check.sh report` then prints, for each pair of changed module and failing dependent
module, how many pushes touched the changed module and how many of them failed in the
dependent one, split by where the failure was found (local check or CI). Examples of the
questions it answers:

- Of the pushes that changed `fhirpath`, how many failed the view tests? (TP1)
- Of the pushes that changed a wrapper-called class, how many failed Python or R? (TP2,
  E40)
- Of the pushes that changed `encoders`, how many failed in `fhirpath` or `library-api`,
  which the local check does not run?

### Keeping the count honest when a dependent test runs locally

A dependent test that runs locally and fails is fixed before the push, so CI never sees
that failure. Counting CI failures alone would then understate how often an upstream
change breaks a dependent module, which is the flaw in E35's counts. Three rules keep the
telemetry usable:

- **A failure is counted where it is first seen.** The rate for a pair of modules is the
  local failures plus the CI failures, over the pushes that changed the upstream module.
  The CI count alone is never used.
- **The local check runs the slice's own tests first and stops at the first failure.** A
  dependent test therefore runs only on code whose own tests pass, so a failure there is
  exactly the case of interest: passed upstream, failed downstream.
- **The telemetry is written where every local test run passes through, not only in the
  check script.** An agent that runs the view tests by hand while developing, fixes them,
  and then runs the script would leave no trace. All local Maven runs already go through
  `scripts/mvn-isolated.sh` (E15), so that script writes a record for every invocation
  that runs tests: the commit, the modules and test selection, the ANSI setting, the result,
  and the failing classes from the Surefire reports. This replaces round 4's D15, which recorded
  script-run checks only. Python and R tests started outside Maven are not covered by
  this; they would need a small recording hook in the test set-up (a pytest plugin and a
  testthat reporter), which is left as a later step.

A run made while the code is still being written is marked `development`, and a run made
by the check script `pre-push`. Rates are reported for both together and for `pre-push`
alone, since development runs include failures that are part of normal test-first work.

Dependency download failures, such as Maven Central rate limiting, are counted in the same
telemetry under the kind `infrastructure`, with the failing step.

The rule for acting on the telemetry is round 4's D25, with two amendments:

- **A check is added** to the local check when its failure rate per push, times about 25
  minutes per CI round **(estimate)**, exceeds its local cost. The rate is taken where
  each failure is first seen, local plus CI, over the pushes that changed the upstream
  module. Round 4 used the CI rate alone, which the first rule above rules out.
- **A check is dropped** when the 95% upper bound of its local failure rate, by the rule
  of three (3/_n_ with no failures), falls below its cost divided by 25 minutes. For the
  view tests, at about 1.5 minutes, that needs about 50 pushes with no failure.
- **A check the owner asked for** (TP1, TP2) is dropped only with the owner's agreement,
  even when the rule says to drop it.

The first review is after 10 slices or 30 pushes, whichever is later.

The telemetry lives in one file per machine, shared by all worktrees. It starts when the
script lands, before any other change, so that a baseline exists under today's practice.

## 7. Expected effect, and the floor

| Segment                      | Today                    | Proposed                                                                                                                |
| ---------------------------- | ------------------------ | ----------------------------------------------------------------------------------------------------------------------- |
| Local, before the first push | 25–28 min reported (E08) | 3–6 min, or 7–10 min with the wrapper slice **(estimate)**                                                              |
| Review                       | after CI                 | alongside                                                                                                               |
| CI                           | 15–21 min (E02)          | about 14–15 min when the R package cache hits; 20–30 min when it misses (E39) **(estimate for the proposed Java jobs)** |
| Clean first pass             | about 40–49 min          | about 17–25 min on a cache hit, 23–40 min on a miss **(estimate)**                                                      |

What bounds the result from below is CI:

- **With the R package cache hit,** the R job takes 9–14 minutes (E39). The Python job,
  12.7–14.8 minutes (E02), and the Java jobs with the ANSI-off step in the same job, about
  13–14 minutes **(estimate)**, are then about equal.
- **With a miss,** the R job takes 20–30 minutes, because 47 of 119 R packages are compiled
  from source (E39). The cache missed in 4 of 10 runs.

So [research.md](research.md)'s plan to lower the floor by splitting the R tests is withdrawn: the R
tests take 3–5 minutes (E39). The changes that would lower the floor are:

1. Make the R package cache available to every pull request's first run. The likely cause
   of the misses is that a cache saved by one pull request is not visible to another and
   nothing saves one on the base branch; this is inferred, not confirmed (E39).
2. Find out why dependency resolution still hits rate limiting although the Maven
   repository is restored from a cache (E37). The cache is saved only on the default
   branch, which is older than the release branch (E04); whether that is the cause is not
   checked.
3. After those, move the ANSI-off pass into its own jobs if the Java jobs become the
   bound, accepting more dependency fetches.

## 8. Changes and their order

As in [research.md](research.md), section 6, with these differences:

- **C1** also carries the three added telemetry fields, the `report` by relation, and the
  ready check's test for complete telemetry on the head commit.
- **C2** creates no list of its own. It adds `specs/expectation-approvals/`, the trailer
  check for ask-first paths to the `pre-commit` hook and to the existing "Check protected
  paths" job, and the list of wrapper-called Java source paths, seeded from E41. The job
  and the list are under `.github/**`, so C2 is itself an ask-first change.
- **C6** (the pre-push check) includes the Python slice and R tests, behind their trigger.
- **C10** is replaced: fix the R package cache and the Maven repository cache in CI, after
  confirming the causes. Sharding the R tests is dropped.

**Hooks need one more change (E43).** Hooks are enabled in every worktree, but
`core.hooksPath` points at the main checkout's `.githooks` directory, which is on `main`.
A hook added on the release branch would therefore not run anywhere until it reaches
`main`. Before the hooks are switched on in C8, either `core.hooksPath` is set to the
relative path `.githooks`, so that each worktree runs its own branch's hooks, or the hook
files in the main checkout are kept as thin launchers that call the script in the current
worktree. The first is the smaller change; it is local git configuration, so it is also
written into the standing instructions for new clones.

The order rule is unchanged: the instruction that drops the local full build takes effect
on a branch only after the ANSI-off CI pass has been seen green there.

## 9. Decisions changed from round 4

| Round 4 decision                                                                                                                     | Now                                                                                                                                                                                              | Why                                                                                                                                                                                                                |
| ------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| D9, D28: Python and R are not run locally except to reproduce a CI failure                                                           | A Python slice and the R tests run locally when a wrapper-called class, a wrapper or its tests change                                                                                            | TP2; E40. Round 4's reasons rested on failure counts taken after a full local build (E35) and on an R time that was mostly package installation (E39). Measured cost: about 85–98 s and 113–162 s (E42).           |
| D15: only runs made through `slice-check.sh` are recorded                                                                            | Every `mvn-isolated.sh` invocation that runs tests is recorded; development runs are marked `development`                                                                                        | A dependent test fixed by hand before the script runs would otherwise leave no trace, and the rates would understate how often upstream changes break it (section 6)                                               |
| D19, D20 and A1's list: `.github/protected-paths.txt`, seeded from E12; a change is any modified or deleted line in a protected test | `.github/protected-paths.yml` is the list. Any change to an ask-first path needs an approval file and trailer; review-at-merge changes are listed in the ready summary; frozen paths stay frozen | The repository already has this list and a CI job that checks it, and two lists would drift apart. It is the owner's list, which closes N15. The owner chose it on 2026-12-16, narrowing A1 to the ask-first level |
| D25: rule for moving checks in or out of the local check                                                                             | Same thresholds; the add rate counts failures where first seen, local plus CI; owner-requested checks are dropped only with the owner's agreement                                                | Counting CI failures alone understates the rate once a check runs locally (section 6); TP1 and TP2 are the owner's                                                                                                 |
| D14: telemetry fields                                                                                                                | Three fields added: commit (with a dirty flag), changed modules, failing module                                                                                                                  | The commit ties a record to the code it tested; the other two count failures in dependent modules (section 6)                                                                                                      |
| Stage 4: ready check and summary                                                                                                     | Complete means a passing record for the head commit, on a clean tree, for every selected check; the summary quotes the records                                                                   | Local results from an earlier commit were reported as covering the pushed code, and a skipped suite left no trace (comment on this pull request, 2026-12-15)                                                       |
| D31: lower the floor by splitting the R tests                                                                                        | Fix the R package cache and the Maven cache                                                                                                                                                      | E39, E37                                                                                                                                                                                                           |
| Expected effect: floor of about 21 min from the R job                                                                                | About 14–15 min on a cache hit, 20–30 on a miss                                                                                                                                                  | E39                                                                                                                                                                                                                |

## 10. Not verified

- Local times are one run each, on a quiet machine (E13, E42). The local time of the full
  `io` and `library-api` suites, and of `fhirpath` with ANSI off, is not measured.
- Whether today's 25–28 minutes is for one build or both (E08).
- The cause of the R cache misses and of the rate limiting (E37, E39).
- How often a push fails any local check. The test telemetry in section 6 exists to find out.

## Parked follow-ups

Side topics raised while working on the problem, set aside on the owner's instruction
(2026-12-08) to stay on the task. Earlier ones (validation levels, detecting when ANSI off
is needed, Python and R under ANSI, primitive metadata mode, Python and R test
partitioning) were listed in an earlier write-up of this design, which is not kept.

| #   | Topic                                                                                                                                                   | What is known                                                                                                                                                                                                                                                                                                                                                                          | Source                                |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------- |
| F1  | Assess the design in which `library-api` is a facade over the upstream modules for the Python and R libraries.                                          | The facade is not complete: about 45 of the Python wrapper's roughly 75 Java calls are on `library-api` classes; the rest go straight to configuration builders in `encoders` and `terminology`, the terminology UDF class, `fhirpath` result types, and the external `au.csiro.fhir` bulk client. R is similar. Whether to close the facade, or drop the idea, has not been assessed. | owner's question, 2026-12-08; E41     |
| F2  | A reflection check per language that every Java class and method the wrappers call still exists with the expected parameters.                           | Spark has one such test, for function names only (`test_function_parity`). E41's entry-point tables are the input it would need. It would be new test code.                                                                                                                                                                                                                            | E41; Spark repository at `2b2742d5e1` |
| F3  | R's bulk wrapper may call Java names that no longer exist.                                                                                              | `pathling_read_bulk` uses `au.csiro.pathling.auth.AuthConfig$AuthConfigBuilder` and plural method names; Python uses `au.csiro.fhir.auth.AuthConfig` and singular names. No R test calls the function. Not confirmed.                                                                                                                                                                  | E41                                   |
| F4  | Wrapper entry points with no test in either language: most bulk export options, `getVersion`, terminology import options and dialect aliases in Python. | Listed in E41.                                                                                                                                                                                                                                                                                                                                                                         | E41                                   |
| F5  | Seven of the nine excluded SQL on FHIR compliance cases now pass, so their exclusions look obsolete.                                                    | E14.                                                                                                                                                                                                                                                                                                                                                                                   | E14                                   |
| F6  | The R package cache in CI misses in about 4 of 10 runs, and the Maven repository cache is saved only on the default branch.                             | E37, E39. Candidate home: issue #3030 (Review the slowest tests for value and speed); #3029 is closed. Nothing has been filed.                                                                                                                                                                                                                                                         | E37, E39                              |
