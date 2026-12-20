# Research: the round-4 design and its decision register

[plan.md](plan.md) builds on this design and wins where the two differ; its section 9 lists the
differences. Solved cold from the problem in [spec.md](spec.md), the refinements of round 4
and [evidence/](evidence/README.md) (E01 to E35). Every
figure carries an evidence id or is marked **(estimate)**. Spec #2884 is "Check schemas
early, and read invalid values as empty".

## 1. Summary

- **CI becomes the single place where V1, V2 and V3 are verified.** The local full build,
  run twice per slice today (E08), is dropped. Local checks become an early warning that
  is chosen by measured value, not a second verification.
- **CI gains an ANSI-off pass and a gating compliance run.** In each Java test job of the
  four modules that read the switch (`encoders`, `io`, `fhirpath`, `library-api`; E03),
  the same suite runs a second time with `-Dpathling.test.ansiEnabled=false`. The
  `fhirpath` job also runs `FhirViewShareableComplianceTest` by name under both settings,
  with its exclusions on, so a failure fails the job (E07, E14). A final "Verify gates"
  job fails if any of these did not run.
- **Before each push, a short local check (about 3 to 6 minutes, estimate) runs.** It
  compiles and format-checks the core, runs the slice's changed test classes under both
  settings, and, whenever `fhirpath` is affected, runs the SQL on FHIR view tests under
  both settings, as TP1 asks (about 40 s each on a quiet machine, E13).
- **The review agent starts when the code is complete and runs alongside the local check
  and CI.** It no longer waits for either. The agent acts on the first failing CI job,
  which arrives within about 8 to 14 minutes. It does not wait for the R job, which
  takes about 21 minutes (E02).
- **Every check is recorded (AC1), and a CI failure must be reproduced and then pass
  locally before the next push (AC2).** One script writes the records to an append-only
  log shared across worktrees. A `pre-push` hook refuses a push after a failed CI run
  until the log shows the failure reproduced and then passing in the same ANSI setting.
- **Failures that the code did not cause get a re-run, not a push.** Maven Central
  rate-limiting is the most common CI failure (5 of 14 failed runs; 5 of 6 on spec
  #2884; E35). The response is to re-run only the failed jobs after a short wait. A new
  run supersedes an older one on the same pull request, and the older one is cancelled.
- **Protected expectations and gates are guarded by a tripwire.** A file lists the
  protected paths. A change to one needs a commit trailer that points to an approval
  file written before the commit. A `pre-commit` hook checks this locally and a CI
  check checks it again. The owner approves each slice once, by merging after reading
  one summary. Agents never merge.
- **Changes land on `release/11.0.0` first and reach `issue/2884` through the usual
  release sync, so later specs inherit them (DC3).** The instruction that drops the
  local full build takes effect only once CI runs the ANSI-off pass on the integration
  branch, so V2 is never left without a check.

## 2. Flow

```mermaid
flowchart TD
  A["Slice's code complete, committed locally"] --> R["Review agent starts on the local commit"]
  A --> S1["Stage 1: pre-push check, local, about 3-6 min"]
  S1 -->|fails| F1["Record it; fix locally"] --> S1
  S1 -->|passes| S2["Stage 2: push; draft pull request opened or updated; older CI run cancelled"]
  S2 --> S3["Stage 3: CI - suites, ANSI-off pass, compliance under both settings, Verify gates"]
  S3 -->|"a job fails: infrastructure"| F2["Record it; wait 5 min; re-run failed jobs only, no push"] --> S3
  S3 -->|"a job fails: test, compile or format"| F3["Record it; reproduce locally in the same ANSI setting"]
  F3 --> P{"Does the fix change a protected expectation, an exclusion or a gate?"}
  R -->|"findings"| P
  P -->|yes| O1["Owner asked, questions batched; approval file written; then commit"] --> V
  P -->|no| V["Fix; failing classes pass locally in both settings"]
  V --> S1
  R -->|"no open findings"| S4
  S3 -->|"all jobs green"| S4["Stage 4: ready check, local script - needs CI green, review clear, records complete"]
  S4 -->|"incomplete"| S3
  S4 -->|"complete"| S5["Pull request marked ready; summary posted"]
  S5 --> O2["Stage 5: owner reads the summary and merges, which is the approval"]
  O2 --> M["Merged"]
```

Stage 4 needs both inputs, a green CI run on the head commit and no open review
findings. Mermaid cannot draw that join, so it is stated here.

## 3. Stages

### Stage 0: review, alongside everything else

- **What:** the review agent reviews the slice's local commit (or the diff against the
  integration branch) as soon as the code is complete. Later rounds review only the
  changes made in response to findings.
- **Where:** the review agent's own session. Nothing is built.
- **Time:** unknown. Assumed to be 5 to 15 minutes per round **(estimate)**. It is
  off the critical path as long as it finishes before CI does.

### Stage 1: pre-push check (local)

- **What:** `scripts/slice-check.sh pre-push`, a new script, which the `pre-push` hook
  also runs. In order:
    1. **Affected modules.** Takes the diff against the merge base with the integration
       branch and passes it through `.github/scripts/module_graph.py`. That script reads
       the POMs with the Python standard library alone and errs towards including too
       many modules (E22). This is the same selection CI makes (E01).
    2. **Tripwire.** Checks protected paths against the approval files (see A1). It takes
       seconds.
    3. **Compile and format, when any Java module changed:**
       `scripts/mvn-isolated.sh install -pl library-runtime -am -DskipTests`. In a fresh
       worktree under heavy load, `install -pl fhirpath -am -DskipTests` took 2:52,
       including downloads (E07). An incremental run is estimated at 2 to 4 minutes
       **(estimate)**. A fresh worktree first needs `git submodule update --init` (E07).
    4. **Targeted tests,** one Maven invocation per module and ANSI setting, to pay the
       10 to 15 s of Maven start-up (E07) as few times as possible:
        - The test classes the slice added or changed. In `encoders`, `io`, `fhirpath` and
          `library-api` they run under both settings. In any other module they run once,
          because nothing else reads the switch (E03).
        - When `fhirpath` is among the affected modules, the view tests under both settings
          (TP1). They include the compliance suite (E07):
          `scripts/mvn-isolated.sh test -pl fhirpath -Dtest='au.csiro.pathling.views.**.*,<changed fhirpath classes>'`,
          then the same command with `-Dpathling.test.ansiEnabled=false`. The selector
          misses `views.ansi.AnsiSqlTypeParserTest` (E07), so the script names that class
          explicitly as well.
    5. **One record per check,** written to the AC1 log (see AC1).
- **What runs for each kind of slice:**

| Slice changes                                                                                                       | Compile | Targeted tests                                                                                                 | View tests, both settings                                                           | Python / R                                               | Expected time          |
| ------------------------------------------------------------------------------------------------------------------- | ------- | -------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- | -------------------------------------------------------- | ---------------------- |
| A core Java module upstream of `fhirpath` (`utilities`, `fhir-schema`, `encoders`, `io`, `terminology`, `fhirpath`) | yes     | changed classes; both settings in the four switch-reading modules                                              | yes                                                                                 | no                                                       | 3–6 min **(estimate)** |
| `library-api` only, including its public API                                                                        | yes     | changed classes, both settings                                                                                 | no: `fhirpath` is upstream, so not affected                                         | no; CI runs both                                         | 2–4 min **(estimate)** |
| `lib/python` or `lib/R` only                                                                                        | no      | none                                                                                                           | no                                                                                  | no; CI runs it. Locally only to reproduce an AC2 failure | under 1 min            |
| Build configuration (a `pom.xml`, `.github/`, `scripts/`)                                                           | yes     | none beyond changed classes                                                                                    | yes, if `fhirpath` is affected; CI selects every suite for `.github/` changes (E20) | no                                                       | 3–6 min **(estimate)** |
| Release sync (merging the release branch into the integration branch)                                               | yes     | full `fhirpath` suite with ANSI on, `scripts/mvn-isolated.sh test -pl fhirpath`, 2:13 on a quiet machine (E13) | yes                                                                                 | no                                                       | 6–9 min **(estimate)** |
| Documentation or specs only                                                                                         | no      | none                                                                                                           | no                                                                                  | no                                                       | seconds                |

- **Load:** if the 1-minute load average is above the core count when the check starts,
  the script passes `-Dpathling.testForkCount=0.5C`, so as not to deepen the
  oversubscription seen on 2026-12-08 (E10). The property name is the one given in
  `CONTRIBUTING.md`; see Needs evidence.

### Stage 2: push

- **What:** `git push`, after the hook has passed. On the first push the agent opens a
  **draft** pull request into the integration branch (`gh pr create --draft --base
issue/<spec>`). Drafts run CI (E01). Marking a draft ready does not start another run
  (E20).
- **Time:** seconds.

### Stage 3: CI (`test.yml`)

- **What runs** (changes C3 to C5 in section 6):
    - **Unchanged:** affected-suite selection, shards, the R and Python jobs, and
      SonarCloud (E01, E20).
    - **ANSI-off pass.** In the matrix entries for `encoders`, `io`, `fhirpath` and
      `library-api`, a second step "Run tests (ANSI off)" follows "Run tests". It runs
      `mvn --batch-mode test -pl <module> ${SHARD_ARGS} -Dpathling.test.ansiEnabled=false -Dsurefire.reportsDirectory=target/surefire-reports-ansi-off -Djacoco.skip=true`
      and runs even when the ANSI-on step failed, so that one run shows both settings. The
      existing step keeps writing the reports and coverage that SonarCloud reads (E20).
    - **Compliance under both settings.** In the `fhirpath` shard `other`, which already
      holds the view package (E20), two more steps run:
      `mvn --batch-mode test -pl fhirpath -Dtest=FhirViewShareableComplianceTest` with and
      without `-Dpathling.test.ansiEnabled=false`. Named this way, the class runs its 124
      cases with exclusions on, and a failing case fails Maven (E14). The job already
      checks out the `sql-on-fhir` submodule (E31).
    - **A record on failure.** A last step in each test job, run only on failure, lists
      the failing classes from the Surefire XML reports in the job summary and uploads
      them as an artifact named `failures-<job>`.
    - **Verify gates.** A final job, `needs` every test job with `if: always()`. It fails
      unless every selected suite passed, every selected suite among the four modules has
      a passing ANSI-off step, and, when `fhirpath` was selected, both compliance steps
      ran at least `sofComplianceMinTests` tests (124 today, E14; kept in
      `.github/gates.json`) with no failures. It also runs the tripwire over the pull
      request's commits.
    - **Concurrency:** `concurrency: { group: test-${{ github.event.pull_request.number }}, cancel-in-progress: true }`.
      Today a second push does not cancel the first push's run (E01).
    - **Dependency resolution** is hardened against HTTP 429: the resolver is set to retry
      with backoff, and the Maven repository cache is restored before "Build
      dependencies". The exact settings depend on how `test.yml` caches today (Needs
      evidence; Evidence request 1).
- **Time:** the wall time stays bounded by the R job, about 21 minutes (21.4 min with
  every suite; 15.1 and 18.8 min with subsets; E02). Doubling the test step makes the
  slowest Java job about 3.3 + 2 × 4.4 ≈ 12 minutes plus setup, about 13 to 14 minutes
  **(estimate from E02's step times)**. That is still below R. The `other` shard grows
  from 3.2 minutes to about 2 × 3.2 plus 2 × ~1 for compliance, about 8.5 minutes plus
  setup **(estimate)**. The first Java failure is visible within about 8 to 14 minutes
  of the push **(estimate)**.

### Stage 4: ready check (local)

- **What:** `scripts/slice-check.sh ready <pr>`. It confirms:
    - the latest run on the head commit concluded `success`, including Verify gates;
    - the head is not behind the integration branch by any commit that touches an affected
      module (if it is, the agent merges the base and goes back to Stage 1);
    - the review agent has recorded no open findings;
    - every failed CI run of the pull request is in the AC1 log (it runs `record-ci --pr`
      first, which is idempotent).

    It then posts the summary comment and runs `gh pr ready`.

- **Summary contents:** the suites that passed and under which settings; the compliance
  test counts; each change to a protected path with its approval file; the fix rounds,
  taken from the AC1 log; and anything that went to a re-run.
- **Time:** under 1 minute **(estimate)**.

### Stage 5: owner approval

- **What:** the owner reads the summary and merges. Merging is the approval (D22).
- **Time:** the owner's response time. It is not measured and the design does not change
  it.

## 4. When a check fails

### Stage 0: review

- **Findings:** the agent fixes them. If a fix changes a protected path or a gate, the
  A1 path below applies before the commit. The agent then goes back to Stage 1. CI
  restarts on the push, and the superseded run is cancelled.
- **Still open after three rounds:** the agent stops and puts the disagreement to the
  owner as one question. The problem makes "no open findings" a condition of
  mergeability, so an agent cannot override the reviewer.

### Stage 1: pre-push check

- **A test fails:** it is recorded with kind `test` and the failing classes. The agent
  fixes and re-runs Stage 1. Nothing is pushed.
- **A test fails only under one ANSI setting:** it is recorded with the setting. The
  fix has to make the class pass under both settings. Skipping or loosening the test
  for one setting is forbidden (A2). If the right expectation really differs by setting
  and the test is protected, A1 applies.
- **A failing test holds a protected expectation:** the agent works out whether the code
  or the expectation is wrong. If the expectation has to change, the agent writes the
  proposed change and asks the owner. All such questions in the slice go in one
  message. The agent commits only after an approval file exists. The `pre-commit` hook
  refuses the commit otherwise.
- **The failure is not caused by the code:** a Maven resolution error, `The forked VM
terminated`, or a timeout under a load average above the core count (E10). It is
  recorded as `infrastructure-local` and re-run once with half the forks. If it fails
  again in the same way, the agent checks out the integration branch's head in a
  separate worktree and runs the same classes there. If they fail on the base, the
  failure is recorded as `base-broken` and the agent goes to the owner (see Stage 3).
- **Compile or format failure:** fixed with `mvn spotless:apply -pl <module>` or a code
  fix, recorded as `build-or-format`.

### Stage 2: push

- **The push is rejected** (the branch moved on the remote, or authentication failed).
  This is not a check failure. The agent fetches, merges and goes back to Stage 1 if
  the merge brought in code. An authentication or network failure is retried once and
  then reported. Nothing is recorded under AC1, because no check ran.

### Stage 3: CI

The agent watches the run job by job (`gh run view <id> --json jobs`) and starts on the
first failing job. It does not wait for the R job. It first runs
`scripts/slice-check.sh record-ci <run-id>`. That reads the `failures-<job>` artifacts
and the failed step names (falling back to `gh run view <id> --log-failed`, as E35 did)
and assigns a kind.

- **Infrastructure** (failed step "Set up build environment" or "Build dependencies"
  with HTTP 429 or 5xx in the log, or "The runner has received a shutdown signal"; E35).
  The agent waits 5 minutes, then runs `gh run rerun <id> --failed`, recording the new
  attempt. There is no push, so AC2 is not engaged. After two failed re-runs of the same
  kind the agent tells the owner, because the cause is outside the slice.
- **Unknown** (a setup failure with no cause in the log, as with run 35816971937; E35).
  It is treated as infrastructure once. If it repeats, the agent escalates.
- **Test failure under ANSI on** (step "Run tests"). Following AC2:
    1. Reproduce: `scripts/mvn-isolated.sh test -pl <module> -Dtest=<failing classes>`,
       after `install -pl <module> -am -DskipTests` if anything upstream changed. The
       record must show `fail`.
    2. If it does not reproduce, run the whole CI shard locally (same include and exclude
       paths, E32) with the fork count set to the CI runner's processor count, since
       whole-class fork allocation and ordering differ by machine (E10). If it still
       passes, re-run the failed job once in CI without pushing. If the re-run passes,
       record `flaky-suspect` and open an issue; the test is not touched (A2). If the
       re-run fails and nothing reproduces locally, escalate to the owner. AC2 forbids
       pushing a blind fix.
    3. Fix. Then run the same classes under **both** settings locally and record `pass`.
    4. Run Stage 1 and push.
- **Test failure only under ANSI off** (step "Run tests (ANSI off)" fails and "Run
  tests" passes). Same as above, with `-Dpathling.test.ansiEnabled=false` for the
  reproduction. Issue #3068 (Run the core test suites with ANSI off in CI) records a
  defect of exactly this kind in `io` (E03, E09).
- **Compliance step fails.** Reproduce with
  `scripts/mvn-isolated.sh test -pl fhirpath -Dtest=FhirViewShareableComplianceTest`
  under the failing setting. Its expectations come from the `sql-on-fhir` submodule and
  its exclusion list, both protected. So the agent fixes the engine, or asks the owner
  if it believes an expectation or exclusion should change.
- **A failing protected expectation** (for example `AnnotatedTypesParityTest`, which on
  pull request #3079 ("feat: Read invalid dates, times and decimals as elements that
  convert to empty") still expected the behaviour a fix had changed; E09, E35).
  Reproduce, then put the question to the owner with the proposed change. Commit only
  after approval (A1). Any unrelated fixes can still be pushed meanwhile.
- **R or Python failure** (2 of 14 failed runs, both R, both on pull request #2800 "M2:
  The engine reads both layouts and the fhirpath suites run on the new layout"; E35).
  Reproduce with `scripts/mvn-isolated.sh install -pl lib/R` (or `lib/python`) after
  `install -pl library-runtime -am -DskipTests`. This is the slowest reproduction: the
  CI step takes about 16 minutes (E30). If only some test files fail, the agent may
  narrow the run, if the module supports it (Needs evidence).
- **The same class fails on three successive CI runs:** escalate to the owner. Pull
  request #2868 (Parquet on FHIR stage 3: ingest and egress without HAPI) failed in the
  same four classes on four successive pushes (E35). AC2 should prevent that pattern;
  this is the backstop.
- **The failure is on the base** (it reproduces on the integration branch's head):
  record `base-broken` and tell the owner. The slice cannot meet V1 until the base is
  fixed, and the fix belongs in its own pull request.
- **Verify gates fails** while every test job passed. A step that should have run did
  not: the workflow copy in use predates the change, or a step was skipped. This is a
  pipeline defect. The agent reports it to the owner and does not edit the gate (A2).

### Stage 4: ready check

- **Incomplete** (a missing CI record, the base moved, a review still open): the script
  says which, and the agent completes the missing step. Nothing goes to the owner.

### Stage 5: owner

- **The owner declines or asks for changes:** this is treated as a review finding and
  the pull request goes back to the fix loop. The owner's attention here is what it is
  today.

## 5. How each constraint is met

- **V1, every test suite has passed by merge.** CI runs every suite of the modules the
  change can affect (E01), with selection that errs towards more suites (E22). Python
  and R run in CI on every core change (E20). Verify gates fails unless every selected
  suite passed, and the ready check requires Verify gates green on the head commit, with
  the head up to date with any base commit that touches an affected module. Unaffected
  suites passed on the base, because every merge into the base went through the same
  gate. That reading is D2.
- **V2, every test under both ANSI settings.** Every suite of `encoders`, `io`,
  `fhirpath` and `library-api`, the only modules whose tests read the switch (E03), runs
  in CI under both settings. Verify gates fails if an ANSI-off step is missing. In the
  other Java modules the property has no effect (E03). The Python and R suites ignore it
  (E03) and build few Spark expressions, none found to be ANSI-sensitive (E11). They run
  once, which is the reading of D3. Until change C4 is live on the integration branch,
  the local ANSI-off full build stays in the instructions (D30).
- **V3, the SQL on FHIR compliance suite has passed, a failure failing the check.**
  `FhirViewShareableComplianceTest` runs in CI by name under both settings, which counts
  its failures (E14). Verify gates requires at least 124 tests and no failures. Locally,
  the view-test selector includes the class (E07), so Stage 1 runs it too whenever
  `fhirpath` is affected. The mode is exclusions on (D4).
- **A1, owner approval before a protected expectation is committed.** The protected
  paths are listed in `.github/protected-paths.txt`. The initial list is E12's
  candidates plus gate files (D20). Before committing such a change the agent asks the
  owner, then writes an approval file under `specs/expectation-approvals/`. The file
  records the date and time of the approval, the owner's words, and the paths or tests
  it covers. The commit carries the trailer `Expectation-Approval: <file>`. The
  `pre-commit` hook and the tripwire in Verify gates both check that each commit
  touching a protected path has a trailer naming an approval file whose paths cover the
  change and whose time precedes the commit's author date. All approvals appear in the
  ready summary. Agents and the owner share one GitHub identity (E34), so this is a
  check against forgetting, not against forgery. The owner's reading of the summary
  before merging closes that gap.
- **A2, no agent changes a gate, an exclusion or a test's expectation on its own
  authority.** The same tripwire covers:
    - the workflows, shard table, gate file and protected-path list, and the check script
      and hooks;
    - `<exclude>`, `<excludes>`, `testFailureIgnore` and `skip` lines in any `pom.xml`;
    - the YAML exclusion `config.yaml` files (E12);
    - added `@Disabled` or assumption calls in test sources.

    The fix-loop rules forbid quarantining a flaky test or loosening an assertion. The
    pipeline changes themselves arrive as a pull request the owner approves.

- **AC1, every local check run and every failed CI run is recorded.**
    - **Where:** one append-only JSON Lines file per machine, shared by all worktrees, at
      `${PATHLING_CHECK_LOG:-$HOME/.local/state/pathling/checks.jsonl}`.
    - **What each record holds:** time; branch; pull request; commit; stage (`pre-push`,
      `repro`, `verify`, `ci`, `ready`); check (for example `fhirpath:views:ansi-off` or
      a CI job and step); ANSI setting; result; kind (`test`, `build-or-format`,
      `infrastructure`, `infrastructure-local`, `flaky-suspect`, `base-broken`,
      `unknown`); failing classes; duration; load average; CI run id and attempt.
    - **How local runs are recorded:** `slice-check.sh` writes the record for every
      local check it runs.
    - **How CI failures are recorded:** `record-ci` writes them. Its use is enforced
      twice: the `pre-push` hook will not push after a failed run that is not recorded,
      and the ready check backfills by pull request.
    - **Counting:** `slice-check.sh report` counts failures by stage, check and kind, and
      a `jq` one-liner over the file does the same.
- **AC2, a CI failure is reproduced locally and then seen to pass locally before the
  next push.** After a failed CI run of kind `test` or `build-or-format`, the `pre-push`
  hook looks up the pull request's latest run (`gh run list --branch <branch> --limit
1`). It refuses the push unless the log holds, for each failing class and its ANSI
  setting, a `repro` record with result `fail` and then a `verify` record with result
  `pass` on the commit being pushed. Infrastructure failures are answered with a re-run,
  not a push, so they do not engage AC2 (D17). A failure that will not reproduce goes
  to a CI re-run and, failing that, to the owner. It never goes to a blind push.
- **TP1, the view tests run locally before a push.** Stage 1 runs
  `au.csiro.pathling.views.**.*` under both settings before every push of a slice that
  affects `fhirpath`. That takes about 40 s per setting on a quiet machine (E13) and
  about 1 minute under load (E07). The rule for when the AC1 record would justify
  dropping them is D25. On current costs it would need about 50 recorded pushes with
  no view-test failure.
- **DC1, only CI workflows, build configuration, scripts and standing instructions
  change.** The changes are to `test.yml`, `.github/gates.json`,
  `.github/protected-paths.txt`, new scripts and hooks, and the standing instructions.
  The compliance run uses `-Dtest`, so even `fhirpath/pom.xml` stays as it is (D8). No
  engine code and no assertion changes.
- **DC2, the once-per-spec final run T048 stays as it is.** Nothing in this design
  touches T048 (E05) or `pre-release.yml`.
- **DC3, the changes serve later specs.** Nothing names spec #2884. The integration
  branch and spec are derived from the branch name (`issue/<spec>-<n>` into
  `issue/<spec>`; E04). The protected-path list is repository-wide, and a spec can add
  to it through an owner-approved change. The changes land on the release branch and
  reach every integration branch through its release sync (C9).

## 6. Changes and their order

| #   | Change                                                                                                                                                                                                                                                                                                                                                    | Where it lands                                                                                                                                          | Depends on                                                                                   |
| --- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| C1  | `scripts/slice-check.sh` with subcommands `pre-push`, `record-ci`, `ready` and `report`, and the AC1 log format. A first version records only, so a baseline starts at once.                                                                                                                                                                              | Pull request into `release/11.0.0`; until the release sync, also cherry-picked onto `issue/2884` so that spec #2884's next slices record from the start | none                                                                                         |
| C2  | `.github/protected-paths.txt`, `specs/expectation-approvals/`, the tripwire in `slice-check.sh`, and the `pre-commit` hook that calls it                                                                                                                                                                                                                  | same pull request as C1                                                                                                                                 | C1                                                                                           |
| C3  | `test.yml`: the `concurrency` block, and resolver retry and cache hardening against HTTP 429                                                                                                                                                                                                                                                              | pull request into `release/11.0.0`                                                                                                                      | Evidence request 1 for the exact cache settings                                              |
| C4  | `test.yml`: the ANSI-off step in the four modules, the two compliance steps in the `fhirpath` shard `other`, the failure-record step, `.github/gates.json` and the Verify gates job                                                                                                                                                                       | same pull request as C3. A `.github/` change selects every suite (E20), so this pull request's own CI is the first full ANSI-off and compliance run     | C3                                                                                           |
| C5  | Fix anything C4's first run exposes. Expectation or exclusion changes go to the owner (A1, A2).                                                                                                                                                                                                                                                           | the same pull request, or its own if it is engine code                                                                                                  | C4                                                                                           |
| C6  | The `pre-push` hook (Stage 1 and the AC2 gate)                                                                                                                                                                                                                                                                                                            | with C1 and C2, but **disabled** by a flag until C8                                                                                                     | C1                                                                                           |
| C7  | Release sync of `release/11.0.0` into `issue/2884`, as the existing practice does (E04, E23). The CI files of the two branches differ in one file (E33), so the merge should be clean.                                                                                                                                                                    | `issue/2884`                                                                                                                                            | C1 to C5 merged to the release branch                                                        |
| C8  | Standing instructions. Drop the full local build per slice. Add Stage 1 through the hook, the AC2 and AC1 rules, the A1 procedure, draft-then-ready pull requests, the escalation thresholds, and "agents never merge". Enable the hook. They go in the instruction file every agent loads automatically, with the skill pointing to them (E15, claim 3). | `release/11.0.0` and `issue/2884`                                                                                                                       | C7, and a slice pull request on `issue/2884` showing the ANSI-off and compliance steps green |
| C9  | Later integration branches pick everything up from the release branch                                                                                                                                                                                                                                                                                     | each `issue/<spec>` at creation or at its first sync                                                                                                    | C8                                                                                           |
| C10 | Optional, conditional on evidence. Split the R job's tests over two or three parallel jobs, then Python's if it becomes the bound. Cache the R package setup (112 s; E30).                                                                                                                                                                                | pull request into the release branch                                                                                                                    | the split of the R job's 956 s (Evidence request 2)                                          |
| C11 | Review the AC1 record and adjust the local checks by the D25 rule                                                                                                                                                                                                                                                                                         | standing instructions                                                                                                                                   | after 10 slices or 30 pushes, whichever is later                                             |

Order matters in one place. C8 removes the only current check of V2 (the local ANSI-off
build; E03, E08). So it must not take effect on a branch until C4 is live there and has
been seen green.

## 7. Expected effect

The objective is the time from "the slice's code is complete" to "its pull request can
be merged". The table counts the machine-bound part, up to the point where only the
owner's approval remains. The owner's response time is the same in both columns and is
left out.

| Segment                     | Today                                                                                                                                               | Proposed                                                                                                                                                                                 |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Local before the first push | 25–28 min reported for the two full builds (E08). If the figure is per build, 50–56 min.                                                            | 3–6 min **(estimate)**: compile 2–4 min **(estimate)**, view tests 2 × 40 s quiet (E13) or 2 × ~60 s loaded (E07), changed classes 0.5–2 min (E08)                                       |
| Review                      | Order relative to CI not in evidence; 5–15 min if in series **(estimate)**                                                                          | Alongside: 0 on the path when shorter than Stage 1 plus CI **(estimate)**                                                                                                                |
| CI, first run               | 15–21 min (E02)                                                                                                                                     | about 21 min, still the R job (E02); Java jobs about 13–14 min **(estimate)**                                                                                                            |
| **Clean first pass**        | **about 40–49 min, or 65–77 min on the per-build reading, plus any review in series**                                                               | **about 24–27 min (estimate)**                                                                                                                                                           |
| One code-caused failure     | About 21 min per CI round. Fix checks used single classes only (E08), so the same failure could recur: four successive failing runs on #2868 (E35). | Detected within about 8–14 min **(estimate)**, then local reproduction 1–3 min for Java **(estimate)**, the fix, Stage 1 at 3–6 min, and a 21-minute CI run. Repeats are blocked by AC2. |
| One infrastructure failure  | The agent's next push, a full CI round (E35)                                                                                                        | A 5-minute wait plus a re-run of the failed job only, up to 21 min for R **(estimate)**                                                                                                  |

**Expected value.** Let _p_ be the share of first pushes that CI fails for a reason the
code caused.

- **Today:** after a full local build, 7 of 91 finished runs failed this way (5 in
  `fhirpath`, 2 in R), about 8%. A further 6 failed on infrastructure and 1 on an
  unknown cause (E35).
- **Proposed:** with lighter local checks _p_ will rise. By how much is unknown, and
  AC1 exists to measure it. Assume 15–30% **(estimate)**. The expected
  machine-bound time is then 25 + _p_ × ~35 + 0.07 × ~15 ≈ **31–37 min (estimate)**.
- **Today, same terms:** about 40–49 + 0.08 × ~30 + 0.07 × ~25 ≈ **44–53 min**, or 69–81
  on the per-build reading (estimate).
- **Saving:** about 10 to 45 minutes per slice **(estimate)**. The local share of the
  shared machine falls from two full builds to a few minutes of targeted tests, which
  also eases the contention that slowed every build on 2026-12-08 (E10).
- **Owner's attention:** unchanged per slice. There is one approval, as today.
  Protected-expectation questions are those A1 already requires (E05), batched per
  slice. Escalations are new, but they are bounded by thresholds and replace failure
  loops such as #2868's (E35). They are expected to be rare **(estimate)**.

**What bounds the result from below.** On a clean pass the floor is Stage 1 plus the CI
critical path plus the owner's response:

- Stage 1 is at least the view tests' 2 × ~40 s (E13) plus compile.
- The CI critical path is the R job: about 112 s set-up, 172 s core build and 956 s R
  build and test, about 21 minutes (E30, E02).

To lower it:

1. Shard the R tests and cache R set-up (C10). That might take R to about 11–13
   minutes **(estimate)**, if the 956 s is mostly tests (Evidence request 2).
2. The bound then moves to Python, 12.7–14.8 minutes (E02). Shard Python the same way.
3. The bound then moves to the slowest Java job with ANSI-off in the same job, about
   13–14 minutes **(estimate)**. Splitting the ANSI-off pass into its own jobs brings
   that to about 8 minutes (E02), at the price of more dependency fetches and so more
   HTTP 429 exposure (E35).
4. Below about 8 minutes, the bound is a shard's slowest class plus "Build
   dependencies" (0.7–3.3 min; E02). The slowest local `fhirpath` class is 65 s (E13).
   Going further would need test classes split, which DC1 rules out.

## 8. Decision register

**D1. Reading of "by merge".**

- (a) Decision: by the merge of each slice's pull request into the integration branch.
- (b) Alternatives: by the merge of the integration branch towards the release branch,
  verifying only a subset per slice.
- (c) Why: the problem says a pull request can be merged "when the constraints below
  hold for it". The other reading would gain about 8–13 minutes per slice, because R
  and Python would leave the path (E02). It would cost late, multi-slice failure
  diagnosis on a branch that no rule protects (E24).
- (d) Assumes: the owner wants each slice green on its own.
- (e) Confidence: high.
- (f) Would change if: the owner said integration branches may be red between slices.

**D2. Reading of V1's "every test suite".**

- (a) Decision: every suite that the affected-module selection chooses must pass on the
  head commit. Unaffected suites are taken as passed on the base.
- (b) Alternatives: run every suite on every pull request.
- (c) Why: the selection errs towards more (E22), and every base commit passed the same
  gate. Running everything would cost runner time but almost no wall time, since R runs
  on every core change. It would add Java and R runs to Python-only slices.
- (d) Assumes: the owner trusts the module graph.
- (e) Confidence: medium-high.
- (f) Would change if: a failure appeared in a suite the graph did not select.

**D3. Reading of V2's "every test".**

- (a) Decision: every test of the four modules whose tests read the switch (E03) runs
  under both settings. Other Java modules run once, because the property cannot affect
  them (E03). Python and R run once.
- (b) Alternatives:
    - Add an ANSI-off pass to all modules, Python and R. That means making the Python and
      R test sessions read a setting, which is a test-infrastructure change beyond DC1.
      Run in sequence it would take R from about 21 to about 37 minutes (E30); run in
      parallel it would add about 16 + 7.5 runner-minutes (E30) and more Central fetches.
    - Add the switch to the remaining Java modules' tests, which also changes test code.
- (c) Why: the spec's own final run T048 applies "both ANSI settings" to the core suites
  and lists Python and R separately (E05). No ANSI-sensitive expression was found in
  Python or R (E11).
- (d) Assumes: the owner's rule targets the code paths the switch can change.
- (e) Confidence: medium.
- (f) Would change if: the owner said the rule covers Python and R, or Evidence request 3
  showed their sessions run with ANSI off.

**D4. Mode in which the compliance suite must pass.**

- (a) Decision: exclusions on (124 cases), under both ANSI settings.
- (b) Alternatives: exclusions disabled (133 cases). Two of those fail on the release
  branch (E14), so every slice would be blocked until engine work that is not this
  pipeline's (DC1) was done.
- (c) Why: the exclusions are an owner-governed baseline (A2). In this mode the suite
  passes today (E07, E13).
- (d) Assumes: "passed" means passed against the approved baseline.
- (e) Confidence: medium.
- (f) Would change if: the owner wanted the exclusion list reviewed per slice. Note that
  7 of the 9 excluded cases now pass (E14).

**D5. Where V1 to V3 are verified.**

- (a) Decision: in CI only. Local checks are early warning.
- (b) Alternatives: verify locally (today, E08); verify in both.
- (c) Why: `CONTRIBUTING.md` puts verification in CI (the problem's V1 source). CI runs
  in parallel on machines that are not shared. The local machine is oversubscribed at
  times (E10).
- (d) Assumes: the owner accepts CI results as the record.
- (e) Confidence: high.
- (f) Would change if: CI became unavailable or too costly.

**D6. Drop the full local build, twice per slice.**

- (a) Decision: drop it once C4 is live.
- (b) Alternatives: keep it; keep one ANSI-on pass; keep it for release syncs only.
- (c) Why: it costs 25–56 minutes (E08) on the critical path. It duplicates CI. It did
  not stop CI failures in fix rounds (E35), because fix rounds already skipped it (E08).
- (d) Assumes: the owner values elapsed time over fewer CI rounds.
- (e) Confidence: high, given the C8 ordering.
- (f) Would change if: AC1 data showed CI failure rates high enough for the D25 rule to
  bring whole suites back.

**D7. ANSI-off as a second step in the same CI job.**

- (a) Decision: a second step in the same job.
- (b) Alternatives: separate matrix jobs.
- (c) Why: no extra job set-up or dependency resolution. Resolution is where 5 of 14
  failures happened (E35). The wall time stays below R (E02).
- (d) Assumes: ANSI-off failures 4–6 minutes later than ANSI-on ones are acceptable.
- (e) Confidence: medium.
- (f) Would change if: R were sped up (C10) so that Java jobs became the bound, or
  caching made HTTP 429 rare.

**D8. Compliance run in CI.**

- (a) Decision: by `-Dtest`, in the `fhirpath` shard `other`. `fhirpath/pom.xml` is not
  changed.
- (b) Alternatives:
    - Remove the POM exclusion. Its interaction with the `sofComplianceReport` profile in
      `pre-release.yml` is unknown (E06) and could make release builds fail.
    - Add a shard naming the class. Whether a shard overrides the POM exclusion is unknown
      (E32).
- (c) Why: `-Dtest` is the one verified way to run the class with failures counted
  (E07, E14).
- (d) Assumes: nothing about the owner.
- (e) Confidence: medium.
- (f) Would change if: the first CI run under C4 shows the step does not behave as it
  does locally.

**D9. What runs locally for each kind of slice.**

- (a) Decision: the table in Stage 1.
- (b) Alternatives: the full suite of each changed module; nothing at all.
- (c) Why: a local check pays only if _p_ × (CI round, about 25 min **(estimate)**)
  exceeds its cost.
    - The view tests, at about 1.5–2 minutes, pass that bar at _p_ above about 6–8%. TP1
      also asks for them.
    - The full `fhirpath` suite under both settings, about 4.5 minutes (E13 for ANSI on;
      ANSI off assumed similar), would need _p_ above about 18%. There is no evidence of
      that, so it waits for AC1 data. The exception is release syncs, where a full build
      found 5 failures (E09).
    - Public-API slices in `library-api` run their changed classes under both settings.
      Python and R see them in CI.
    - Build-configuration slices compile the reactor locally and rely on CI selecting
      every suite (E20).
- (d) Assumes: the owner prefers measured local checks to habitual ones.
- (e) Confidence: medium.
- (f) Would change if: AC1 data, through D25.

**D10. Review runs alongside, from code complete.**

- (a) Decision: the review starts when the code is complete and runs beside Stage 1 and
  CI.
- (b) Alternatives: review before the push; review after CI is green.
- (c) Why: running alongside removes review time from the path. Its cost is a cancelled
  CI run when findings lead to a push, and the cancellation keeps that cost down.
- (d) Assumes: the reviewer does not need CI results.
- (e) Confidence: medium-high.
- (f) Would change if: findings arrived so often that cancelled runs drove up runner
  cost or HTTP 429 exposure.

**D11. Cancel superseded CI runs.**

- (a) Decision: `cancel-in-progress` per pull request.
- (b) Alternatives: leave runs to finish (today; E01).
- (c) Why: a superseded run's result is not used, and finishing it costs runners and
  Central fetches (E35).
- (d) Assumes: nothing about the owner.
- (e) Confidence: high.
- (f) Would change if: cancelled runs were needed for AC1 (they are not: AC1 counts
  failed runs).

**D12. Response to infrastructure failures.**

- (a) Decision: record it, wait 5 minutes, re-run the failed jobs only. At most two
  re-runs, then tell the owner. Harden resolution (C3).
- (b) Alternatives: push again (today's effect; E35); re-run at once; re-run the whole
  workflow.
- (c) Why: HTTP 429 calls for a back-off. Re-running only the failed jobs saves runners.
  No push means no fix loop.
- (d) Assumes: infrastructure failures are transient. The evidence for that is an
  inference (E35).
- (e) Confidence: medium.
- (f) Would change if: AC1 showed re-runs failing again often, which would make caching
  the main fix. The 5-minute wait is a guess.

**D13. A CI failure that does not reproduce locally.**

- (a) Decision: run the whole shard locally at the CI fork count. Then one CI re-run.
  If that passes, record `flaky-suspect` and open an issue. Otherwise escalate. Never
  disable the test.
- (b) Alternatives: push a speculative fix, which AC2 forbids; quarantine, which A2
  forbids.
- (c) Why: this meets AC2 and A2 and bounds the time spent.
- (d) Assumes: the owner prefers an escalation to a blind push.
- (e) Confidence: medium.
- (f) Would change if: flaky suspects became frequent.

**D14. AC1 record location and format.**

- (a) Decision: a machine-local JSON Lines file outside every checkout. CI failures are
  pulled in by `record-ci` from per-job failure artifacts, with the logs as a fallback.
- (b) Alternatives:
    - A file committed in the repository: merge conflicts between slices.
    - Pull request comments: hard to count.
    - GitHub run history only: it holds no local runs, and failing classes need log
      parsing (E35).
- (c) Why: one place, countable with `jq`, shared by worktrees.
- (d) Assumes: one development machine (E15).
- (e) Confidence: medium.
- (f) Would change if: agents ran on several machines. The file would then move to a
  shared store.

**D15. Scope of "every run of a local check".**

- (a) Decision: every run made through `slice-check.sh`: pre-push, reproduction,
  verification, ready. Development red-green runs before code complete are not
  included.
- (b) Alternatives: wrap every Maven run.
- (c) Why: the records are meant to count which checks catch what between code complete
  and merge. Development runs fail by design.
- (d) Assumes: as in (c).
- (e) Confidence: medium-low.
- (f) Would change if: the owner wanted development runs counted. Wrapping
  `mvn-isolated.sh` would then do it.

**D16. How AC2 is enforced.**

- (a) Decision: a `pre-push` hook queries the latest CI run and the AC1 log.
- (b) Alternatives: an instruction only; a CI-side check.
- (c) Why: the skill is not used consistently (E15). A CI-side check cannot see a
  machine-local log.
- (d) Assumes: hooks are installed in every worktree (Needs evidence).
- (e) Confidence: medium.
- (f) Would change if: hooks proved unreliable. The record would then have to travel
  with the push.

**D17. AC2 and infrastructure failures.**

- (a) Decision: AC2 applies to failures of kind `test` and `build-or-format`.
  Infrastructure failures get a re-run and no push.
- (b) Alternatives: try to reproduce HTTP 429 locally, which is meaningless.
- (c) Why: there is nothing in the code to reproduce. A re-run is not a push, so the
  literal criterion holds.
- (d) Assumes: as in (c).
- (e) Confidence: medium.
- (f) Would change if: the owner wanted every failed run accounted for locally.

**D18. Reading of A1's "before it is committed".**

- (a) Decision: before the `git commit` that contains the change.
- (b) Alternatives: before the change is merged. That would let the agent push it, get
  CI's verdict while waiting, and have the owner approve at merge in the same sitting,
  saving the owner's response time on the path.
- (c) Why: it is the owner's own wording (E05).
- (d) Assumes: the owner meant it literally.
- (e) Confidence: medium-high.
- (f) Would change if: the owner said "before merge".

**D19. What counts as a change to a protected expectation.**

- (a) Decision: any modified or deleted line in a protected test file; any change to an
  exclusion file or the `sql-on-fhir` submodule pointer; any added `@Disabled` or
  assumption. New test files and new test methods are not counted.
- (b) Alternatives: every change under the protected paths. Nearly every slice adds
  `fhirpath` tests, so the owner would be asked every slice, against the objective's
  limit on attention.
- (c) Why: adding a test adds coverage, while changing one alters an agreed expectation.
- (d) Assumes: the owner's concern is weakened or altered expectations.
- (e) Confidence: medium-low.
- (f) Would change if: the owner wanted new conformance cases approved too. For YAML
  corpora that is likely, so new YAML cases are counted as changes to exclusion or
  corpus files.

**D20. The initial protected-path list.**

- (a) Decision: E12's candidates (`fhirpath/src/test/resources/fhirpath-js/`,
  `fhirpath-ptl/`, `viewTests/`, `fhirpath/src/test/java/`, the `sql-on-fhir` pointer)
  plus the gate files under A2. It is held in `.github/protected-paths.txt` and is
  itself protected.
- (b) Alternatives: ask the owner first.
- (c) Why: the list is proposed in C2's pull request, which the owner approves anyway.
- (d) Assumes: E12 is near the owner's list.
- (e) Confidence: medium.
- (f) Would change if: the owner amends the list in that review.

**D21. Where an A1 approval is recorded.**

- (a) Decision: one file per approval under `specs/expectation-approvals/`, a commit
  trailer, and checks in `pre-commit` and in CI.
- (b) Alternatives:
    - A GitHub label or review. Agents and the owner share one identity (E34), so it
      proves nothing.
    - Owner-signed commits. Stronger, but they cost the owner a commit per approval.
    - One ledger file: merge conflicts.
    - A file under `.github/`: that would select every suite (E20).
- (c) Why: it can be checked, it does not conflict, and it shows in the summary.
- (d) Assumes: the owner accepts an agent-written record of their words, verified by
  reading the summary.
- (e) Confidence: medium.
- (f) Would change if: the owner wanted forgery resistance. Signed approvals would then
  replace the files.

**D22. How the owner's approval of the slice is recorded.**

- (a) Decision: the owner merges. Agents never merge.
- (b) Alternatives: a GitHub approval, which cannot be told apart from an agent's (E34);
  a comment.
- (c) Why: one action, which is today's attention.
- (d) Assumes: the owner merges slice pull requests themselves.
- (e) Confidence: medium.
- (f) Would change if: the owner wanted agents to merge after approval. A recorded
  approval phrase would then be needed.

**D23. Owner notifications.**

- (a) Decision: one per slice, when it is ready (draft to ready, plus the summary). A1
  questions are batched per slice.
- (b) Alternatives: notify on every CI result.
- (c) Why: the objective's limit on attention.
- (d) Assumes: as in (c).
- (e) Confidence: medium-high.
- (f) Would change if: the owner asked to watch fix rounds.

**D24. Escalation thresholds.**

- (a) Decision: the same class failing in three successive CI runs; three review rounds
  with open findings; two failed infrastructure re-runs; a non-reproducible failure that
  survives a re-run; `base-broken`; Verify gates failing with green tests.
- (b) Alternatives: no escalation; lower thresholds.
- (c) Why: each bounds a loop seen or plausible: four failing pushes on #2868 (E35).
- (d) Assumes: the owner prefers an occasional question to an unbounded loop.
- (e) Confidence: medium.
- (f) Would change if: AC1 showed the thresholds firing often.

**D25. Rule for moving checks in or out of Stage 1.**

- (a) Decision: a check is added when its CI failure rate per push, times about 25
  minutes per CI round **(estimate)**, exceeds its local cost. It is dropped when the
  95% upper bound of its local failure rate, by the rule of three (3/_n_ with zero
  failures), falls below its cost divided by 25 minutes. Reviewed after 10 slices or 30
  pushes, whichever is later.
- (b) Alternatives: judgement; fixed lists.
- (c) Why: AC1 exists to make this decision with data. For the view tests, at about 1.5
  minutes, dropping them needs about 50 pushes with no failure.
- (d) Assumes: elapsed time is what matters.
- (e) Confidence: medium.
- (f) Would change if: runner cost or machine load were weighted too.

**D26. How TP1 is applied.**

- (a) Decision: the view tests run under both settings before every push that affects
  `fhirpath`, and not otherwise.
- (b) Alternatives: before every push.
- (c) Why: when `fhirpath` and its upstream modules are unchanged, they cannot fail
  differently from the base.
- (d) Assumes: TP1 is about slices that can break them.
- (e) Confidence: medium.
- (f) Would change if: the owner wanted them as a standing smoke test.

**D27. Fork count under load.**

- (a) Decision: half the forks when the 1-minute load is above the core count.
- (b) Alternatives: always the default.
- (c) Why: oversubscription slows everyone (E10).
- (d) Assumes: as in (c).
- (e) Confidence: low.
- (f) Would change if: AC1 durations against load show no gain.

**D28. Python and R locally.**

- (a) Decision: not in Stage 1, only for AC2 reproduction.
- (b) Alternatives: run them whenever their code changes.
- (c) Why: they take about 7.5 and 16 minutes in CI (E30). They rarely fail after core
  checks (0 and 2 of 91; E35). CI runs them in parallel at no extra wall time.
- (d) Assumes: as in (c).
- (e) Confidence: medium.
- (f) Would change if: AC1 showed Python- or R-changing slices failing CI often (D25).

**D29. A moving base.**

- (a) Decision: before ready, merge the base and re-run CI if the base has gained
  commits touching affected modules.
- (b) Alternatives: ignore it, since there is no branch protection (E24); always rebase.
- (c) Why: V1 should hold for what is merged.
- (d) Assumes: slices are mostly sequential (E35's pull request dates).
- (e) Confidence: medium.
- (f) Would change if: slices ran in parallel often.

**D30. Landing order.**

- (a) Decision: release branch first, then release sync. The instruction change (C8)
  comes only after C4 is seen green on the integration branch.
- (b) Alternatives: land on `issue/2884` only.
- (c) Why: DC3. The files are nearly identical across branches (E33). V2 is never left
  unchecked.
- (d) Assumes: nothing about the owner.
- (e) Confidence: high.
- (f) Would change if: the release branch were frozen.

**D31. Speeding up the R job.**

- (a) Decision: later and conditional (C10).
- (b) Alternatives: now; never.
- (c) Why: how the 956 s divides is unknown (E30).
- (d) Assumes: the owner wants the bound lowered if it is cheap.
- (e) Confidence: medium-low.
- (f) Would change if: Evidence request 2 showed the time is mostly tests that can be
  split.

**D32. Where the process lives.**

- (a) Decision: scripts, hooks and CI first, with the standing instructions in the file
  every agent loads.
- (b) Alternatives: the `implement-pathling` skill only.
- (c) Why: the skill is not used consistently (E15).
- (d) Assumes: nothing about the owner.
- (e) Confidence: medium-high.
- (f) Would change if: skill use became reliable.

**D33. T048 and `pre-release.yml`.**

- (a) Decision: unchanged.
- (b) Alternatives: add an ANSI-off pass to pre-release.
- (c) Why: DC2. Merges into the release branch arrive as pull requests that `test.yml`
  now checks.
- (d) Assumes: nothing about the owner.
- (e) Confidence: high.
- (f) Would change if: the owner asked for it.

**D34. Compile scope in Stage 1.**

- (a) Decision: the whole core reactor (`install -pl library-runtime -am -DskipTests`)
  when any Java module changed.
- (b) Alternatives: only the changed modules.
- (c) Why: it catches downstream compile breakage before a 21-minute CI round, and the
  tests need it installed anyway.
- (d) Assumes: it takes 2–4 minutes warm **(estimate)**.
- (e) Confidence: medium.
- (f) Would change if: it is measured much slower.

**D35. Extra local checks for a release sync.**

- (a) Decision: add the full `fhirpath` suite with ANSI on.
- (b) Alternatives: treat it like a slice; run the full build.
- (c) Why: the one recorded release sync had 5 failures that a full build found (E09),
  and `fhirpath` holds most code-caused CI failures (E35).
- (d) Assumes: as in (c).
- (e) Confidence: low.
- (f) Would change if: AC1 data on syncs.

**D36. No ruleset on integration branches.**

- (a) Decision: none.
- (b) Alternatives: require Verify gates through a ruleset (E24 shows none today).
- (c) Why: repository settings are outside DC1's list, and the owner merges after the
  ready check anyway.
- (d) Assumes: the owner does not merge before the ready summary.
- (e) Confidence: medium-low.
- (f) Would change if: an early merge happened.

**D37. Act on the first failing job.**

- (a) Decision: start the fix loop when the first job fails.
- (b) Alternatives: wait for the whole run.
- (c) Why: Java jobs finish about 8 minutes before R (E02). No job stops another (E01).
- (d) Assumes: nothing about the owner.
- (e) Confidence: high.
- (f) Would change if: nothing foreseen.

**D38. Skipped tests and V2.**

- (a) Decision: tests skipped by exclusions or assumptions (868 in `fhirpath`; E13) are
  governed by A2, not V2. V2 means every enabled test.
- (b) Alternatives: require skipped tests to run.
- (c) Why: running them would mean changing exclusions, which A2 reserves to the owner.
- (d) Assumes: as in (c).
- (e) Confidence: medium.
- (f) Would change if: the owner disagreed.

**D39. Spec-independence.**

- (a) Decision: derive the integration branch and spec from `issue/<spec>-<n>` (E04).
  The scripts take a `--base` override.
- (b) Alternatives: per-spec configuration.
- (c) Why: DC3.
- (d) Assumes: later specs keep the branch naming.
- (e) Confidence: medium. Spec 2881 used `issue/2881_*` (E35), so the parser accepts `_`
  as well as `-`.
- (f) Would change if: the naming changes.

**D40. Draft, then ready.**

- (a) Decision: a draft pull request on the first push, marked ready by the ready check.
- (b) Alternatives: open the pull request as ready at once.
- (c) Why: the draft state tells the owner what to ignore, and marking ready starts no
  extra CI run (E20).
- (d) Assumes: the owner looks only at non-draft pull requests.
- (e) Confidence: medium-high.
- (f) Would change if: the owner wanted earlier visibility.

**D41. In which mode V2 is met while the change is in transition.**

- (a) Decision: the local ANSI-off full build stays until C8.
- (b) Alternatives: drop it at once.
- (c) Why: CI never runs ANSI off today (E03).
- (d) Assumes: nothing about the owner.
- (e) Confidence: high.
- (f) Would change if: nothing foreseen.

**D42. AC1 records for runs started before C1.**

- (a) Decision: backfill CI failures of open pull requests with `record-ci --pr`, using
  E35's method.
- (b) Alternatives: start empty.
- (c) Why: it gives a baseline at no cost.
- (d) Assumes: nothing about the owner.
- (e) Confidence: medium.
- (f) Would change if: nothing foreseen.

## 9. Cost of each constraint and refinement

- **V1.** It forces the R job (about 21 minutes; E02, E30) onto every slice's path.
  Relaxing it per slice (D1's other reading) would bring the floor to the slowest Java
  job, about 8 to 14 minutes. That saves about 7 to 13 minutes per slice **(estimate)**,
  paid for by later, harder diagnosis.
- **V2.** It adds an ANSI-off pass: about +4 to 5 minutes to each affected Java job and
  about 20 to 30 runner-minutes per full run **(estimate from E02)**. That is off the
  critical path while R is the bound. Once R is sped up (C10), it becomes the next bound
  unless split into separate jobs. Relaxing it saves runner cost only, today.
- **V3.** It costs about 2 minutes in one CI job **(estimate)** and nothing extra
  locally, because the view tests already include the class (E07). Relaxing it gains
  almost nothing.
- **A1.** When a protected expectation must change, the owner's response time joins the
  path, and the owner answers a question. Read as "before merge", the agent could push
  and get CI's verdict meanwhile, saving up to one CI round per such slice
  **(estimate)**.
- **A2.** Agents cannot quarantine a flaky test or adjust a gate. A flaky failure costs
  re-runs and an escalation. Relaxing it would save those minutes at the price of
  silent loss of coverage.
- **AC1.** It costs a script, hooks, a few seconds per check, and an agent step per
  failed run. Relaxing it would lose the only measurement of what local checks are
  worth, and so the D25 rule.
- **AC2.** It costs a local reproduction before each fix push: 1 to 3 minutes for Java
  **(estimate)**, about 16 minutes or more for R (E30). The R case could double a rare R
  fix round. Relaxing it would allow pushes like #2868's four (E35), each about 21
  minutes.
- **TP1.** It costs about 1.5 to 2 minutes per `fhirpath`-affecting push (E13, E07).
  Relaxing it saves that, and puts view-test failures, none seen so far after full local
  builds (E35), into CI rounds.
- **DC1.** It rules out splitting the slowest test classes (65 s and 58 s in `fhirpath`;
  E13) and changing the Python and R fixtures to read the switch. With it relaxed, Java
  shards could fall below about 8 minutes, and V2 could cover Python and R.
- **DC2.** No cost per slice. The final run stays a once-per-spec cost.
- **DC3.** It requires generic scripts and landing on the release branch first, which
  adds one release sync before spec #2884's slices benefit (C7). Relaxing it would let
  C1 to C8 land straight on `issue/2884`, about one sync earlier.

## 10. Needs evidence

| #   | Claim or measurement                                                                                                                                                | How to obtain                                                                                      | Could change                       |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- | ---------------------------------- |
| N1  | How `test.yml` caches Maven dependencies, and whether the HTTP 429 runs missed the cache                                                                            | Evidence request 1; then `gh run view <id> --log` on the 429 runs                                  | C3, D7, D12                        |
| N2  | How the R job's 956 s divides between package build, Spark start-up and tests                                                                                       | Evidence request 2                                                                                 | C10, D31, the lower bound          |
| N3  | The default ANSI setting of the Python and R test sessions (Spark version and configuration)                                                                        | Evidence request 3                                                                                 | D3                                 |
| N4  | Local time of the full `io` and `library-api` suites, and of `fhirpath` with ANSI off                                                                               | `time scripts/mvn-isolated.sh test -pl <module>` with and without the property, on a quiet machine | D9, D25                            |
| N5  | The exact commands of today's full local build, and whether 25–28 minutes is per build or for both                                                                  | the implementing agent's session log                                                               | section 7 baseline                 |
| N6  | Warm time of `install -pl library-runtime -am -DskipTests`                                                                                                          | timed run                                                                                          | D34, Stage 1 time                  |
| N7  | That `module_graph.py` runs locally from a diff, and the actual graph (are Python and R downstream of every Java module?)                                           | run it in a worktree                                                                               | Stage 1 selection, D2              |
| N8  | That the ANSI-off step (`mvn test` with `-Dsurefire.reportsDirectory`, `-Djacoco.skip=true`) and the compliance step behave in CI as locally, and how long they add | the first CI run of C4                                                                             | D7, D8                             |
| N9  | Whether `-Dtest='au.csiro.pathling.views.**.*,AnsiSqlTypeParserTest'` selects all view classes                                                                      | one local run                                                                                      | Stage 1                            |
| N10 | Review agent duration, and its order relative to CI today                                                                                                           | the agents' session logs                                                                           | D10, section 7                     |
| N11 | Whether `core.hooksPath` is set in every agent worktree, and which instruction file every agent loads                                                               | `git config --get core.hooksPath` in a worktree; the agent harness configuration                   | D16, D32                           |
| N12 | The processor count of GitHub's runners for this repository                                                                                                         | runner logs                                                                                        | D13                                |
| N13 | Whether a `pull_request` run uses the merge commit's copy of the workflow                                                                                           | GitHub documentation, or the first slice after C4                                                  | C7 and C8 timing                   |
| N14 | Where the 9 compliance exclusions are defined                                                                                                                       | `git grep -n "row_index" origin/issue/2884 -- fhirpath/src/test`                                   | D20                                |
| N15 | The owner's own list of protected paths                                                                                                                             | the owner's review of C2                                                                           | D19, D20                           |
| N16 | Whether `scripts/mvn-isolated.sh`'s Ivy cache can hold a stale SNAPSHOT jar, which `CONTRIBUTING.md` reports for the shared cache                                   | reading the script; one Python run after a Java change                                             | AC2 reproductions for Python and R |
| N17 | Runner-minute cost or quota for the repository                                                                                                                      | repository billing settings                                                                        | D7, D11                            |
| N18 | The fork-count property name and its accepted values                                                                                                                | `CONTRIBUTING.md`, root `pom.xml`                                                                  | D27                                |
| N19 | Whether `utilities`, `fhir-schema`, `terminology` or `legacy-export` have ANSI-sensitive behaviour                                                                  | E03's open point; a code search                                                                    | D3                                 |
| N20 | The CI failure rate of pushes without a full local build                                                                                                            | AC1, after C8                                                                                      | D9, D25, section 7                 |

### Evidence requests

These are read-only lookups that would materially change the design. The design is
complete on the stated assumptions without them.

1. **Maven caching in `test.yml`.**
    - Claim: how the test jobs restore the Maven repository before "Build dependencies".
    - Command:
      `git show 'origin/issue/2884:.github/workflows/test.yml' | grep -n -B2 -A8 -E "actions/cache|setup-java|cache:|maven.repo"`
    - Why: it decides whether C3 is a resolver-retry tweak or a new cache. HTTP 429 is
      the largest single failure kind (E35).
    - Assumed meanwhile: some caching exists (`warm-maven-cache.yml` exists; E06) but
      does not cover every job's resolution.
2. **How the R job's 956 s divides.**
    - Claim: the split of the R job's build-and-test step between package build, Spark
      start-up and tests.
    - Command: `gh run view 47977303558 --repo aehrc/pathling --log --job <R job id> | grep -n -E "testthat|test-.*\.R|Duration|\[ (FAIL|PASS|SKIP)"`
      (the job id from `gh run view 47977303558 --json jobs`).
    - Why: it decides whether sharding R (C10) can lower the floor.
    - Assumed meanwhile: mostly tests.
3. **The Spark ANSI default in the Python and R test sessions.**
    - Claim: which ANSI setting the Python and R tests actually run under.
    - Command:
      `git grep -n -E "<spark.version>|sparkVersion|spark\.sql\.ansi" origin/issue/2884 -- pom.xml lib/python lib/R`
    - Why: if they run with ANSI off by default, D3's reading leaves the ANSI-on path of
      Python and R untested.
    - Assumed meanwhile: Spark's default is ANSI on, matching the Java tests.

## 11. Risks

- **Turning on ANSI-off and compliance in CI exposes failures that block every slice.**
    - Noticed: C4's own pull request selects every suite (E20), so its CI shows them
      before anything depends on it.
    - Response: fix them in C5. Any expectation or exclusion question goes to the owner
      (A1, A2). C8 waits.
- **More CI work means more HTTP 429.**
    - Noticed: AC1 infrastructure counts.
    - Response: C3 hardening, the in-job design (D7) and cancellation (D11). If the rate
      rises, a scheduled warm-up of the cache before the working day. `warm-maven-cache.yml`
      already exists (E06).
- **Lighter local checks raise the CI failure rate more than estimated.**
    - Noticed: AC1 `report`.
    - Response: the D25 rule adds checks back.
- **Hooks are bypassed (`--no-verify`) or not installed, or agents ignore the
  instructions (E15).**
    - Noticed: the ready check finds failed CI runs with no reproduction records. Pushes
      show up in GitHub with no pre-push record.
    - Response: the ready check fails, and the summary names the gap to the owner.
- **A forged approval record (one identity; E34).**
    - Noticed: the owner reads the approvals in the summary.
    - Response: move to owner-signed approvals (D21).
- **A CI run uses an old workflow copy and silently skips the ANSI-off pass.**
    - Noticed: Verify gates fails, or is absent from the run. The ready check requires it.
    - Response: merge the base into the slice branch.
- **Non-reproducible failures stall AC2.**
    - Noticed: escalations under D24.
    - Response: CI fork count reproduction, then `flaky-suspect` issues for the owner to
      triage.
- **The shared machine slows local checks (E10).**
    - Noticed: AC1 durations against load.
    - Response: D27, and fewer and shorter local runs overall.
- **Exclusions-on compliance hides newly passing excluded cases (7 of 9; E14).**
    - Noticed: the pre-release report.
    - Response: the owner decides at T048 or a release whether to remove the exclusions.
      Agents do not (A2).
- **The AC1 log is lost or diverges, being machine-local.**
    - Noticed: `report` gaps.
    - Response: backfill CI failures with `record-ci --pr`. Local records cannot be
      recovered, so the file is backed up with the project's shared files.
- **R remains the bound and its slowness grows.**
    - Noticed: CI timings in AC1.
    - Response: C10.
- **The base breaks for reasons outside the slice.**
    - Noticed: `base-broken` records.
    - Response: owner, separate fix pull request.
