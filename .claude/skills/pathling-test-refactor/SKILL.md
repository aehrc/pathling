---
name: pathling-test-refactor
description: Refactor Pathling's test suites to shorten the continuous integration build without losing coverage. Use when asked to speed up CI or a slow test suite, to remove redundant or duplicate tests, to consolidate test classes or fixtures, or to prove that a change to the tests kept every covered line and branch covered.
---

# Refactoring the test suites

Reduce CI wall-clock time without shrinking the set of covered lines and branches. Measure both
before the first edit and after the last.

Edit test code and build configuration only. Coverage reports are compared line by line, which
needs `src/main` unchanged. A saving that needs a production change is a finding to report.

Treat the parallelism as fixed and already optimal: fork counts, `reuseForks`, JUnit parallel
execution, Spark's master thread count and the CI job graph stay as they are. Every lever cuts the
work the tests do.

`$S` is this skill's `scripts` directory. `$W` is a scratch directory that git does not track.

## 1. Find the critical path

```bash
uv run $S/ci_times.py                           # job and step times, with run and job IDs
gh run view --job <job-id> --log > $W/ci.log
uv run $S/test_times.py --forks <N> $W/ci.log   # time of each Maven plugin execution
```

Pull requests from `release/` branches run `pre-release.yml`: pass `--workflow pre-release.yml`.

The **critical path** is the longest chain of jobs, counting each job's `needs`. Time saved
anywhere else shortens nothing. Within its job, the `parallel` column (class seconds per
wall-clock second) gives the regime:

- **Serial** (near 1.0): the time is the sum of the class times, start-up included.
- **Forked** (well above 1.0): the time is about `max(slowest class, total / forks)`, because a
  fork takes a whole class at a time. `--forks <N>` reports which binds. If it is the slowest
  class, removing tests from other classes saves nothing.

`<N>` is the plugin's `forkCount` in the POM. `1C` is one per processor, 4 on the CI runners.

If the time is in an execution that runs no tests, or the user's suite is off the critical path,
say so and continue only if the user still wants the work.

Done when you can name the job, the plugin execution, its wall-clock seconds and its regime.

## 2. Take the baseline

Read [`references/suites.md`](references/suites.md) now and use its commands as written. The
obvious ones produce reports that cannot be compared.

At the starting commit, run the whole suite in the background and copy every coverage report and
test report directory to `$W/baseline/`. Continue with step 3 meanwhile.

## 3. Rank the candidates

```bash
uv run $S/test_times.py --forks <N> <reports directory>   # the CI artifact of the same run
```

Read classes from the top until they account for half of the class time. Then run the searches in
[`references/levers.md`](references/levers.md): a cost repeated in many classes, such as a Spark
session built per class, can be large in total while no single class ranks. Give each candidate
a lever, or the reason it is left alone:

| Signal                                                         | Lever                                                                                                              |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| Listed under "Classes that ran more than once"                 | Fix the build configuration that selects it twice                                                                  |
| High `fixture s`, or the same fixture built by many classes    | [Fixture scope](references/levers.md#fixture-scope)                                                                |
| High `fixture s` in classes with a Spring context              | [Spring context cache](references/levers.md#spring-context-cache)                                                  |
| Server integration classes with the same context configuration | [Merged integration classes](references/levers.md#merged-integration-classes)                                      |
| A method with many `runs` and a high total                     | Remove subsumed runs, then [Spark jobs per test](references/levers.md#spark-jobs-per-test) for the rest            |
| Several Spark actions in one test                              | [Spark jobs per test](references/levers.md#spark-jobs-per-test)                                                    |
| Few tests, each slow                                           | [Data size](references/levers.md#data-size) or [Assertion level](references/levers.md#assertion-level)             |
| A test time just above a round number of seconds               | [Timers](references/levers.md#timers)                                                                              |
| One behaviour asserted at two levels                           | Keep the cheaper test, if it subsumes the other                                                                    |
| Time spread evenly across a module's classes                   | [Logging](references/levers.md#logging), [Coverage instrumentation](references/levers.md#coverage-instrumentation) |

The expected saving is the fall in the regime's time, not the seconds removed. In a forked regime
bound by the slowest class, only that class's time counts. A single slow test may only be paying
warm-up that its removal moves to the next test, so its saving is unproven until the gate.

Done when every candidate has a lever and an expected saving in seconds.

## 4. Make one change at a time

For each candidate, largest saving first:

1. Run only the classes the change touches. Keep the coverage report as `$W/<name>.before.xml`.
2. Make the change as its lever's section describes. Remove a test only if it is
   [redundant](#redundancy).
3. Run the same classes again and compare:

    ```bash
    uv run $S/coverage_diff.py $W/<name>.before.xml <coverage report>
    ```

    - Exit 0: coverage is unchanged. This does not show that a removed test was redundant.
    - Exit 1: restore a test that reaches the lines listed, or leave them for the gate to show
      that another class does.
    - Exit 2: something under `src/main` changed.

4. Add a row to the **ledger**, `$W/ledger.md`, for each test removed or moved: the test, its
   subsumer or new location, and how that was established.
5. If fixtures were shared or classes merged, run once more with methods and classes in random
   order.
6. Commit the change on its own, so that a gate failure can be bisected.

## 5. Gate

Run the whole suite at the final commit, as in step 2. All of these must hold:

- The suite passes.
- `coverage_diff.py` exits 0 against each baseline coverage report.
- Every test that `test_times.py --baseline $W/baseline <reports directory>` lists under "In the
  baseline only" or "Fewer runs than the baseline" has a ledger row naming its subsumer or its
  new location.

Then measure the saving. Local timings are noisy: consecutive runs of an unchanged suite have
differed by 30%, so compare warm runs. For CI, push the branch and compare the job's time with
the range `ci_times.py` printed. A saving inside that range has not been shown.

## 6. Report

Give before and after for the CI job time, the plugin execution time, the class time, the test
count and the covered lines and branches. Include the ledger and the findings not acted on. Cite
the run IDs and the files under `$W`.

## Redundancy

A test is **redundant** only when a surviving test **subsumes** it: same code reached, same
partition of the input, an assertion at least as strong. Unchanged coverage shows only the first.
A singular and a repeating element execute the same lines over a scalar and an array column, and
both tests are needed. The `fhirpath-test-designer` skill lists the partitions of a FHIRPath
feature.

Where subsumption is not evident from reading, make the subsumer go **red**: break the asserted
behaviour in the production code and run it. If it fails, the removal stands. If it passes, the
test stays. Discard the production change before running anything else.

Leave the conformance suites as they are: the `fhirpath-js` corpus, the `sql-on-fhir` submodule
and the exclusion baselines.

## What the checks do not cover

- The server compiles against the test-jars of `utilities`, `fhirpath` and `terminology`, and is
  outside the root reactor. Search `server/src/test` before changing a shared test helper there.
- R has no coverage measurement and Playwright contributes none, so a removal there rests on a
  **red** subsumer alone.
