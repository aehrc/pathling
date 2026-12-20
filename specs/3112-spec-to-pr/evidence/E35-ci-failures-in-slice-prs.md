# E35: CI failures on pushes to slice pull requests

- **Claim:** Spec 2884's 7 slice pull requests (including the release-sync one) had 27 pull-request test runs; 6 failed and none were cancelled. None of the 6 was a SQL on FHIR view test failure: 5 were Maven Central rate limiting (HTTP 429) while resolving dependencies, and 1 was a real test failure in the `fhirpath` module (`AnnotatedTypesParityTest`, PR 3079). Across all 28 pull requests found (spec 2884 plus the earlier specs 2881 and 2367), there were 92 runs and 14 failures: 5 `fhirpath-other`, 4 `other-java-module` (library-api, always alongside fhirpath), 2 `r`, 6 `infrastructure`, 1 `unknown`, and 0 `view-tests`, `python`, `build-or-format` or `sonar`.
- **Status:** verified (unreviewed), collected by a subagent on 2026-12-08
- **Source:** GitHub Actions history of aehrc/pathling
- **How to check:**
    - `gh pr list --repo aehrc/pathling --base issue/2884 --state all --limit 100 --json number,title,headRefName,state,createdAt,mergedAt`
    - `gh pr list --repo aehrc/pathling --state all --limit 300 --search "created:>2026-09-01" --json number,title,headRefName,baseRefName,state`, keeping base branches matching `^issue/[0-9]+$` (28 pull requests; fewer than 30, so none dropped)
    - `gh run list --repo aehrc/pathling --workflow test.yml --branch <headRefName> --event pull_request --limit 100 --json databaseId,headSha,conclusion,status,createdAt,updatedAt`
    - `gh run view <id> --repo aehrc/pathling --json jobs --jq '.jobs[] | select(.conclusion=="failure") | {name, steps: [.steps[] | select(.conclusion=="failure") | .name]}'`
    - `gh run view <id> --repo aehrc/pathling --log-failed`, searched for `Tests run:` lines with failures or errors and for `##[error]` / `[ERROR]` lines.
- **Does not show:**
    - During this period the implementing agent ran the full build locally before pushing. Failures caught locally never reached CI, so these counts are only the failures that got past a full local build. They understate how often a push would fail if nothing ran locally.
    - None of the 14 failed runs has an expired log; all were readable. Run 35816971937 (PR 2767) failed at "Set up build environment" with no cause in its log, so it is `unknown` rather than expired.
    - No failed run was re-run (every one is attempt 1), so there is no same-commit pass to show flakiness directly. In every case a later push, not a re-run, produced the next result. For the Maven Central 429 failures the next push passed, which is consistent with the cause being external, but that is an inference.
    - Pull requests of spec 2881 (13 pull requests, branches `issue/2881_*`, all merged) returned no `pull_request` runs for the test workflow, so they contribute 0 runs; the reason was not investigated. They are listed in the table with 0 runs and are not evidence of a clean record.
    - The latest run on PR 3098 was still in progress when collected, so it counts as a run but not as a success or failure.
    - A run counts as failed if its overall conclusion was `failure`. A run's kind is judged from its job, step and log text only; no commit was inspected.
    - Run counts are per head branch. A single push can start more than one run only if the workflow triggers more than once, so runs are an approximation of pushes.

## Per pull request

Spec 2884 (slice pull requests, base `issue/2884`).

| PR and title                                                                         | Head branch      | State  | Runs   | Success | Failure | Cancelled         |
| ------------------------------------------------------------------------------------ | ---------------- | ------ | ------ | ------- | ------- | ----------------- |
| 3067 Share a corpus of non-conformant FHIR data across the core test suites          | issue/2884-1a-i  | merged | 3      | 2       | 1       | 0                 |
| 3069 feat: Check a schema against the definitions before it is read                  | issue/2884-1a-ii | merged | 7      | 6       | 1       | 0                 |
| 3071 feat: Check inferred and defined schemas in every reader before it reads        | issue/2884-1b-i  | merged | 2      | 1       | 1       | 0                 |
| 3075 feat: Check stored schemas in every source before it reads                      | issue/2884-1b-ii | merged | 2      | 2       | 0       | 0                 |
| 3079 feat: Read invalid dates, times and decimals as elements that convert to empty  | issue/2884-2     | merged | 9      | 7       | 2       | 0                 |
| 3096 chore: Merge release/11.0.0 into issue/2884 (release sync)                      | issue/2884-sync  | merged | 2      | 1       | 1       | 0                 |
| 3098 feat: Write, ingest and deduplicate invalid values consistently (#2884 slice 3) | issue/2884-3     | open   | 2      | 1       | 0       | 0 (1 in progress) |
| **Spec 2884 total**                                                                  |                  |        | **27** | **20**  | **6**   | **0**             |

Other specs using the same pattern (created since 2026-09-01), noted separately.

| PR and title                                                                         | Base / head branch                          | State  | Runs   | Success | Failure | Cancelled |
| ------------------------------------------------------------------------------------ | ------------------------------------------- | ------ | ------ | ------- | ------- | --------- |
| 2767 Parquet on FHIR M1: The layout                                                  | issue/2367 / issue/2761                     | merged | 23     | 22      | 1       | 0         |
| 2800 M2: The engine reads both layouts and the fhirpath suites run on the new layout | issue/2367 / issue/2762                     | merged | 17     | 15      | 2       | 0         |
| 2817 M3: Bundles and XML reach the new layout                                        | issue/2367 / issue/2763                     | merged | 7      | 7       | 0       | 0         |
| 2826 Parquet on FHIR M4: the flip                                                    | issue/2367 / issue/2764                     | merged | 4      | 4       | 0       | 0         |
| 2838 Parquet on FHIR stage 1: retire the old layout                                  | issue/2367 / issue/2829                     | merged | 3      | 3       | 0       | 0         |
| 2861 Parquet on FHIR stage 2: harden                                                 | issue/2367 / issue/2830                     | merged | 2      | 2       | 0       | 0         |
| 2868 Parquet on FHIR stage 3: ingest and egress without HAPI                         | issue/2367 / issue/2831                     | merged | 7      | 3       | 4       | 0         |
| 2857 PoF stage 2: tickets 22, 23, 24 and 25                                          | issue/2830 / issue/2830-small-tickets       | closed | 2      | 1       | 1       | 0         |
| 3007 refactor: Share the by-name schema projection from io                           | issue/2881 / issue/2881_01-projection       | merged | 0      | 0       | 0       | 0         |
| 3008 feat: Read FHIR resources into a schema defined up front                        | issue/2881 / issue/2881_02-io-foundation    | merged | 0      | 0       | 0       | 0         |
| 3009 test: Compare schemas as SC-002 defines sameness, in Java, Python and R         | issue/2881 / issue/2881_02b-schema-equality | merged | 0      | 0       | 0       | 0         |
| 3013 Load FHIR resources in Java with a schema set defined up front                  | issue/2881 / issue/2881_03-sources          | merged | 0      | 0       | 0       | 0         |
| 3014 Read with a schema set from every Python and R source                           | issue/2881 / issue/2881_03b-bindings        | merged | 0      | 0       | 0       | 0         |
| 3017 Document schema sets and record decisions made since the spec                   | issue/2881 / issue/2881_03c-docs            | merged | 0      | 0       | 0       | 0         |
| 3023 Take schema sets from data and keep them in files                               | issue/2881 / issue/2881_04-schema-sets      | merged | 0      | 0       | 0       | 0         |
| 3025 Encode a stream with a defined schema                                           | issue/2881 / issue/2881_05-streaming-encode | merged | 0      | 0       | 0       | 0         |
| 3026 Engine parity of the YAML loads and removing dense                              | issue/2881 / issue/2881_06-engine-parity    | merged | 0      | 0       | 0       | 0         |
| 3034 Move the checks against the definitions to #2884                                | issue/2881 / issue/2881_07-rescope          | merged | 0      | 0       | 0       | 0         |
| 3038 Skip blank documents and fail on null ones in an encode with a schema           | issue/2881 / issue/2881_review-fixes        | merged | 0      | 0       | 0       | 0         |
| 3039 Close out #2881: full build and quickstart                                      | issue/2881 / issue/2881_closeout            | merged | 0      | 0       | 0       | 0         |
| 3040 Resolve the Sonar findings on defined schemas                                   | issue/2881 / issue/2881_sonar               | merged | 0      | 0       | 0       | 0         |
| **Other specs total (21 pull requests)**                                             |                                             |        | **65** | **57**  | **8**   | **0**     |
| **All (28 pull requests)**                                                           |                                             |        | **92** | **77**  | **14**  | **0**     |

Distinct pull requests: 28 (7 + 21). Runs: 92, one of them still in progress, so 91 finished: 77 success, 14 failure.

## Failed runs

Spec 2884.

| PR   | Run id      | Date       | Failed jobs (step)                            | Failing test classes                                                                                                            | Kind           | Passed on re-run?                           |
| ---- | ----------- | ---------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- | -------------- | ------------------------------------------- |
| 3067 | 47278440783 | 2026-12-04 | Test io (Build dependencies)                  | none; Maven could not fetch BOM POMs from Central, HTTP 429 Too Many Requests                                                   | infrastructure | not re-run; next push passed                |
| 3069 | 47415864558 | 2026-12-04 | Test R API (Set up build environment)         | none; same Maven Central 429 while reading `pathling.Rapi.sparkVersion`                                                         | infrastructure | not re-run; next push passed                |
| 3071 | 47606623149 | 2026-12-06 | Test legacy-export (Build dependencies)       | none; Maven Central 429                                                                                                         | infrastructure | not re-run; next push passed                |
| 3079 | 47775539897 | 2026-12-07 | Test fhir-schema (Build dependencies)         | none; Maven Central 429                                                                                                         | infrastructure | not re-run; next push failed (see next row) |
| 3079 | 47814323659 | 2026-12-07 | Test fhirpath (Run tests)                     | `au.csiro.pathling.fhirpath.collection.AnnotatedTypesParityTest` (`edgeCasesGiveTheSameResultsOverAnnotatedAndUnannotatedData`) | fhirpath-other | not re-run; next push passed                |
| 3096 | 47975710692 | 2026-12-08 | Test terminology (store) (Build dependencies) | none; Maven Central 429                                                                                                         | infrastructure | not re-run; next push passed                |

Other specs.

| PR   | Run id      | Date       | Failed jobs (step)                          | Failing test classes                                                                                                                                                                                                                                                                            | Kind                                            | Passed on re-run?                       |
| ---- | ----------- | ---------- | ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------- | --------------------------------------- |
| 2767 | 35816971937 | 2026-09-23 | Test io (Set up build environment)          | none shown; log has no error text                                                                                                                                                                                                                                                               | unknown                                         | not re-run; next push passed            |
| 2800 | 36509281638 | 2026-09-29 | Test R API (Build and test R API)           | R tests: `test-terminology-import.R`, `test-udfs-designation.R` and others (Spark UDF failure `FAILED_EXECUTE_UDF` in member_of, display, designation)                                                                                                                                          | r                                               | not re-run; next push passed            |
| 2800 | 36524547569 | 2026-09-29 | Test R API (Build and test R API)           | R test `test-udfs-designation.R` (same UDF failure)                                                                                                                                                                                                                                             | r                                               | not re-run; next push passed            |
| 2857 | 39384682284 | 2026-10-20 | Test terminology (no failing step recorded) | none; "The runner has received a shutdown signal"                                                                                                                                                                                                                                               | infrastructure                                  | not re-run; no later run on that branch |
| 2868 | 39851703012 | 2026-10-22 | Test library-api, Test fhirpath (Run tests) | `au.csiro.pathling.fhirpath.yaml.YamlReferenceImplTest` (testFhirQuantity, testTypes), `au.csiro.pathling.test.AnnotationFreeSuiteTest` (conformanceFixturesCarryNoAnnotations), `au.csiro.pathling.library.FhirPathToColumnTest` (oneColumnGivesEqualResultsOverFittedSchemasOfDifferingWidth) | fhirpath-other, other-java-module (library-api) | not re-run; next push failed            |
| 2868 | 39874288429 | 2026-10-22 | Test fhirpath, Test library-api (Run tests) | same four test classes and methods as the previous row                                                                                                                                                                                                                                          | fhirpath-other, other-java-module (library-api) | not re-run; next push failed            |
| 2868 | 39877004748 | 2026-10-23 | Test library-api, Test fhirpath (Run tests) | same four test classes and methods                                                                                                                                                                                                                                                              | fhirpath-other, other-java-module (library-api) | not re-run; next push failed            |
| 2868 | 39882410728 | 2026-10-23 | Test fhirpath, Test library-api (Run tests) | same four test classes and methods                                                                                                                                                                                                                                                              | fhirpath-other, other-java-module (library-api) | not re-run; next push passed            |

None of the 14 failed runs was a re-run (all attempt 1), and none had an expired log.

## Totals by kind

Each failed run is counted once under its main kind in the first table, giving 14. The four runs in 2868 also failed in `library-api`, which is shown separately as a secondary count. The share is of all 92 runs; for spec 2884 alone the denominator is 27.

| Kind                  | Failed runs (all 92)                                                 | Share of all runs | Failed runs (spec 2884, of 27) |
| --------------------- | -------------------------------------------------------------------- | ----------------- | ------------------------------ |
| view-tests            | 0                                                                    | 0%                | 0                              |
| fhirpath-other        | 5                                                                    | 5.4%              | 1                              |
| other-java-module     | 0 as main kind; 4 as a secondary (library-api, always with fhirpath) | 4.3% (secondary)  | 0                              |
| python                | 0                                                                    | 0%                | 0                              |
| r                     | 2                                                                    | 2.2%              | 0                              |
| build-or-format       | 0                                                                    | 0%                | 0                              |
| sonar                 | 0                                                                    | 0%                | 0                              |
| infrastructure        | 6                                                                    | 6.5%              | 5                              |
| unknown               | 1                                                                    | 1.1%              | 0                              |
| **Total failed runs** | **14**                                                               | **15.2%**         | **6 (22.2%)**                  |

Main-kind counts: 5 + 2 + 6 + 1 = 14. Spec 2884: 1 + 5 = 6.
