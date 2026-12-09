# Shorten the time from a finished slice to a mergeable pull request

Issue: #3112. The design that meets this specification is in [plan.md](plan.md), with the
detail it builds on in [research.md](research.md). The evidence ids (E01–E44) refer to
[evidence/](evidence/README.md).

## Problem

Fixed on 2026-12-08. This section did not change from round to round. It holds only what
the owner said or agreed to (**owner**) and what follows from a project document or the
evidence (**derived**, with the source). What was learned from judging solutions is in
"Refinements" below.

This section states one objective and the things that must hold at merge. Everything else is
a design choice.

### Setting

Pathling's core libraries are developed partly by an agentic pipeline. A specification is
delivered as a series of slices. For each slice an implementing agent writes tests and
code, a review agent reviews the result, and the owner approves. Each slice is a pull
request into an integration branch for the spec, and that branch is later merged towards a
release branch (E04). GitHub Actions runs the test suites on every pull request (E01).
Today the implementing agent also runs the full build locally, twice, before it opens the
pull request (E08). _(derived: E01, E04, E08)_

Scope: the core modules and the Python and R libraries built on them. The server and the
admin UI are out of scope. _(owner)_

### Objective

Minimise the elapsed time from "the slice's code is complete" to "its pull request can be
merged", without asking for more of the owner's attention per slice than today. _(owner)_

A pull request can be merged when the constraints below hold for it, the review agent has
no open findings, and the owner has approved. _(derived: the Setting; `CONTRIBUTING.md`)_

### What must be verified by merge

Where a check runs, and when, is a design choice.

| #   | Constraint                                                                                                         | Source                                                                                                                    |
| --- | ------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------- |
| V1  | Every test suite of the core modules and of the Python and R libraries has passed.                                 | derived: `CONTRIBUTING.md` ("Builds are always verified to be green within CI before merging")                            |
| V2  | Every test has run under both `spark.sql.ansi.enabled` settings.                                                   | owner: spec `tasks.md` (E05). The tests that read the switch are in `encoders`, `io`, `fhirpath` and `library-api` (E03). |
| V3  | The SQL on FHIR compliance suite has passed, with a failure failing the check. No gate does this today (E06, E14). | owner                                                                                                                     |

### Authority

| #   | Constraint                                                                                                                                                       | Source                                             |
| --- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------- |
| A1  | A change to a protected expectation needs the owner's approval before it is committed. Protected: YAML conformance, FHIRPath-layer and SQL on FHIR expectations. | owner: spec `tasks.md`, `plan.md` (E05)            |
| A2  | An agent does not change a gate, an exclusion or a test's expectation on its own authority.                                                                      | owner: handoff of 2026-12-04 for the CI speed work |

Facts about the environment are in E15. They are not requirements.

### What a solution must contain

1. For each stage from "slice's code complete" to "merged": what runs, where, and in what
   order, including the fix loop after review or a CI failure.
2. What happens when a check fails at each stage.
3. How each constraint (V1–V3, A1, A2) is met, and how each entry of the round's
   refinements file is met.
4. The changes needed, where they land, and the order they must land in.
5. The expected effect on the objective, with every figure tied to evidence or marked as
   an estimate, and a statement of what bounds the result from below.
6. A decision register: every trade-off, assumption and decision the solver made where
   this file, the refinements and the evidence did not settle the matter.
7. The cost of each constraint and refinement, and the list of claims that need evidence.

## Refinements

What has been added to the problem above by judging earlier solutions. A
solution meets every entry here as well as the problem. Each entry carries its reason and
its status: **owner** (the owner said so or agreed) or **provisional** (the judge's
reading, not confirmed by the owner; a solver follows it and says what it costs).

The three lists are in order of preference: an objection to a solution is written as an
acceptance criterion where possible, as a trade-off preference if not, and as a design
constraint only as a last resort.

### Acceptance criteria

Concrete, checkable statements a solution must satisfy. The record AC1 asks for is called
the **test telemetry** (owner, 2026-12-08).

| #   | Criterion                                                                                                                                                                        | Reason                                                                                                                                                                                       | Status            |
| --- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------- |
| AC1 | Every run of a local check, and every failed CI run, is recorded with its stage, its result and the failing test classes, in a place from which failures can be counted by kind. | Nobody knows how often a push would fail a given check. CI history shows only the failures that got past a full local build (E35), so it cannot say which local checks are worth their time. | owner, 2026-12-08 |
| AC2 | A failure seen in CI is reproduced locally, and then seen to pass locally, before the next push.                                                                                 | On pull request #2868 (Parquet on FHIR stage 3: ingest and egress without HAPI) the same test classes failed in CI on four successive pushes (E35).                                          | owner, 2026-12-08 |

### Trade-off preferences

What to prefer when two things the problem wants pull apart.

| #   | Preference                                                                                                                                                                                                                                                                                                              | Reason                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | Status            |
| --- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------- |
| TP1 | Until the record kept under AC1 shows how often slices break them, prefer running the SQL on FHIR view tests locally before a push over finding their failures in CI.                                                                                                                                                   | The owner ranks them the highest-value tests in `fhirpath`. They take about 40 s per ANSI setting on a quiet machine (E13), and there is no evidence that they rarely fail.                                                                                                                                                                                                                                                                                                                        | owner, 2026-12-08 |
| TP2 | When a slice changes a Java class or method that a Python or R wrapper calls, a wrapper, or its tests, prefer running a slice of the Python and R tests locally before a push over finding a broken wrapper in CI. The slice is chosen to cross into Java at every entry point the wrappers call that has a test (E41). | In the owner's experience a change to the public API is likely to break the wrappers (E40). The Python and R jobs are the slowest in CI (E02, E39), so a break found there costs the longest round trip. The trigger is the list of classes the wrappers actually call, not the `library-api` module: about 30 of the roughly 75 calls the Python wrapper makes go to classes in other modules (`encoders`, `terminology`, `fhirpath`, `fhir-schema`, `io`) and to the external bulk client (E41). | owner, 2026-12-08 |

### Design constraints

Limits on the solution itself.

| #   | Constraint                                                                                                                                                                                                                                                          | Reason                                                                                                                                      | Status            |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | ----------------- |
| DC1 | A solution changes CI workflows, build configuration, scripts and the standing instructions the agents work from. It does not change the structure of the engine or what any test asserts.                                                                          | The task is the pipeline, not the product.                                                                                                  | provisional       |
| DC2 | The once-per-spec final run (E05, task T048) stays as it is.                                                                                                                                                                                                        | It is a separate safeguard and not the source of the delay.                                                                                 | provisional       |
| DC3 | The changes serve later specs as well as spec #2884 (Check schemas early, and read invalid values as empty).                                                                                                                                                        | The pipeline is meant to be reused (E15, claim 4).                                                                                          | provisional       |
| DC4 | The local Python slice leaves out the terminology tests (`test_udfs.py`, `test_terminology_relations.py`, `test_terminology_import.py`, `test_local_terminology_config.py`) unless the slice changes the `terminology` module or the terminology code of a wrapper. | They are about half of the slice's test time (about 98 s of 190 s in CI, E41) and exercise code a slice outside terminology does not touch. | owner, 2026-12-08 |
| DC5 | The local Python slice leaves out `tests/cli/`.                                                                                                                                                                                                                     | Those tests are about 47% of the Python suite's test time and reach no Java entry point the library tests do not (E41).                     | provisional       |
