# Implementation Plan: Decimal annotation at eight fractional digits

**Feature**: `2893-decimal-annotation-scale` | **Date**: 2026-12-01 | **Spec**: [spec.md](spec.md)

## Summary

The `numeric` annotation of a stored decimal moves from `DECIMAL(38,6)` to the specification's
`DECIMAL(38,8)`, rounded half-up, a documented divergence from the specification's half-even
(aehrc/parquet-on-fhir#17). System.Decimal stays `DECIMAL(38,6)`.

All of the change is in `DecimalNumericKind`, the one place that knows how a decimal's text becomes
a number. It gains the annotation's type and splits its decoding into its two steps: text to the
annotation (`try_cast` to `DECIMAL(38,8)`), and the annotation to System.Decimal (`try_cast` to
`DECIMAL(38,6)`). Both steps are native Spark casts, and both round half-up
(`evidence/README.md`). Every path from text to System.Decimal goes through both steps, so annotated
and unannotated data agree. A number that is not text, such as the input of `encodeNumeric`, takes
only the second step, so a computed value keeps its 32 integer digits. The `BigDecimal` mirror used
outside the plan gets the same two steps. The canonical quantity is converted from the first step's
value.

## Technical Context

**Language/Version**: Java 21.
**Primary Dependencies**: Apache Spark 4.1 SQL API (`Column.try_cast`), HAPI FHIR,
`java.math.BigDecimal`.
**Storage**: Parquet on FHIR tables, the `__numeric` annotation field.
**Testing**: JUnit 5 with parameterised tests, Spark local sessions, the FHIRPath DSL tests, and
the YAML conformance suites as a regression check.
**Target Platform**: The core library on the JVM, through Java, Python and R.
**Project Type**: Library.
**Performance Goals**: No new cost beyond one extra native cast per decoded decimal. No UDF on the
decoding path.
**Constraints**: The main code of `fhir-schema` and `io` uses the Spark SQL API only, not Catalyst
(FR-048). The tests of `fhir-schema` may use `spark-sql` at test scope, to evaluate columns in a
local session (owner, 2026-12-01). Results must not depend on the session's ANSI setting, so every
cast is a `try_cast`. Maven in this worktree runs through `scripts/mvn-isolated.sh`.
**Scale/Scope**: About 6 production files in `fhir-schema` and `fhirpath`, a javadoc in
`utilities`, the tests that pin `(38,6)` annotations, and the documents listed in FR-010.

## Constitution Check

The constitution is `~/.claude/CLAUDE.md`, the work profile's `CLAUDE.md`, the project's
`CLAUDE.md`, `.claude/CLAUDE.md` and `CONTRIBUTING.md`.

- **Simplicity.** One class owns the rule. No UDF, no new class, no new dependency. The text-path
  and number-path split is the minimum that keeps computed values with 31 or 32 integer digits
  (see `research.md`, R4). Pass.
- **Test-driven development.** Every behaviour change starts with a failing test: the kind's unit
  tests, the `BigDecimal` mirror, parity across the three read paths, the conversion and the
  canonical value (see `tasks.md`). Pass.
- **Test-expectation approval.** Changed expectations in FHIRPath-layer and higher tests are listed
  with old and new values and approved by the owner before they change (FR-012). Planned as an
  explicit gate task. Pass.
- **Language conventions.** `final`, nullability annotations, javadoc with full sentences, no inner
  classes, `Optional` composition where the code already uses it, google-java-format via
  `spotless:apply`. Pass.
- **Module rules.** `fhir-schema` uses `Column.try_cast` only, which is the public SQL API. Pass.
- **Specs and evidence.** Spec in tracked `specs/`, measurements and scripts in `evidence/`. Pass.
- **Commits.** None until the owner asks.

| Violation | Why needed | Simpler alternative rejected because |
| --------- | ---------- | ------------------------------------ |
| None      |            |                                      |

## Project Structure

### Documentation (this feature)

```text
specs/2893-decimal-annotation-scale/
├── spec.md
├── plan.md                          # This file.
├── research.md
├── data-model.md
├── contracts/numeric-annotation.md  # The annotation's stored contract, and its divergence.
├── quickstart.md
├── checklists/requirements.md
├── evidence/                        # Spark and DuckDB probes.
└── tasks.md
```

### Source code (repository root)

```text
utilities/src/main/java/au/csiro/pathling/utilities/SystemDecimal.java      # Javadoc only.
fhir-schema/src/main/java/au/csiro/pathling/schema/annotation/kinds/
├── DecimalNumericKind.java       # Annotation type; annotate / toSystemDecimal / decode;
│                                 # annotationValue / decodeValue.
└── QuantityCanonicalKind.java    # Canonical from annotationValue.
fhirpath/src/main/java/au/csiro/pathling/fhirpath/
├── encoding/QuantityEncoding.java              # encodeNumeric on toSystemDecimal; canonicalOf on
│                                               # annotationValue.
└── function/provider/ConversionLogic.java      # toDecimal() of a string through decode.
fhirpath/src/main/java/au/csiro/pathling/search/filter/
├── NumericMatchingSupport.java   # No code change; its decodeValue call changes meaning.
└── QuantityMatcher.java          # Search value canonicalised from annotationValue.

fhir-schema/src/test/java/au/csiro/pathling/schema/annotation/kinds/
├── DecimalNumericKindTest.java
└── QuantityCanonicalKindTest.java
io/src/test/java/au/csiro/pathling/io/{DecimalTransformTest,DefinedSchemaReadTest}.java
fhirpath/src/test/java/au/csiro/pathling/fhirpath/
├── column/StoredNumericAnnotationTest.java
├── collection/AnnotatedTypesParityTest.java
├── QuantityNumericAnnotationTest.java
├── encoding/NumericQuantityCanonicalTest.java
└── dsl/ConversionFunctionsDslTest.java
fhirpath/src/test/java/au/csiro/pathling/search/
├── SearchValueSystemDecimalTest.java
└── UcumQuantityRangeSearchTest.java

site/docs/libraries/io/schema.md
docs/adr/0003-annotations-are-optional.md
specs/001-parquet-on-fhir/{spec.md,data-model.md,contracts/*.md,issues/28-completion-checklist.md}
```

**Structure Decision**: No new modules or classes. The annotation's type lives in
`DecimalNumericKind` in `fhir-schema`, beside the annotation's name in `LayoutFields`, because it is
a fact of the storage layout. System.Decimal stays in `utilities`, because it is the engine's type.

## Phase 0: Research

Recorded in [research.md](research.md): R1 System.Decimal stays `(38,6)`; R2 half-up for the
annotation; R3 half-up for the narrowing; R4 the text and number paths; R5 where the type lives;
R6 the `BigDecimal` mirror; R7 the canonical value's source; R8 data at other types; R9 literals;
R10 the test strategy; R11 where release notes go.

## Phase 1: Design & Contracts

- **Data model**: [data-model.md](data-model.md), the four values a decimal passes through and their
  rules.
- **Contract**: [contracts/numeric-annotation.md](contracts/numeric-annotation.md), the stored
  annotation as other readers see it, which is folded into
  `specs/001-parquet-on-fhir/contracts/storage-layout.md` by FR-010.
- **Quickstart**: [quickstart.md](quickstart.md), the end-to-end checks.

Re-check of the constitution after design: no change.
