# Tasks: Decimal annotation at eight fractional digits

**Input**: Design documents in `specs/2893-decimal-annotation-scale/`
**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/numeric-annotation.md.

**Tests**: Test-driven development is mandatory. Every behaviour is covered by a test task that
precedes its implementation task, and those tests must be written to fail first.

**Organisation**: Tasks are grouped by user story so each story can be implemented and tested
independently. Paths are relative to the repository root. Maven runs through
`scripts/mvn-isolated.sh`, and `mvn spotless:apply -pl <module>` runs before each build.

Shorthand used below:

- `KIND` = `fhir-schema/src/main/java/au/csiro/pathling/schema/annotation/kinds/DecimalNumericKind.java`
- `KIND_TEST` = `fhir-schema/src/test/java/au/csiro/pathling/schema/annotation/kinds/DecimalNumericKindTest.java`

## Format: `[ID] [P?] [Story?] Description`

- **[P]**: can run in parallel (different files, no dependency on incomplete tasks).
- **[Story]**: the user story a task belongs to (US1, US2, ...); omitted for Setup, Foundational,
  and Polish.

---

## Phase 1: Setup

**Purpose**: Know which existing expectations change, and have them approved, before any test is
edited (FR-012).

- [x] T001 List every existing test expectation that this feature changes, with its file, its old
      value and its new value, in `specs/2893-decimal-annotation-scale/evidence/expectation-changes.md`.
      Find them by searching the tests of `fhir-schema`, `io`, `fhirpath` and `library-api` for the
      annotation's `(38,6)` type and for decimals with more than six fractional digits or more than 30
      integer digits, and by running the affected classes after T006, T014 and T025 if a list built by
      reading is incomplete. Include the plan baseline in `AnnotationPlanBaselineTest`. Exclude the
      schema-equality tests, whose `DECIMAL(38,6)` is an arbitrary annotation field (research R10).
- [x] T002 Ask the owner to approve the list in
      `specs/2893-decimal-annotation-scale/evidence/expectation-changes.md`, and record the decision and
      date there. No expectation listed is changed before this.

---

## Phase 2: Foundational

**Purpose**: The shared rounding corpus every story's tests use.

- [x] T003 Add the rounding corpus and an independent `BigDecimal` reference (half-up to 8, then
      half-up to 6, with the 30- and 38-digit range rules written out in the test) to `KIND_TEST`. The
      corpus holds ties at the seventh and ninth digits of both signs (`1.123456785`, `-0.000000005`,
      `0.1234565`), double rounding (`0.123456495`), a value just past a tie (`1.1234567851`), the carry
      (30 nines `.999999995`), 30 and 31 integer digits, zeros with exponents (`0e35`, `0e40`), a small
      exponent (`1e-9`) and non-decimal text.

**Checkpoint**: Corpus in place. No behaviour changed yet.

---

## Phase 3: User Story 1 - Pathling writes compliant numeric annotations (Priority: P1) 🎯 MVP

**Goal**: Every `__numeric` Pathling writes is `DECIMAL(38,8)`, rounded half-up (FR-001, FR-002).

**Independent Test**: Encode resources with the corpus values and check the type and value of every
`__numeric` against the reference.

### Tests for User Story 1 ⚠️ write first, confirm failing before implementing

- [x] T004 [US1] In `KIND_TEST`, assert that `compute` gives `DECIMAL(38,8)` and, for every corpus
      text, the reference's eight-place value evaluated by Spark, and that the static
      `annotationValue` gives the same values outside the plan.
- [x] T005 [P] [US1] In `io/src/test/java/au/csiro/pathling/io/DecimalTransformTest.java`, assert
      `_valueDecimal.__numeric` and a quantity's `_value.__numeric` are `DECIMAL(38,8)`, with
      `1.123456785` → `1.12345679`, `0.000000005` → `0.00000001`, and 31 integer digits → null with
      the text unchanged.
- [x] T006 [P] [US1] In `io/src/test/java/au/csiro/pathling/io/DefinedSchemaReadTest.java`, assert that
      a defined schema with the numeric annotation declares and stores it at `DECIMAL(38,8)`.

### Implementation for User Story 1

- [x] T007 [US1] In `KIND`, add the annotation's precision (38), scale (8), integer digits (30) and
      type; add `annotate(text)` as `try_cast` to that type and make `compute` return it; add
      `annotationValue(BigDecimal)` (research R5, R6). Leave `read`, `decode` and `decodeValue` as they
      are.
- [x] T008 [US1] Apply the approved expectation changes (T002) for the `fhir-schema` and `io` tests,
      and fix any place found by T005 or T006 that declares the annotation's type other than through
      `compute`, in `io/src/main/java/au/csiro/pathling/io/DefinedSchemaLogic.java`.
- [x] T009 [US1] Run `scripts/mvn-isolated.sh test -pl fhir-schema,io -am` and confirm it passes.

**Checkpoint**: Written tables comply. Unannotated stored decimals already decode through eight
places, because the engine reads a computed annotation with `read`.

---

## Phase 4: User Story 2 - Annotated and unannotated data give the same answers (Priority: P1)

**Goal**: Every text becomes System.Decimal through the annotation's value, and numbers that are not
text keep today's decoding (FR-003 to FR-007).

**Independent Test**: The parity corpus gives identical results over annotated data, unannotated data
and data with the numeric annotation disabled.

### Tests for User Story 2 ⚠️ write first, confirm failing before implementing

- [x] T010 [US2] In `KIND_TEST`, assert that `decode` of every corpus text gives the reference's
      six-place value (`0.123456495` → `0.123457`, 31 integer digits → null), that `read` narrows a
      `DECIMAL(38,8)` and a `DECIMAL(38,6)` annotation half-up, that `toSystemDecimal` keeps a computed
      decimal with 32 integer digits, and that `decodeValue` matches the plan for every corpus text.
- [x] T011 [P] [US2] In
      `fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/AnnotatedTypesParityTest.java` and
      `fhirpath/src/test/java/au/csiro/pathling/fhirpath/column/StoredNumericAnnotationTest.java`, add
      parity cases for `0.1234565`, `0.123456495` and a 31-digit decimal over the three read paths.
- [x] T012 [P] [US2] In `fhirpath/src/test/java/au/csiro/pathling/fhirpath/dsl/ConversionFunctionsDslTest.java`,
      assert `'0.123456495'.toDecimal()` = `0.123457`, `'0.1234565'.toDecimal()` = `0.123457`, and a
      31-integer-digit string gives empty.
- [x] T013 [P] [US2] In
      `fhirpath/src/test/java/au/csiro/pathling/fhirpath/encoding/NumericQuantityCanonicalTest.java`,
      assert `encodeNumeric` of a decimal with 32 integer digits keeps its value.
- [x] T014 [P] [US2] In `fhirpath/src/test/java/au/csiro/pathling/search/SearchValueSystemDecimalTest.java`,
      assert a search value `0.123456495` matches as `0.123457`, and a 31-integer-digit value matches
      nothing.
- [x] T015 [P] [US2] In `fhirpath/src/test/java/au/csiro/pathling/fhirpath/QuantityNumericAnnotationTest.java`,
      assert a quantity's value `0.123456495` reads as `0.123457` on annotated and unannotated data.

### Implementation for User Story 2

- [x] T016 [US2] In `KIND`, add `toSystemDecimal(number)` as `try_cast` to System.Decimal and make
      `read` use it; make `decode(text)` `toSystemDecimal(annotate(text))`; make `decodeValue` round
      `annotationValue` half-up to six places (research R4, R6). Update the javadoc of each.
- [x] T017 [US2] In `fhirpath/src/main/java/au/csiro/pathling/fhirpath/function/provider/ConversionLogic.java`,
      decode a `STRING` source with `DecimalNumericKind.decode`. `BOOLEAN` and `INTEGER` stay a direct
      cast.
- [x] T018 [US2] In `fhirpath/src/main/java/au/csiro/pathling/fhirpath/encoding/QuantityEncoding.java`,
      make `encodeNumeric` use `DecimalNumericKind.toSystemDecimal`, and update the javadoc of
      `numericOf` and `numericValue`.
- [x] T019 [US2] Update the javadoc of `utilities/src/main/java/au/csiro/pathling/utilities/SystemDecimal.java`
      so it is the engine's type, not the annotation's, and records half-up arithmetic (FR-003).
- [x] T020 [US2] Apply the approved expectation changes (T002) for the `fhirpath` tests, including
      `AnnotationPlanBaselineTest`.
- [x] T021 [US2] Run `scripts/mvn-isolated.sh test -pl fhirpath -am` and confirm it passes with no
      conformance exclusion added.

**Checkpoint**: Every read path agrees. Arithmetic and literals are unchanged.

---

## Phase 5: User Story 3 - The canonical quantity agrees with the stored annotation (Priority: P2)

**Goal**: The canonical value is converted from the eight-place value (FR-008).

**Independent Test**: Quantities with more than six fractional digits canonicalise from the eight-place
half-up value, on annotated and unannotated data alike.

### Tests for User Story 3 ⚠️ write first, confirm failing before implementing

- [x] T022 [P] [US3] In
      `fhir-schema/src/test/java/au/csiro/pathling/schema/annotation/kinds/QuantityCanonicalKindTest.java`,
      assert `1.234567891 mg` canonicalises to value 123456789, scale 11, and a 31-integer-digit value
      to null code and value.
- [x] T023 [P] [US3] In
      `fhirpath/src/test/java/au/csiro/pathling/fhirpath/encoding/NumericQuantityCanonicalTest.java`,
      assert stored `1.234567891 mg` equals stored `0.00123456789 g` on annotated and unannotated data,
      and that a quantity built by `toQuantity()` from `'1.234567891 \'mg\''` has the same canonical
      value.
- [x] T024 [P] [US3] In `fhirpath/src/test/java/au/csiro/pathling/search/UcumQuantityRangeSearchTest.java`,
      assert a search for `1.234567891||mg` matches a stored `0.00123456789 g` and does not match a
      stored `0.001234568 g`.
    - Note (T023, T024): the examples in the task text contradicted FR-008, which rounds the value to
      eight fractional digits before it is canonicalised, so a stored `0.00123456789 g` is
      `0.00123457 g` and cannot equal `1.234567891 mg`. The tests use `1.0000001 g` against
      `1000.0001 mg` instead, and, for the search, metres with the UCUM system; US3 acceptance
      scenarios 3 and 4 were corrected to these cases. The `toQuantity()` half is covered in
      `AnnotatedTypesParityTest` (`storedCanonicalCases`, and `parsedCanonicalCases`, which asserts
      that a quantity parsed from text with seven or more fractional digits, such as
      `'1.234567891 \'mg\''.toQuantity()`, is canonicalised as a literal of the same text is).

### Implementation for User Story 3

- [x] T025 [US3] In
      `fhir-schema/src/main/java/au/csiro/pathling/schema/annotation/kinds/QuantityCanonicalKind.java`,
      make `canonicalise` take `DecimalNumericKind.annotationValue`, and update its javadoc.
- [x] T026 [US3] In `fhirpath/src/main/java/au/csiro/pathling/fhirpath/encoding/QuantityEncoding.java`,
      make `canonicalOf` take `DecimalNumericKind.annotationValue`, and update its javadoc.
- [x] T027 [US3] In `fhirpath/src/main/java/au/csiro/pathling/search/filter/QuantityMatcher.java`,
      make `buildUcumMatch` canonicalise the search value from `DecimalNumericKind.annotationValue` in
      place of `NumericMatchingSupport.systemValue`, and update its comment (research R7).
- [x] T028 [US3] Apply the approved expectation changes (T002) for the canonical tests, and run
      `scripts/mvn-isolated.sh test -pl fhir-schema,fhirpath -am`.

**Checkpoint**: Canonical and numeric annotations come from the same value.

---

## Phase 6: User Story 4 - The change is documented (Priority: P3)

**Goal**: Users can find the new annotation, the divergence and the changed results (FR-009 to
FR-011, FR-013).

**Independent Test**: The grep in step 5 of `quickstart.md` finds no line giving `(38,6)` as the
annotation's type, and each document names the divergence.

- [x] T029 [P] [US4] Fold `contracts/numeric-annotation.md` into the decimal section of
      `specs/001-parquet-on-fhir/contracts/storage-layout.md`: type, half-up rounding as a divergence
      linking aehrc/parquet-on-fhir#17, range, and reading other types as unsupported (FR-009, FR-013).
- [x] T030 [P] [US4] Update `specs/001-parquet-on-fhir/contracts/engine-semantics.md` and
      `specs/001-parquet-on-fhir/data-model.md` with the decoding rule through eight places and the
      30-digit range.
- [x] T031 [P] [US4] Amend FR-002, FR-035 (half-up arithmetic stated) and FR-059 of
      `specs/001-parquet-on-fhir/spec.md`, and any `(38,6)` annotation entry in `SPEC_CLARIFICATIONS.md`.
- [x] T032 [P] [US4] Update `site/docs/libraries/io/schema.md` and
      `docs/adr/0003-annotations-are-optional.md`.
- [x] T033 [P] [US4] Record the release-notes items in
      `specs/001-parquet-on-fhir/contracts/library-api.md` (annotation type and rounding, decoding
      through eight places and its double-rounding change, 31- and 32-digit stored decimals now empty)
      and add a line for them to `specs/001-parquet-on-fhir/issues/28-completion-checklist.md` (FR-011).

**Checkpoint**: Documentation complete.

---

## Phase 7: Polish & Cross-Cutting Concerns

- [x] T034 Run `scripts/mvn-isolated.sh install -pl library-runtime -am` and confirm the full core
      build passes, with no conformance exclusion added and no `Excluded test passed` failure (SC-004).
- [x] T035 Run the Python and R tests through `scripts/mvn-isolated.sh install -pl lib/python,lib/R -am`
      and confirm they pass.
- [x] T036 Walk through `quickstart.md` and confirm every step.

---

## Dependencies & Execution Order

- **Setup (T001, T002)**: first. T002 gates every task that changes an existing expectation (T008,
  T020, T028). New tests may be written before it.
- **Foundational (T003)**: after Setup; blocks every story's tests in `KIND_TEST`.
- **US1 (T004 to T009)**: after T003.
- **US2 (T010 to T021)**: after US1, because `decode` and `decodeValue` build on `annotate` and
  `annotationValue` (T007).
- **US3 (T022 to T028)**: after T007 only; it can run beside US2, except that T026 and T018 edit the
  same file and run one after the other.
- **US4 (T029 to T033)**: after the behaviour is settled (US1 to US3); the documents are independent
  of each other.
- **Polish (T034 to T036)**: last.

Within each story: tests written and failing, then implementation, then the approved expectation
updates, then the module build.

## Implementation Strategy

MVP is US1: compliant tables. US2 completes the correctness guarantee and should ship with it, since
both are P1. US3 and US4 follow, and the release is not complete until US4 is done.

## Requirement coverage

| Requirement | Tasks                              |
| ----------- | ---------------------------------- |
| FR-001      | T005, T006, T007, T008             |
| FR-002      | T003, T004, T005, T007             |
| FR-003      | T010, T013, T016, T018, T019, T021 |
| FR-004      | T010, T012, T014, T016, T017       |
| FR-005      | T010, T011, T016                   |
| FR-006      | T011, T012                         |
| FR-007      | T015, T018                         |
| FR-008      | T022, T023, T024, T025, T026, T027 |
| FR-009      | T010, T029, T032                   |
| FR-010      | T029, T030, T031, T032             |
| FR-011      | T033                               |
| FR-012      | T001, T002, T008, T020, T028       |
| FR-013      | T029, T032                         |
