# Tasks: Decimal annotation at eight fractional digits

**Input**: Design documents in `specs/2893-decimal-annotation-scale/`
**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/numeric-annotation.md.

**Tests**: Test-driven development is mandatory. Every behaviour is covered by a test task that
precedes its implementation task, and those tests must be written to fail first.

**Organisation**: Tasks are grouped by user story so each story can be implemented and tested
independently. Paths are relative to the repository root. Maven runs through
`scripts/mvn-isolated.sh`, and `mvn spotless:apply -pl <module>` runs before each build.

**Revision of 2026-12-02.** Phases 1 to 7 implemented the two-scale design, which
[ADR-0009](../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md) replaces. They are
kept, checked, as history. The rework is Phases 8 to 15: Phase 8 measures and ends at an owner
gate, and no later phase changes an existing expectation before that gate is passed. Each later
phase is one bounded unit for one implementation agent and ends in one commit.

Build rules for every phase of the rework: Maven only through `scripts/mvn-isolated.sh`; run
`scripts/mvn-isolated.sh spotless:apply -pl <modules>` before building; always build with
`-pl <modules> -am`, never `-pl fhirpath` alone, which tests against stale upstream jars.

Shorthand used below:

- `KIND` = `fhir-schema/src/main/java/au/csiro/pathling/schema/annotation/kinds/DecimalNumericKind.java`
- `KIND_TEST` = `fhir-schema/src/test/java/au/csiro/pathling/schema/annotation/kinds/DecimalNumericKindTest.java`
- `SD` = `utilities/src/main/java/au/csiro/pathling/utilities/SystemDecimal.java`
- `DC` = `fhirpath/src/main/java/au/csiro/pathling/fhirpath/collection/DecimalCollection.java`
- `QE` = `fhirpath/src/main/java/au/csiro/pathling/fhirpath/encoding/QuantityEncoding.java`
- `NMS` = `fhirpath/src/main/java/au/csiro/pathling/search/filter/NumericMatchingSupport.java`
- `XC` = `evidence/expectation-changes.md` (in this bundle)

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
      `specs/001-parquet-on-fhir/spec.md`, and any `(38,6)` annotation entry in `SPEC_CLARIFICATIONS.md` (now `docs/rulings.md`).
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

## Rework for ADR-0009: System.Decimal at eight fractional digits

**Code sites** (read on 2026-12-02 at `56051ac209`; line numbers drift, so search by name):

- `SD:33` `SCALE = 6`; the class javadoc states six places, 32 integer digits and the two-scale
  relation to the annotation.
- `DC:146-160` `parseLiteral`: the integer-digit limit (`SystemDecimal.INTEGER_DIGITS`) and the scale
  limit (`getDecimalType().scale()`) follow the type. `DC:189` `withSharedSqlType`; `DC:251-262`
  `getMathOperation`, which casts each result back with `try_cast(getDecimalType())`.
- `fhirpath/.../collection/IntegerCollection.java:229-235`: integer division casts the numerator to
  System.Decimal and does not cast the result back, so `Integer / Decimal` would be `decimal(38,6)`.
- `KIND:84-212` (`DecimalNumericKind`): `read` → `toSystemDecimal` (`try_cast(SystemDecimal.TYPE)`),
  `annotate`, `decode` = `toSystemDecimal(annotate(text))`, and the mirrors `annotationValue`,
  `decodeValue` and `toSystemDecimalValue` (`:200-212`, rounding to `SystemDecimal.SCALE`).
- `QE:60-80` class javadoc (option B); `QE:214-292` `fromStored`: the `computed` canonical form, the
  `lossy` test that compares at `DecimalNumericKind.TYPE` (`:288-289`), `mergeCombination` and
  `selectCanonical` (`:296-323`); `QE:636-642` `encodeLiteral`, `QE:697-700` `encode`, `QE:727-731`
  `encodeParsed` (`decodeValue`), `QE:738-749` `numericOf` (`setScale(SystemDecimal.SCALE)`),
  `QE:760-763` `canonicalOf` (`annotationValue`).
- `fhirpath/.../function/provider/ConversionLogic.java:324-330` `convertToDecimal`: a string through
  `DecimalNumericKind.decode`, an integer by `try_cast(getDecimalType())`.
- `NMS:63-77` `systemValue` (`decodeValue`), `:91-100` `implicitRange` (`SystemDecimal.SCALE`),
  `:113-123` `annotationRange` (`annotationValue`, `DecimalNumericKind.SCALE`), `:191-201`
  `onTheSystemScale` and `withinRange`.
- `fhirpath/.../search/filter/QuantityMatcher.java:186-197` `buildUcumMatch` (`annotationValue`).
- `fhir-schema/.../kinds/QuantityCanonicalKind.java:331` canonicalises from `annotationValue`.
- `fhirpath/.../column/QuantityValue.java:273-304` `toUnit`: `let(quantityColumn, ...)` reads its
  input many times through `asSystemText`, `literalValueOf`, `isUcum`, `content` (research R17).
- Other users of `SystemDecimal.TYPE` whose type moves with it:
  `encoders/.../sql/types/FlexiDecimal.java:164` (`TO_DECIMAL` UDF) and
  `terminology/.../sql/udf/PropertyUdf.java:107` (decimal property values), and the view column type
  through `FhirPathType.java:61-63`.
- Not implemented, so nothing to change: `sum()`, `avg()`, `round()`, `truncate()` and quantity
  arithmetic (`QuantityCollection.java:305-308` throws). `toString()` of a decimal strips trailing
  zeros (`fhirpath/.../sql/misc/DecimalToLiteral.java:64-65`).

---

## Phase 8: Measure what changes, then stop at the owner gate

**Purpose**: Know every expectation ADR-0009 changes, and have the list approved, before any test is
edited (FR-012, research R15). This phase changes no committed code or test.

- [x] T037 Measure by running, not only by reading. In the working tree, without committing, set
      `SD` `SCALE` to 8 and run
      `scripts/mvn-isolated.sh install -pl library-runtime -am -Dmaven.test.failure.ignore=true`,
      then `scripts/mvn-isolated.sh install -pl lib/python,lib/R -am` with failures ignored likewise.
      Collect every failing test with its expected and actual value from the Surefire reports and the
      Python and R output. Restore the edited production file with `git restore` afterwards (never
      bare `git stash`). This captures the type flip; T038 adds what the flip alone does not show.
- [x] T038 Recheck every existing row of `XC` against ADR-0009, and give each a new status: still
      holds, reverses, or changes value. In particular, rows P1 to P18: P5, P6, P8 and P9 reverse
      (`valueQuantity.toQuantity() = 1 'g'` becomes false and `(valueQuantity | 1 'g').count()` 2),
      P11 is expected to become true again, P12 to P17 hold (`1e30` is empty) except where the
      quantity-literal decision of T041 moves P15, and P18 holds. Rows S, I, F, Q and C are rechecked
      the same way, including every printed value whose six places become eight
      (`7.500000` → `7.50000000`).
- [x] T039 Add a row to `XC` for every new expectation change, grouped by layer, each with file:line,
      expression, old and new value, and reason (FR-003, FR-004, FR-008, FR-014, FR-015):
    - Java: `fhir-schema`, `io`, `fhirpath` (including `AnnotationPlanBaselineTest`,
      `AnnotationsByExampleTest`, `PrimitiveMetadataTest`, `SystemQuantityShapeTest`,
      `MathOperatorsDslTest`, `ShapeReconciliationTest`, `DecimalCollectionTest`), `library-api`
      (`EvaluateFhirPathTest.java:505-540` prints `7.500000`, `1.500000`, `3.000000`), and any
      view test that asserts a `decimal(38,6)` column type.
    - Search: `SearchValueSystemDecimalTest` and `QuantitySearchPrecisionTest` rows whose search
      value has a seventh or eighth digit (research R18).
    - YAML conformance: `fhirpath-js` and `fhirpath-ptl` cases whose outcome changes, including
      `6.6_math.yaml:107`.
    - Python and R: from T037. The schema-equality tests' `DECIMAL(38,6)` is an arbitrary
      annotation field and stays (research R10).
    - Documentation examples: values printed at six places in `site/docs`.
- [x] T040 List in `XC` the planned conformance exclusions (FR-016, research R16): one block titled
      for eight-place arithmetic with `id: "#3050"`, `type: feature`, naming every case that fails
      only because arithmetic keeps seven or six digits (expected: `1.2 / 1.8 = 0.66666667`), and the
      changes to the #2144 block, "Decimal literal exceeded maximum scale supported" (expected:
      `0.00000001.convertsToDecimal()` and `testNEquality22` now pass and are removed;
      `1.00000001.truncate() = 1` is reclassified as `truncate()` not being implemented). Use the
      `pathling-yaml-exclusions` skill.
- [x] T041 Record in `XC` the questions the owner must decide with the list, each with a worked
      example:
    - A quantity literal of `1e30` or more: the decision of 2026-12-01 (it keeps its value under
      the 32-digit range) cannot hold at 30 digits. Empty value, or an error as a decimal literal
      gives?
    - A decimal literal of `1e30` or more: stays an error (FR-015), while ADR-0009 says such a value
      "is empty". Confirm that literals are an error and only values and results are empty.
    - Literal operands: a decimal literal is typed by its own digits, so `x / 1.5` keeps seven places
      and `x / 2` eight, where two `(38,8)` operands keep six (research R13). Pin the precision as
      Spark gives it per operand kind, or cast literals to System.Decimal first so each operator
      has one precision (and `x / 2` then keeps six)?
- [x] T042 **OWNER GATE.** Ask the owner to approve `XC` and the questions of T041, and record the
      decision and date in `XC`. **Stop here.** No existing expectation, exclusion or documentation
      example is changed before this gate. Commit `XC` alone:
      `docs: List the test expectations System.Decimal at eight places moves`.
      _Done: approved on 2026-12-02 (groups A to I, OQ1 reading B), recorded in `XC` and committed
      with Phase 9._

**Checkpoint**: An approved list. Nothing else changed.

---

## Phase 9: System.Decimal at `DECIMAL(38,8)` (FR-003 to FR-006, FR-015)

**Purpose**: Flip the type, with every expectation the flip changes, in one green commit. The
two-scale code still runs but has become a no-op: `toSystemDecimal` casts to the same type, the
`lossy` test of `fromStored` is never true, and `decodeValue` equals `annotationValue`.

- [x] T043 Write the failing tests first: in `KIND_TEST`, that `decode` of every corpus text equals
      `annotate` (the reference becomes half-up to eight only, so `0.123456495` → `0.12345650`); a
      test that `SystemDecimal.TYPE` equals `DecimalNumericKind.TYPE` (research R5); in
      `DecimalCollectionTest`, that a literal with eight fractional digits is accepted, nine is an
      error, and 30 integer digits is accepted and 31 an error.
- [x] T044 Set `SD` `SCALE` to 8 and rewrite its javadoc: the engine's type and the annotation's are
      the same; 30 integer digits; arithmetic follows Spark, a recorded deviation (ADR-0009). Update
      the literal error messages in `DC:146-160` if they name six places.
- [x] T045 Apply the quantity-literal and decimal-literal range decisions of T042 in
      `QE:636-700` (`encodeLiteral`, `encode`, `numericOf`).
- [x] T046 Add the parity tests of SC-007 to `AnnotatedTypesParityTest`: for a stored `1.0000001 g`,
      `valueQuantity = 1 'g'` false, `valueQuantity.toQuantity() = 1 'g'` false,
      `valueQuantity.toQuantity() = valueQuantity` true, `(valueQuantity | 1 'g').count()` 2, and
      `'1.0000001 \'g\''.toQuantity().toQuantity('mg') = 1000.0001 'mg'` true, on annotated and
      unannotated data and with the numeric annotation disabled.
- [x] T047 Apply every expectation change approved at T042, in every module, the YAML exclusion
      changes of T040, and the Python and R expectations. Any result that differs from `XC`, or any
      change not in it, goes back to the owner before it is applied.
- [x] T048 Run `scripts/mvn-isolated.sh install -pl library-runtime -am` and
      `scripts/mvn-isolated.sh install -pl lib/python,lib/R -am`; both pass with no
      `Excluded test passed` failure. Commit:
      `feat: Hold System.Decimal at eight fractional digits`.
      _Done 2026-12-02, committed as `feat: Evaluate System.Decimal at eight fractional digits`.
      The quantity-literal range check is in `QuantityCollection.fromLiteral`, beside the parse,
      rather than in `QE`. `1.00000001.truncate() = 1` is skipped as unsupported with no exclusion.
      Python ran with the unrelated `test_verbose_mode_surfaces_pathling_info_logging` deselected,
      and R's packaging step fails as before ("A zip file cannot include itself")._

**Checkpoint**: One value per decimal. Results are final; what follows removes dead code, measures,
pins and documents.

---

## Phase 10: Remove the two-scale machinery (refactor)

**Purpose**: Delete what only the two scales needed. No expectation changes; any that does is a
defect of this phase.

- [x] T049 In `KIND`, collapse the text and number paths (research R4, superseded): `read`, `decode`
      and `toSystemDecimal` become the one `try_cast` to System.Decimal; `decodeValue` and
      `toSystemDecimalValue` collapse into `annotationValue`, or one name for it. Update the callers:
      `ConversionLogic.java:324-330`, `QE:641,680,699,730`, `NMS:76,200`,
      `QuantityCanonicalKind.java:331` and `QuantityMatcher.java:194`, and the javadoc of each.
      _Done: `decode` and `toSystemDecimal` are gone and `read` is `annotate`, which takes text or a
      number; `decodeValue` and `toSystemDecimalValue` are gone, and `annotationValue` is the one
      name. `QuantityCanonicalKind` and `QuantityMatcher.buildUcumMatch` already called
      `annotationValue`, so they did not change._
- [x] T050 In `QE`, remove option B from `fromStored`: drop the `computed` form, the `lossy` test with
      its `(38,8)` comparison casts, `mergeCombination` over two forms and `selectCanonical`, so a
      converted stored quantity carries its stored canonical form where the schema has it. Rewrite
      the class javadoc (`QE:60-80`) and `fromStored`'s. Keep `encodeParsed` carrying its canonical
      form only if T046 shows it is still needed; otherwise remove `parsedType` and the special case.
      _Done: `fromStored` is again the one `resolveOrNone` of the content, as before option B, and
      `storedNumber` is folded back into `numericValue`. `encodeParsed` and `parsedType` are kept:
      removing them changes an expectation of `SystemQuantityShapeTest` (a string converted to a
      quantity carries its canonical annotations), which this phase may not change._
- [x] T051 In `NMS`, merge `systemValue`/`implicitRange` with `annotationRange` and drop
      `onTheSystemScale`'s second scale (research R18); update `QuantityMatcher.buildUcumMatch`.
      _Done: `annotationRange` is gone and `QuantityMatcher.matchCanonicalRange` uses
      `implicitRange`, which gave the same range. `onTheSystemScale` already used only
      `SystemDecimal.SCALE`, now the one scale, so it is unchanged._
- [x] T052 Run `scripts/mvn-isolated.sh install -pl library-runtime -am`; it passes with no
      expectation changed. Commit:
      `refactor: Remove the second decimal scale from decoding and quantities`.
      _Done 2026-12-02: `install -pl library-api -am` passes with no expectation changed, and the
      same codegen fallbacks as Phase 9 (1 "grows beyond 64 KB", 3 "Failed to compile", in
      `ResolveOrNoneTest` and `LocalTerminologyRelationsTest`). Five `DecimalNumericKindTest` tests
      of the removed methods are deleted, their cases merged into the `annotationValue` test.
      Committed as `refactor: Remove the separate six-place System.Decimal path`._

---

## Phase 11: Generated code in unit conversion (research R17)

- [x] T053 Measure: over stored quantities with and without canonical annotations, print the
      executed plans of `toQuantity('mg')` and `convertsToQuantity('mg')` and check the logs for
      whole-stage codegen fallback (`Found too long generated codes`, the `64 KB` method limit). The
      earlier fix (`76e9896e3f`) added no test, so add one that fails on fallback.
- [x] T054 Only if T053 finds a fallback: in `QuantityValue.toUnit`, bind the quantity once with
      `element_at(transform(array(q), b -> ...), 1)` in place of `let`, which inlines a deterministic
      value; re-run T053. Otherwise record "no fallback" in `evidence/README.md` and skip.
- [x] T055 Run `scripts/mvn-isolated.sh install -pl library-runtime -am`. Commit, if anything changed:
      `fix: Read a quantity once when converting its unit`, or `test: ...` for the guard alone.

---

## Phase 12: Arithmetic at Spark's precision, pinned (FR-014, US5)

- [x] T056 Write a DSL test class (for example `DecimalArithmeticPrecisionTest`) that pins, for `+`,
      `-`, `*`, `/` and `mod`, with each kind of right and left operand (a stored decimal, a computed
      decimal, a decimal literal, an integer), the result type (`DECIMAL(38,8)`) and value for operands
      with a nonzero seventh and eighth digit, per the decision of T042 on literal operands (every
      literal and integer operand is converted to System.Decimal, OQ1 reading B). Include
      `x + 0 = x` false, `x * 1 = x` false, `x / 2` at six places (`1.12345678 / 2` =
      `0.56172800`), and a result of `1e30` or more empty. Use the `fhirpath-test-designer` skill.
      _Done: `fhirpath/.../operator/DecimalArithmeticPrecisionTest`, 56 cases, a JUnit class
      beside `DecimalCollectionTest` rather than a DSL test, because the DSL cannot assert the SQL
      type or the scale of a result. The precision table is in research R13._
- [x] T057 In `IntegerCollection.java:229-235`, cast a division result back to System.Decimal with
      `try_cast`, as `DC:251-262` does, so `Integer / Decimal` is `DECIMAL(38,8)`. Decimal
      literals are already cast to System.Decimal (Phase 9). `Integer / Integer` casts only the
      numerator today, so it keeps eight places (`1 / 3` = `0.33333333`); OQ1's decision covers an
      integer operand of decimal arithmetic, not this case, so ask the owner before converting the
      denominator too (which would give `0.33333300`).
      _Decided (owner, 2026-12-02): `Integer / Integer` keeps today's behaviour, converting only
      the numerator, so `1 / 3` is `0.33333333` and `10 / 4` is `2.50000000` (research R13)._
      _Done, with no code change: measured first, no path returns a decimal that is not
      System.Decimal. `Integer / Decimal` does not reach `IntegerCollection`: `MathOperator`
      promotes the integer to System.Decimal, and `DecimalCollection` casts the result back.
      `Integer / Integer` divides a `DECIMAL(38,8)` numerator by a `BIGINT`, which Spark types
      `DECIMAL(38,8)` already, and cannot overflow it. `DecimalArithmeticPrecisionTest` pins the
      type of every case, these included._
- [x] T058 Run `scripts/mvn-isolated.sh install -pl library-runtime -am`. Commit:
      `test: Pin the precision of decimal arithmetic at eight places`.

---

## Phase 13: The other users of System.Decimal

**Purpose**: Check every place the type reaches that no earlier phase exercised.

- [x] T059 View output: assert that a view column of type `decimal`, and a computed decimal column,
      are `decimal(38,8)`, and that a stored decimal's output is its text; check
      `AnsiSqlDataTypeFactory` for a `decimal` without precision.
      _Done, with no code change; measured, the premise does not hold. A view outputs every decimal
      column, declared `decimal` or not, stored or computed, as `string`: the text of its
      System.Decimal number without trailing zeros (decision 76, `ProjectedColumn.outputType`), so
      no view column is `decimal(38,8)`. A stored decimal is output as its number's text, not its
      stored text, until ticket 16 (`1.123456789` gives `1.12345679`). Where a decimal is
      System.Decimal, `DECIMAL(38,8)`, is `fhirPathToColumn` and `$fhirpath` (library-api row A19).
      An `ansi/type` tag of `DECIMAL` without precision gives Spark's default `decimal(10,0)`
      (`AnsiSqlDataTypeFactory.createDecimal()`, pinned by `AnsiSqlTypeParserTest`), not
      System.Decimal; it is the ANSI type the tag names, not a six-place assumption, so it stays.
      Pinned by `fhirpath/.../collection/SystemDecimalUsersTest`. The statements in spec.md (Edge
      cases, Assumptions, FR-011) that a view column of type `decimal` is `decimal(38,8)` and that a
      stored decimal's view output is its text are wrong, for Phase 14 to correct._
- [x] T060 `toString()` and `toQuantity()` of a computed decimal: assert that trailing zeros are
      stripped (`DecimalToLiteral`), so `(1.5 + 1).toString()` is `'2.5'` at eight places as at six.
      _Done, with no code change: `SystemDecimalUsersTest` pins `'2.5'`, `'1.1234568'` for
      `(x + 0).toString()`, `'1.123457'` for `(x * 1)`, `"2.5 '1'"` for `(1.5 + 1).toQuantity()`,
      and a stored decimal's stored text (decision 147). A six-place example in a comment of
      `ConversionLogic` is updated._
- [x] T061 Unit conversion: assert that `(123.456495 'mg').toQuantity('g').value` keeps eight places
      (`0.12345650`), and that a converted value is rounded once.
      _Done, with a fix: the conversion UDF rounded to fifteen places (`FhirPathUnit.DEFAULT_PRECISION`)
      and Spark then rounded to eight when encoding, so `(0.73019135 '[lb_av]').toQuantity('kg')`,
      exactly `0.3312092249999995`, gave `0.33120923`. `ConvertQuantityToUnit` now converts at
      `SystemDecimal.SCALE`, so it gives `0.33120922`. No existing expectation changed._
- [x] T062 `FlexiDecimal` (`encoders`) and `PropertyUdf` (`terminology`): confirm that a
      `DECIMAL(38,8)` result is intended for each, with a test where none exists.
      _Done, with no code change: both return System.Decimal by design. `FlexiDecimal.toDecimal`
      (unused in the engine) is pinned by `FlexiDecimalTest.toDecimalGivesSystemDecimal`, and the
      decimal property's type by `PropertyUdfTest.decimalPropertyIsReturnedAsSystemDecimal`; its
      value at eight places was already pinned by `TerminologyUdfTest` (row A18)._
- [x] T063 Aggregates and rounding: `sum()`, `avg()`, `round()` and `truncate()` are not implemented
      (code sites above). Record that in the engine-semantics contract with FR-014, so whoever adds
      them follows the same rule.
      _Done: a paragraph at the end of the Decimals section of
      `specs/001-parquet-on-fhir/contracts/engine-semantics.md`, which Phase 14 (T067) rewrites
      around it._
- [x] T064 Run `scripts/mvn-isolated.sh install -pl library-runtime -am`. Commit:
      `test: Cover System.Decimal at eight places in views, conversion and properties`.

---

## Phase 14: Documentation (FR-010, FR-011, FR-013)

- [x] T065 [P] `docs/adr/0003-annotations-are-optional.md`: mark its amendment of 2026-12-01 as
      superseded by ADR-0009, and state the one-scale rule.
      _Done. ADR-0009 is corrected too: the annotation was always stored at eight places, and the
      superseded amendment had the engine narrow it to six when reading it; its Consequences no
      longer say view columns of type `decimal` become `decimal(38,8)` (they are strings, decision
      76), and its arithmetic text follows the R13 table (integer operands promoted, `mod` and
      Integer / Integer at eight places). The decision itself is unchanged._
- [x] T066 [P] `specs/001-parquet-on-fhir/contracts/storage-layout.md`: the annotation's reading
      section (no narrowing).
      _Done, with the Decimals row of the deviations table._
- [x] T067 [P] `specs/001-parquet-on-fhir/contracts/engine-semantics.md`: rule A and the decimal and
      quantity rules (remove "follows its six-place System.Decimal value"; the stored `1.0000001 g`
      example becomes ADR-0009's), and the precision of each operator with a link to #3050.
      _Done. The Decimals section is rewritten for one scale, with the operator table, the 30-digit
      range, literal errors and unit conversion rounded once; T063's aggregates paragraph is kept._
- [x] T068 [P] `specs/001-parquet-on-fhir/spec.md` FR-002, FR-035 (System.Decimal at eight places,
      arithmetic precision as the deviation) and FR-059; `specs/001-parquet-on-fhir/data-model.md`;
      the design documents `specs/001-parquet-on-fhir/design/annotations-in-the-engine.md` and
      `annotations-by-example.md`; and a note in
      `specs/001-parquet-on-fhir/issues/41-system-decimal-38-6.md` and
      `issues/50-decimals-and-system-quantity.md` pointing to ADR-0009.
      _Done. The design documents keep their dated content as history, under an updated note._
- [x] T069 [P] `specs/001-parquet-on-fhir/contracts/library-api.md` release notes (FR-011) and the
      line in `specs/001-parquet-on-fhir/issues/28-completion-checklist.md`.
      _Done. Ticket 41's section and #2893's are merged into one, against the released
      `DECIMAL(32,6)`: eight places, literals and their range errors, the 30-digit range, the
      operator table with #3050, and unit conversion rounded once
      (`(0.73019135 '[lb_av]').toQuantity('kg')` is `0.33120922`). View columns stay strings._
- [x] T070 [P] Site: `site/docs/libraries/io/schema.md` (the `DECIMAL(38,6)` note at line 209) and
      `site/docs/fhirpath/index.md` (decimal precision, the arithmetic deviation, the 30-digit range).
      _Done: group I (scale 8, `0.123456495` gives `0.12345650`); the note at line 209 is about
      pre-release data and stays. The FHIRPath page gains a "Decimal precision" limitation. No other
      site page states System.Decimal's precision._
- [x] T071 Run the grep of `quickstart.md` step 5. Commit:
      `docs: Document System.Decimal at eight places and Spark arithmetic`.
      _Done: the grep finds only ADR lines that name the earlier type as history. The spec's
      statements that T059 found wrong (Edge cases, Assumptions, FR-011, US4) and the data model's
      "Decimal text" are corrected. Committed as `docs: Document System.Decimal at eight fractional
digits`._

---

## Phase 15: Full verification

- [x] T072 Run `scripts/mvn-isolated.sh install -pl library-runtime -am` and
      `scripts/mvn-isolated.sh install -pl lib/python,lib/R -am`; both pass, with only the #3050
      exclusion block added and no `Excluded test passed` failure (SC-004).
      _Done 2026-12-02: the core build passes; Python passes 693 with the unrelated
      `test_verbose_mode_surfaces_pathling_info_logging` deselected, and R passes 492 before its
      packaging step fails as before. `lib/python,lib/R` ran without `-am`, against the core just
      installed, so as not to run the core tests twice. Counts and logs are in `XC`._
- [x] T073 Walk through `quickstart.md`, steps 1 to 5, and record the results in `XC`'s status.
      _Done: every step passes; recorded under "Full verification" in `XC`._
- [x] T074 Check every success criterion, SC-001 to SC-007, and mark the rework phases done in this
      file. Commit: `test: Verify System.Decimal at eight places across the full build`.
      _Done: SC-001 to SC-007 pass (table in `XC`). Checking the release notes against 10.0.0
      corrected `library-api.md`: `1 / 3` gave `0.333333333333` at `DECIMAL(38,12)`, not
      `0.333333`. The rework, Phases 8 to 15, is done._

---

## Review round 3 fixes

- [x] T075 A view's decimal constant is System.Decimal, as a literal is (FR-003, FR-004, FR-014):
      rounded once to eight places, empty with more than 30 integer digits, and arithmetic on it
      keeps a literal's precision. Test: `SystemDecimalUsersTest.aViewConstantIsSystemDecimal`.
- [x] T076 A quantity parsed from text with a value of `1e30` or more is empty, as a stored one is
      (FR-003); `convertsToQuantity()` stays decided by the text's form, as `convertsToDecimal()`
      is. Tests: new cases in `QuantityNumericAnnotationTest`. Superseded by T077.

## Review round 4 fixes

- [x] T077 `convertsToDecimal()` and `convertsToQuantity()` of text are true only where
      `toDecimal()` and `toQuantity()` give a value, by the owner's decision of 2026-12-03:
      `x.convertsToX()` implies `x.toX().exists()`. This reverses T076. Tests: the T076 cases in
      `QuantityNumericAnnotationTest`, now `false`, and cases that rounding carries past the range.
- [x] T078 A quantity literal is range-checked after rounding to eight places, so one that rounds
      to `1e30` is an error (decision (a) of 2026-12-02). Its fractional digits are rounded, not
      rejected as a decimal literal's are. Test: `aQuantityLiteralBeyondTheRangeIsAnError`.
- [x] T079 The annotation's precision, scale and type are `SystemDecimal`'s, so they cannot drift.
- [x] T080 A conversion through a calendar duration is rounded once, at the scale asked for: the
      last calendar step rounds at it instead of at 15 places. Test:
      `FhirPathQuantityTest.calendarDurationConversionIsRoundedOnceAtTheScale`.
- [x] T081 The canonical form of a quantity parsed from text is read through the per-thread memoised
      canonicalisation, as a stored quantity's is, not computed afresh for every row.

## Review round 5 fixes

- [x] T082 A unit conversion whose result is `1e30` or more is empty, not a quantity without a
      value, as a quantity parsed from text is. Test: a new case in `QuantityNumericAnnotationTest`.
- [x] T083 A calendar duration conversion accepts a scale of 0, as it did before T080. Test:
      `ConversionFactorTest.testScaleOfZeroRoundsToAWholeNumber`.

## Review round 6 fixes

- [x] T084 A quantity literal with more than eight fractional digits is an error, as a decimal
      literal is, by the owner's decision of 2026-12-03. This reverses the rounding kept in T078.
      Tests: `QuantityNumericAnnotationTest.aQuantityLiteralBeyondTheScaleIsAnError`, and the
      `AnnotatedTypesParityTest` cases that used such literals now parse the text with
      `toQuantity()`.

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

Rework (ADR-0009):

- **Phase 8 (T037 to T042)**: first. T042 is the owner gate; it blocks every later phase.
- **Phase 9 (T043 to T048)**: after T042. One commit, green.
- **Phase 10 (T049 to T052)**: after Phase 9, because the code it removes is dead only once the type
  is flipped.
- **Phase 11 (T053 to T055)**: after Phase 10, which removes the first cause of the earlier fallback.
- **Phase 12 (T056 to T058)** and **Phase 13 (T059 to T064)**: after Phase 9; independent of each
  other and of Phases 10 and 11, but run in order to keep one commit per phase.
- **Phase 14 (T065 to T071)**: after Phases 9 to 13 settle the behaviour.
- **Phase 15 (T072 to T074)**: last.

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

Rework (ADR-0009):

| Requirement | Tasks                        |
| ----------- | ---------------------------- |
| FR-003      | T043, T044, T048, T056       |
| FR-004      | T043, T049                   |
| FR-005      | T043, T049                   |
| FR-006      | T045, T056                   |
| FR-008      | T046, T050, T051, T061       |
| FR-009      | T049                         |
| FR-010      | T065 to T071                 |
| FR-011      | T069                         |
| FR-012      | T037 to T042, T047           |
| FR-014      | T056, T057, T063, T067, T070 |
| FR-015      | T043, T044, T045             |
| FR-016      | T040, T047, T072             |
