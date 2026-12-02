# Existing test expectations this feature changes

> **Revised design, 2026-12-02.** This list was built and approved for the two-scale design, which
> [ADR-0009](../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md) replaces with
> System.Decimal at `DECIMAL(38,8)`. Phase 8 of `tasks.md` (T037 to T042) rechecks every row below,
> adds the rows the new design changes, and returns the list to the owner. Until that gate, the
> approvals below apply only to what is already applied.

This is the list T001 asks for, and the owner approves it in T002. It names every existing test
expectation that moving the `__numeric` annotation to `DECIMAL(38,8)` changes, with its old value
and its new value.

**How it was built.** I read the tests of `fhir-schema`, `io`, `fhirpath` and `library-api`. I
searched them for the annotation's `(38,6)` type, for decimals with more than six fractional digits,
and for decimals with more than 30 integer digits. I also searched the YAML conformance cases and the
JSON fixtures. No test was run. The new values are derived from the spec, the plan and research R4
to R9.

The rules that produce the changes:

- **FR-001 and FR-002.** The stored annotation is `DECIMAL(38,8)`, rounded half-up. An engine form
  over annotated data carries the stored `__numeric` raw, so it shows `decimal(38,8)` and eight
  places.
- **FR-004 and FR-006.** A stored or decoded decimal with 31 or 32 integer digits has no value. So
  does a search value with that many integer digits.
- **R7 and FR-008.** The canonical value of a quantity is converted from the eight-place value, not
  from System.Decimal.
- **R9.** A decimal literal is unchanged. System.Decimal and System.Quantity keep `(38,6)`.

An entry marked **UNSURE** should be confirmed by running its class after the task that changes the
behaviour. Each such entry names that task.

## fhir-schema (applied by T008)

| #   | File:line                                                                                               | Old                                                                                    | New                                                                                                             | Reason                         |
| --- | ------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- | ------------------------------ |
| S1  | `fhir-schema/src/test/java/au/csiro/pathling/schema/annotation/kinds/DecimalNumericKindTest.java:34-38` | `compute(field, value)` is `value.try_cast(SystemDecimal.TYPE)`                        | `value.try_cast(DECIMAL(38,8))`                                                                                 | FR-001, FR-002, R4             |
| S2  | `DecimalNumericKindTest.java:41-45`                                                                     | `read(resolved)` is `decode(resolved)`, and `decode` is `try_cast(SystemDecimal.TYPE)` | `read(resolved)` is `resolved.try_cast(SystemDecimal.TYPE)`; `decode` is `try_cast(38,8)` then `try_cast(38,6)` | R4, FR-005 (applied with T016) |
| S3  | `DecimalNumericKindTest.java:~65` (`decodeValue` cases)                                                 | `"99999999999999999999999999999999.999999"` gives the same value                       | `null` (32 integer digits)                                                                                      | FR-004, FR-006, R6             |

The other `decodeValue` cases do not change: `1.0000001` → `1.000000`, `1.0000005` → `1.000001`,
`0.1234567` → `0.123457`, `1E-7` → `0.000000`, `0E+37` kept, `0E+38` null.

**UNSURE (S3, minor).** For a zero, the `(38,8)` boundary is assumed to stay at 38 integer digits,
so `0E+37` is kept. R6 says the probe confirms that `0e35` fits and `0e40` does not. `0e37` itself
was not probed. Confirm it with T003/T007.

**Status after T008 (2026-12-01).** S1 is applied and confirmed: `compute` is
`value.try_cast(DECIMAL(38,8))`, and the test passes. S2 and S3 are not applied in T008, because
they follow from the changes to `read`, `decode` and `decodeValue` in T016, which T007 leaves as
they are. Their tests pass unchanged after T008, and they are applied with T016. The UNSURE boundary
of S3 is confirmed for the annotation: Spark's cast to `DECIMAL(38,8)` keeps `0e37` and nulls
`0e38`, as `annotationValue` does.

**Status after T016 (2026-12-01).** S2 and S3 are applied and confirmed: `read(resolved)` is
`resolved.try_cast(SystemDecimal.TYPE)`, `decode` is `try_cast(38,8)` then `try_cast(38,6)`, and
`decodeValue("99999999999999999999999999999999.999999")` is `null`. `DecimalNumericKindTest` passes.

## io (applied by T008)

| #   | File:line                                                              | Old                                                                        | New                                           | Reason                                      |
| --- | ---------------------------------------------------------------------- | -------------------------------------------------------------------------- | --------------------------------------------- | ------------------------------------------- |
| I1  | `io/src/test/java/au/csiro/pathling/io/DefinedSchemaLogicTest.java:72` | `_value: STRUCT<__numeric: DECIMAL(38,6)>` (the expected annotated schema) | `DECIMAL(38,8)`                               | FR-001                                      |
| I2  | `DefinedSchemaLogicTest.java:200`                                      | `_value:struct<__numeric:decimal(38,6)>` (expected `catalogString`)        | `decimal(38,8)`                               | FR-001                                      |
| I3  | `io/src/test/java/au/csiro/pathling/io/DecimalTransformTest.java:112`  | annotation type is `SystemDecimal.TYPE`                                    | `DECIMAL(38,8)` (the annotation type of T007) | FR-001                                      |
| I4  | `DecimalTransformTest.java:125`                                        | `12345678901234567890.000000`                                              | `12345678901234567890.00000000`               | FR-001 (`BigDecimal.equals` compares scale) |
| I5  | `DecimalTransformTest.java:144`                                        | `0.123457`                                                                 | `0.12345670`                                  | FR-002                                      |
| I6  | `DecimalTransformTest.java:145`                                        | `-2.250000`                                                                | `-2.25000000`                                 | FR-001                                      |
| I7  | `DecimalTransformTest.java:160`                                        | `0.250000`                                                                 | `0.25000000`                                  | FR-001                                      |
| I8  | `DecimalTransformTest.java:161`                                        | `0.750000`                                                                 | `0.75000000`                                  | FR-001                                      |
| I9  | `DecimalTransformTest.java:173`                                        | `1.500000`                                                                 | `1.50000000`                                  | FR-001                                      |
| I10 | `io/src/test/java/au/csiro/pathling/io/DefinedSchemaReadTest.java:245` | defined schema declares `__numeric: DECIMAL(38,6)`                         | `DECIMAL(38,8)`                               | FR-001, US1 scenario 5                      |

Notes on the io entries:

- The comment above I5, at `DecimalTransformTest.java:135`, says "rounded to six, as decoding
  rounds it". It needs rewording to eight places. The helper's Javadoc at line 108 needs the same.
- **UNSURE (I10).** This is an input fixture, not an asserted value. That test turns the numeric
  annotation off, so it may pass with `(38,6)` left in place. The change is proposed so that the
  fixture states the new layout.
- `DecimalTransformTest.java:182-186` (33 integer digits → null) is unchanged.

**Status after T008 (2026-12-01).** I1 to I10 are applied and confirmed by running
`DefinedSchemaLogicTest`, `DecimalTransformTest` and `DefinedSchemaReadTest`, with the comment and
the helper's Javadoc reworded to eight places. I1 and I10 are input fixtures and pass with either type; I10's test was
run with `(38,6)` before the change and passed, as the note above expected. The actual values
matched this document in every entry, and no unlisted expectation needed changing.

## fhirpath, engine and plan level (applied by T020)

| #   | File:line                                                                                            | Old                                                                   | New                                                                        | Reason                                                                    |
| --- | ---------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- | -------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| F1  | `fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/AnnotationsByExampleTest.java:195-196` | `struct<value:string,__numeric:decimal(38,6)>`, `[72.50,72.500000]`   | `decimal(38,8)`, `[72.50,72.50000000]`                                     | FR-001 (an engine form over annotated data carries the stored annotation) |
| F2  | `AnnotationsByExampleTest.java:227,230`                                                              | `_value:struct<__numeric:decimal(38,6)>`, `[72.500000]`               | `decimal(38,8)`, `[72.50000000]`                                           | FR-001                                                                    |
| F3  | `fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/PrimitiveMetadataTest.java:457-458`    | `__numeric:decimal(38,6)`, `72.500000`                                | `decimal(38,8)`, `72.50000000`                                             | FR-001                                                                    |
| F4  | `fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/DecimalCollectionTest.java:362`        | `r1=1000000000000000000000000000000.000000` (1e30, 31 integer digits) | `r1=null`                                                                  | FR-006                                                                    |
| F5  | `DecimalCollectionTest.java:398`                                                                     | plan regex `as decimal\(38,6\)`                                       | `as decimal\(38,8\)`                                                       | FR-001, R4                                                                |
| F6  | `DecimalCollectionTest.java:404`                                                                     | `_<element>:struct<__numeric:decimal(38,6)>`                          | `decimal(38,8)`                                                            | FR-001                                                                    |
| F7  | `DecimalCollectionTest.java:412`                                                                     | `.doesNotContain("try_cast(try_cast(")`                               | revise: decoding text is now a nested `try_cast` (38,8) → (38,6) by design | R4, FR-005                                                                |
| F8  | `fhirpath/src/test/java/au/csiro/pathling/fhirpath/QuantityNumericAnnotationTest.java:239`           | plan regex `value(#\d+)? as decimal\(38,6\)`                          | `as decimal\(38,8\)`                                                       | FR-001, R4                                                                |

Notes on these entries:

- **UNSURE (F1 to F3).** `Row.toString` is expected to print the `(38,8)` value as `72.50000000`.
  Confirm this by running the classes after T016.
- **UNSURE (F5, F7, F8).** The exact plan text is unknown until T016 lands. F7 might become an
  assertion that the nesting is exactly two deep, or be dropped. Settle it from the plan printed
  after T016.
- The other `decimal(38,6)` occurrences in `AnnotationsByExampleTest` (lines 270, 277, 285, 291,
  313, 325, 387) and in `PrimitiveMetadataTest` (lines 513 and 518) are System.Decimal or
  System.Quantity values. They are unchanged (FR-007, R9).

**Status after T020 (2026-12-01).** F1 to F8 are applied and confirmed by running the classes. The
actual values match this document: F1 to F3 print `decimal(38,8)` and `72.50000000`; F4 gives
`r1=null`; F5 and F8 find `value#N as decimal(38,8)` in the plan of unannotated data. F7 is revised
to `.doesNotContain("try_cast(try_cast(try_cast(")`, because the plan decodes text as
`try_cast(try_cast(value as decimal(38,8)) as decimal(38,6))`, two deep and no deeper. The suggested
change to `WIDER` is applied: `DecimalCollectionTest` stores the annotation at `(38,10)` and at a
legacy `(38,6)`, and both decode to System.Decimal.

**Suggested change that is not a value change (owner decision).** `DecimalCollectionTest.java:88`
sets `WIDER = DECIMAL(38,8)`, which is about to become the native annotation type. That leaves
`anAnnotationStoredAtAnotherTypeIsDecodedToSystemDecimal` testing nothing (FR-009). I propose moving
`WIDER` to `(38,10)` and adding a case for a legacy `(38,6)` annotation.

### Owner-approved addition: `AnnotationLevelsTest` (2026-12-01, applied with T020)

T021 found that
`fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/AnnotationLevelsTest.java` was not in
this list. It failed 7 of its 22 cases.

- **Why it failed.** The test proved that the stored annotation was read by searching the optimised
  plan for any `try_cast(`. Reading the `(38,8)` annotation now narrows it with
  `try_cast(SystemDecimal.TYPE)` (S2), so every plan over annotated data that reads a decimal or a
  quantity's value matched, although no text was decoded.
- **The owner's decision.** Replace the plan regex with a behavioural check. The annotated fixture's
  annotations are overwritten after they are stored, so that each one gives a value its text would
  not. A result over annotated data that differs from the one over unannotated data shows that the
  annotation was read.
- **How the annotations are overwritten.** One helper, `disagreeing`, does it:
    - a date's `__start` and `__end` move ten years later;
    - a decimal's `__numeric` is negated;
    - a quantity's `__canonical_code` becomes `m`;
    - a quantity's `__canonical_value_exact` value is multiplied by ten.

    A negative quantity literal is parsed as quantity arithmetic, which the engine does not support.
    The canonical value is therefore multiplied by ten rather than negated, so the comparisons can use
    positive literals in metres.

Old and new behaviour per test:

| Test                                                                                                                | Old                                                                                                        | New                                                                                                                                                                                      |
| ------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `aComparisonReadsTheStoredAnnotationAndGivesTheSameResultsEitherWay`, renamed `aComparisonReadsTheStoredAnnotation` | The same results on both paths; the plan matches the regex over read data and does not over annotated data | Results follow the text over read data and the annotations over annotated data, and differ (below); no plan check                                                                        |
| `aValueThatIsOnlyOutputComputesNothing` (dates and quantity codes)                                                  | Same output on both; the regex matches neither plan                                                        | Same output on both, the stored text, although the annotated bounds disagree; neither plan contains `date_start`, `date_end` or `quantity_canonical_`                                    |
| `aDecimalThatIsOnlyOutputIsDecodedOnlyOverUnannotatedData`                                                          | Same output on both; the regex matches the read plan and not the annotated one                             | Read data gives `o1=[10]`, `o2=[1]` and `o1=[9, 2000]`; annotated data gives `o1=[-10]`, `o2=[-1]` and `o1=[-9, -2000]`                                                                  |
| `aQuantityThatIsOnlyOutputComputesNoCanonicalForm`                                                                  | Same quantity on both; no `quantity_canonical_` in either plan                                             | Read data gives the text's value, for example `10.000000`; annotated data gives the stored number, `-10.000000`; neither plan contains `date_start`, `date_end` or `quantity_canonical_` |
| `theAnnotatedDataCarriesAnAnnotationAtEachLevel`                                                                    | unchanged                                                                                                  | unchanged                                                                                                                                                                                |

The comparisons, over read data and then over annotated data:

| Expression                                                                 | Over read data (text) | Over annotated data  |
| -------------------------------------------------------------------------- | --------------------- | -------------------- |
| `effectiveDateTime > @2019`                                                | `o1=true, o2=false`   | `o1=true, o2=true`   |
| `valueQuantity > 50 'm'` (was `> 5000 'mg'`)                               | `o1=null, o2=null`    | `o1=true, o2=false`  |
| `valueQuantity.value > 5`                                                  | `o1=true, o2=false`   | `o1=false, o2=false` |
| `component…ofType(dateTime).where($this > @2020).count()`                  | `o1=0, o2=1`          | `o1=1, o2=1`         |
| `component…ofType(Quantity).where($this > 50 'm').count()` (was `> 5 'g'`) | `o1=0, o2=0`          | `o1=1, o2=0`         |
| `component…ofType(Quantity).value.where($this > 1000).count()`             | `o1=1, o2=0`          | `o1=0, o2=0`         |
| `extension(date)…where($this > @2020-01-01).exists()`                      | `o1=true, o2=false`   | `o1=true, o2=true`   |
| `extension(quantity)…where($this > 10000 'm').exists()` (was `> 1 'kg'`)   | `o1=false, o2=false`  | `o1=true, o2=false`  |
| `dosageInstruction.timing.event.where($this > @2018).count()`              | `m1=2, m2=0`          | `m1=3, m2=1`         |

- **The output-only dates and codes cannot tell the two paths apart by their output.** That output
  is the stored text on both. The disagreeing bounds show only that the output ignores them, and
  the plan check, which no longer matches `try_cast`, shows that no bound or canonical form is
  computed.
- **Status.** All 22 cases pass, with the values above as the actual results.

## fhirpath, search (applied by T020)

| #   | File:line                                                                               | Old                                                          | New            | Reason                                                         |
| --- | --------------------------------------------------------------------------------------- | ------------------------------------------------------------ | -------------- | -------------------------------------------------------------- |
| Q1  | `fhirpath/src/test/java/au/csiro/pathling/search/SearchValueSystemDecimalTest.java:176` | `ne0.0000002` → `[d1, d4]`                                   | `[d1]`         | FR-006 (stored d4 = `WIDEST`, 32 integer digits, has no value) |
| Q2  | `SearchValueSystemDecimalTest.java:177`                                                 | `gt0.0000002` → `[d1, d4]`                                   | `[d1]`         | FR-006                                                         |
| Q3  | `SearchValueSystemDecimalTest.java:178`                                                 | `ge0.0000004` → `[d1, d2, d3, d4]`                           | `[d1, d2, d3]` | FR-006                                                         |
| Q4  | `SearchValueSystemDecimalTest.java:190`                                                 | `eq` + `WIDEST` → `[d4]`                                     | `[]`           | FR-004 (the search value has no value)                         |
| Q5  | `SearchValueSystemDecimalTest.java:191`                                                 | `eq` + `WIDEST` + `4` → `[d4]`                               | `[]`           | FR-004                                                         |
| Q6  | `SearchValueSystemDecimalTest.java:192`                                                 | `ne` + `WIDEST` → `[d1, d2, d3]`                             | `[]`           | FR-004 (as `ne1E40` gives today)                               |
| Q7  | `SearchValueSystemDecimalTest.java:193`                                                 | `ge` + `WIDEST` → `[d4]`                                     | `[]`           | FR-004                                                         |
| Q8  | `SearchValueSystemDecimalTest.java:194`                                                 | `gt12345678901234567890123456789012.1234554` → `[d4]`        | `[]`           | FR-004                                                         |
| Q9  | `SearchValueSystemDecimalTest.java:195`                                                 | `lt` + `WIDEST` → `[d1, d2, d3]`                             | `[]`           | FR-004                                                         |
| Q10 | `SearchValueSystemDecimalTest.java:214`                                                 | `gt0.0000002\|UCUM\|g` → `[d1, d4]`                          | `[d1]`         | FR-006                                                         |
| Q11 | `SearchValueSystemDecimalTest.java:224`                                                 | `eq` + `WIDEST` + `\|UCUM\|g` → `[d4]`                       | `[]`           | FR-004                                                         |
| Q12 | `SearchValueSystemDecimalTest.java:225`                                                 | `eq` + `WIDEST` + `\|\|g` → `[d4]`                           | `[]`           | FR-004                                                         |
| Q13 | `SearchValueSystemDecimalTest.java:226`                                                 | `ge` + `WIDEST` + `4\|\|g` → `[d4]`                          | `[]`           | FR-004                                                         |
| Q14 | `SearchValueSystemDecimalTest.java:272`                                                 | `eq99999999999999999999999999999999.999999` → `[e1]`         | `[]`           | FR-004, FR-006 (e1 is 32 integer digits)                       |
| Q15 | `SearchValueSystemDecimalTest.java:273`                                                 | `ne99999999999999999999999999999999.999999` → `[e2, e3, e4]` | `[]`           | FR-004                                                         |
| Q16 | `SearchValueSystemDecimalTest.java:275`                                                 | `ge99999999999999999999999999999999.99999` → `[e1]`          | `[]`           | FR-006                                                         |
| Q17 | `SearchValueSystemDecimalTest.java:281`                                                 | `gt1E3` → `[e1, e2, e3]`                                     | `[e2, e3]`     | FR-006                                                         |
| Q18 | `SearchValueSystemDecimalTest.java:282`                                                 | `ge1E3` → `[e1, e2, e3, e4]`                                 | `[e2, e3, e4]` | FR-006                                                         |

The `WIDEST` and e1 fixtures (lines 72 and 139) now sit outside the range. Their comments ("as many
integer and fractional digits as the System.Decimal holds", "the largest value the System.Decimal
holds") become false. To keep the edge under test, I propose adding a 30-integer-digit `WIDEST` and
e1, for example `123456789012345678901234567890.123456` and
`999999999999999999999999999999.999999`, beside the entries above. This is also an owner decision.

**UNSURE (Q1 to Q18).** The entries assume that every search value with 31 or 32 integer digits
matches nothing, under `ne` too, as `ne1E40` does today (R6, "Search"). Confirm with T014.

**Status after T020 (2026-12-01).** Q1 to Q18 are applied and confirmed by running
`SearchValueSystemDecimalTest`; every actual value matches this document. The fixtures' comments are
reworded, and T014 adds stored fixtures at 30 integer digits beside them.

## Canonical quantity (applied by T028)

These come from R7 and FR-008: the canonical value now keeps eight fractional digits.

| #   | File:line                                                                                           | Old                                                           | New                                                                   | Reason                                                        |
| --- | --------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- | --------------------------------------------------------------------- | ------------------------------------------------------------- |
| C1  | `fhirpath/src/test/java/au/csiro/pathling/fhirpath/encoding/CanonicalDecimalAgreementTest.java:120` | expected canonical from `DecimalNumericKind.decodeValue(...)` | from `DecimalNumericKind.annotationValue(...)`                        | R7                                                            |
| C2  | `CanonicalDecimalAgreementTest.java:131-132`                                                        | exact canonical of `1.0000001` equals that of `1`             | not equal: `1.0000001` g against `1` g (assert the eight-place value) | R7                                                            |
| C3  | `fhirpath/src/test/java/au/csiro/pathling/search/QuantitySearchPrecisionTest.java:89`               | `eq0.2\|UCUM\|mg` → `[]`                                      | `[q2]`                                                                | R7, US3 scenario 4 (stored 0.0000002 kg is 0.0002 g)          |
| C4  | `QuantitySearchPrecisionTest.java:90`                                                               | `eq200\|UCUM\|ug` → `[]`                                      | `[q2]`                                                                | R7                                                            |
| C5  | `QuantitySearchPrecisionTest.java:91`                                                               | `gt0.1\|UCUM\|mg` → `[q1]`                                    | `[q1, q2]`                                                            | R7                                                            |
| C6  | `SearchValueSystemDecimalTest.java:210`                                                             | `eq0.0000002\|UCUM\|g` → `[d2, d3]`                           | `[d2]`                                                                | R7 (the canonical search value is 0.0000002 g, and d3 is 0 g) |
| C7  | `SearchValueSystemDecimalTest.java:213`                                                             | `eq0.0002\|UCUM\|mg` → `[]`                                   | `[d2]`                                                                | R7                                                            |

The Javadoc and comments that state the old rule need rewording too:

- `QuantitySearchPrecisionTest.java:48-55` and the method name `searchMatchesTheSystemDecimalValue`.
- `SearchValueSystemDecimalTest.java:209-212`.
- `CanonicalDecimalAgreementTest.java:39-43` and its class name, which says the canonical value
  agrees with System.Decimal.

The search cases without a system (lines 216 and 217) are unchanged, because they match the range
of the System.Decimal value.

**UNSURE (C6, C7).** These assume that `eq` with a UCUM system compares the canonical range of the
search value, `[1.5e-7, 2.5e-7)` g, which leaves out d3 at 0 g. Confirm with T024/T027.

**Status after T028 (2026-12-01).** C1 to C7 are applied and confirmed by running
`CanonicalAnnotationAgreementTest` (renamed from `CanonicalDecimalAgreementTest`),
`QuantitySearchPrecisionTest` and `SearchValueSystemDecimalTest`. C6 was first left at `[d2, d3]`,
because the implicit range of an `eq` search was built from the search value's System.Decimal value
(0 for `0.0000002`). It is now applied as `[d2]`: a UCUM search value is canonicalised at eight
places (FR-008), so its range `[1.5e-7, 2.5e-7)` g leaves out the 0 g of d3. The test method is
renamed `quantitySearchCanonicalisesAUcumValueAtEightPlacesAndRoundsAnyOtherToTheSystemDecimal`.

## FHIRPath-layer expectations (need the owner's approval specifically)

These are FHIRPath results, so the owner approves each one. Rows P1 to P11 are canonical-quantity
changes (R7, FR-008) applied by T028. Rows P12 to P17 are range changes (FR-004, FR-006) applied by
T020. Row P18 follows the review of 2026-12-02, which found that a quantity parsed from text was
canonicalised from its six-place value, against FR-008.

| #   | File:line                                                                                          | Expression                                                                                    | Old                                                | New                                               | Reason                                                                                                  |
| --- | -------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | -------------------------------------------------- | ------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| P1  | `fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/QuantityCollectionTest.java:224-226` | `value.ofType(Quantity) = 0.2 'mg'`                                                           | `o5=false`                                         | `o5=true`                                         | R7 (stored 0.0000002 kg is 0.0002 g)                                                                    |
| P2  | `QuantityCollectionTest.java:228-229`                                                              | `value.ofType(Quantity) > 0.1 'mg'`                                                           | `o5=false`                                         | `o5=true`                                         | R7                                                                                                      |
| P3  | `fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/AnnotatedTypesParityTest.java:336`   | `valueQuantity > 1 'g'`                                                                       | `o2=false`                                         | `o2=true`                                         | R7 (stored `1.0000001 g` keeps its seventh digit)                                                       |
| P4  | `AnnotatedTypesParityTest.java:337`                                                                | `valueQuantity > 1000 'mg'`                                                                   | `o2=false`                                         | `o2=true`                                         | R7                                                                                                      |
| P5  | `AnnotatedTypesParityTest.java:344`                                                                | `(valueQuantity \| 1 'g').count()`                                                            | `o2=1`                                             | `o2=1` (unchanged)                                | owner decision 2026-12-01: canonical form of a System quantity follows its six-place value              |
| P6  | `AnnotatedTypesParityTest.java:345`                                                                | `valueQuantity.toQuantity() = 1 'g'`                                                          | `o2=true`                                          | `o2=true` (unchanged)                             | owner decision 2026-12-01: canonical form of a System quantity follows its six-place value              |
| P7  | `AnnotatedTypesParityTest.java:444`                                                                | `component.valueQuantity.distinct().count()`                                                  | `o5=2`                                             | `o5=3`                                            | R7 (`1.0000001 g`, `1 g` and `0.1234567 g` are now three canonical values)                              |
| P8  | `AnnotatedTypesParityTest.java:445`                                                                | `(component.valueQuantity \| 1 month).count()`                                                | `o5=3`                                             | `o5=3` (unchanged)                                | owner decision 2026-12-01: canonical form of a System quantity follows its six-place value              |
| P9  | `AnnotatedTypesParityTest.java:446`                                                                | `(component.valueQuantity \| 1 'g').count()`                                                  | `o5=2`                                             | `o5=2` (unchanged)                                | owner decision 2026-12-01: canonical form of a System quantity follows its six-place value              |
| P10 | `AnnotatedTypesParityTest.java:447`                                                                | `component.valueQuantity[2] = 0.123457 'g'`                                                   | `o5=true`                                          | `o5=false`                                        | R7 (0.1234567 g against 0.123457 g)                                                                     |
| P11 | `AnnotatedTypesParityTest.java:477-478`                                                            | `valueQuantity.toQuantity('mg') = valueQuantity`                                              | `o8=true, o9=true`                                 | `o8=false, o9=false`                              | R7 on the right side; conversion stays on System.Decimal                                                |
| P12 | `fhirpath/src/test/java/au/csiro/pathling/fhirpath/QuantityNumericAnnotationTest.java:140`         | `value = value`                                                                               | `o4=true`                                          | `o4=null`                                         | FR-006 (1e30, 31 integer digits)                                                                        |
| P13 | `QuantityNumericAnnotationTest.java:141-143`                                                       | `components[0] < components[1]`                                                               | `o4=true`                                          | `o4=null`                                         | FR-006                                                                                                  |
| P14 | `QuantityNumericAnnotationTest.java:145-152`                                                       | `value.combine(7 'g').value.first()`                                                          | `o4=1000000000000000000000000000000.000000`        | `o4=7.000000`                                     | FR-006 (no System quantity, so it drops out as o3 does)                                                 |
| P15 | `QuantityNumericAnnotationTest.java:157-158`                                                       | `(1000000000000000000000000000000 'g').value`                                                 | every row `1000000000000000000000000000000.000000` | every row `null`                                  | FR-004 via `decodeValue` of a quantity literal                                                          |
| P16 | `QuantityNumericAnnotationTest.java:195`                                                           | search `value-quantity=gt1.2345\|units\|x` (all three paths)                                  | `[o1, o4]`                                         | `[o1]`                                            | FR-006                                                                                                  |
| P17 | `DecimalCollectionTest.java:362`                                                                   | out-of-range case (also F4)                                                                   | `r1=1000000000000000000000000000000.000000`        | `r1=null`                                         | FR-006                                                                                                  |
| P18 | `fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/SystemQuantityShapeTest.java:135`    | shape of `'5.5 \'mg\''.toQuantity()` (`engineBuiltQuantityHasTheShapeOfDecision150` case [5]) | content only (`annotated=false`)                   | with the canonical annotations (`annotated=true`) | owner decision 2026-12-02: a quantity parsed from text is canonicalised at eight places, like a literal |

Notes on these entries:

- **Comments, names and Javadoc to rewrite.** These state the "from System.Decimal" rule, citing
  decision 153 or "owner, 2026-11-12", which R7 replaces:
    - `QuantityCollectionTest.java:217-221` and the method name
      `canonicalisationIsOfTheSystemDecimalValue`.
    - `AnnotatedTypesParityTest.java:331-343`, 408-414, 438-450 and 460-465, and the method name
      `theCanonicalFormIsThatOfTheSystemDecimalOverAnnotatedAndUnannotatedData`.
- **Unchanged after checking.** None of these depend on a seventh or eighth fractional digit:
    - `AnnotatedTypesParityTest`: `valueQuantity.toQuantity('g') = 1 'g'`,
      `valueQuantity.toQuantity('mg') = 1000 'mg'`, `valueQuantity.value = 1` and every `edgeCases`
      row.
    - In its `roundingCases`, every `o6` row and the three 1e-9 s rows (lines 453-455). `0.000000001`
      still rounds to 0 at eight places.
    - Its `conversionCases` rows 479 to 484.
- **UNSURE (P6).** This assumes that `toQuantity()` with no unit returns the quantity with its
  stored canonical form. If it rebuilds the quantity from the System.Decimal value, the result stays
  `true`. Confirm with T026.
- **UNSURE (P11).** This assumes, as the summary of R7 does, that unit conversion keeps using the
  System.Decimal value (no task changes `QuantityValue.toUnit`). FR-008 also lists "unit
  conversion", but that refers to canonicalising the converted quantity. Then `0.0000005 g` converts
  to `0.001 mg` (canonical 0.000001 g), while the stored side canonicalises to 0.0000005 g. If the
  owner wants conversion to start from the eight-place value instead, P11 stays `true`, and
  `toQuantity('mg') = 0.001 'mg'` for `o8` turns `false`.
- **UNSURE (P14), medium confidence.** This is based on the `o3` row and the edge cases in
  `AnnotatedTypesParityTest`, where a quantity without a value drops out of `combine`.
- **UNSURE (P15), possible spec gap.** R9 says literals are unchanged, but a quantity literal's value
  goes through `QuantityEncoding.numericOf` → `decodeValue`, which takes on the 30-digit limit. So a
  31-digit quantity literal loses its value, while a 31-digit decimal literal keeps it. The owner
  should confirm this is intended, or exempt literals in `numericOf`.

**Status after T028 (2026-12-01).** P1 to P4, P7, P10 and P11 are applied and confirmed by every
run. P5, P6 and P9 were unstable (the documented and the old values in about half the runs each).
By the owner's decision of 2026-12-01 (the canonical form of a System quantity follows its six-place
value), they keep their old values: `(valueQuantity | 1 'g').count()` is `o2=1`,
`valueQuantity.toQuantity() = 1 'g'` is `o2=true`, and `(component.valueQuantity | 1 'g').count()`
is `o5=2`, on annotated and unannotated data. A stored quantity converted to a System quantity
carries its stored canonical form only where narrowing `__numeric` to six places loses nothing, and
otherwise computes it from the six-place value (`QuantityEncoding.fromStored`). Compared directly,
a stored quantity keeps its eight-place form (P3, P4, P10). P8 keeps its old
value by the same decision: `(component.valueQuantity | 1 month).count()` is `o5=3`, because the
converted `1.0000001 g` follows its six-place value, 1 g, and merges with the stored `1 g`.

**Status after T020 (2026-12-01).** P12, P13, P14, P16 and P17 are applied and confirmed by running
`QuantityNumericAnnotationTest` and `DecimalCollectionTest`; every actual value matches this
document (`o4=null`, `o4=null`, `o4=7.000000`, `[o1]` on all three paths, and `r1=null`). P15 is
**not applied**, by the owner's decision: a quantity literal's value is narrowed straight to
System.Decimal (`toSystemDecimalValue`) and not decoded through the annotation, so
`(1000000000000000000000000000000 'g').value` keeps `1000000000000000000000000000000.000000`, as a
decimal literal does (R9). A quantity parsed from text (`toQuantity()` of a string) is decoded
through the eight places (`decodeValue`, through `QuantityEncoding.encodeParsed`), so it takes on the
30-integer-digit limit (FR-004). The result of a unit conversion is a computed number, so it is
narrowed straight to System.Decimal (`toSystemDecimalValue`, FR-003), rounded once:
`(123.456495 'mg').toQuantity('g').value` is `0.123456`, where the eight-place route would give
`0.123457`. This matches the assumption in the P11 note, that conversion stays on the System.Decimal
value. No listed expectation changes because of it: `AnnotatedTypesParityTest` 477-478 (P11) still
passes with its current values, and the Phase 5 entries are not applied.

## YAML conformance expectations (need the owner's approval specifically)

No YAML expected result is known to change. The scan found only decimal literals (unchanged by R9)
and one quantity literal with more than eight fractional digits:

- **UNSURE, and possibly an exclusion to add.** The case is
  `fhirpath/src/test/resources/fhirpath-js/cases/6.6_math.yaml:107`:
  `1 'kg' / (3 months).toQuantity('seconds') = 0.0001286008230452675 'g/s'`, which expects `[true]`
  and passes today.
    - Under R7, the right-hand literal canonicalises to 0.00012860 g/s, not to 0.000129 g/s as now.
    - Whether the case still passes depends on how the left-hand quotient gets its canonical value,
      which I did not trace.
    - If it now fails, the expected outcome stays `[true]` and the case needs a new exclusion in
      `fhirpath-js/config.yaml`. Confirm by running `YamlReferenceImplTest` after T026.
- The #2144 exclusions in `fhirpath-js/config.yaml:543-545` (`1.2 / 1.8 = 0.66666667`,
  `1.00000001.truncate() = 1`, `0.00000001.convertsToDecimal()`) are decimal literals and arithmetic
  (R9). They stay, as the spec assumes.
- No YAML or JSON fixture holds a stored decimal with 31 or more integer digits.

## Checked, no change

- `fhirpath/.../fhirpath/collection/AnnotationPlanBaselineTest.java:226,235`. The `value:decimal(38,6)`
  there is the System.Quantity value, with rows `72.500000` and `[72500,0]`. Nothing changes, though
  the tasks expected a change here. If T016 changes the printed plan, the baseline will show it.
- `fhirpath/.../fhirpath/StoredNumericAnnotationTest.java`. It uses synthetic stored types: explicit
  `(38,6)` fixtures at lines 155, 169, 182 and 183, a `(38,8)` case where `0.12345678` → `0.123457`,
  and a `(38,0)` case where `1e33` → null.
- `fhir-schema/.../QuantityCanonicalKindTest.java`. None of its `canonicalise` cases has more than
  six fractional digits.
- `fhirpath/.../fhirpath/encoding/QuantityEncodingTest.java` (`1.0000005` → `1.000001`, `0E+37`,
  `0E+38`, `1.0E33`, `0.1234567891` → `0.123457`).
- `fhirpath/.../fhirpath/encoding/NumericQuantityCanonicalTest.java`, whose values have at most 26
  integer digits and which checks parity only.
- `fhirpath/.../search/UcumQuantityRangeSearchTest.java`, where `1e33` gives nothing either way and
  `HUGE_VALUE` has 28 digits.
- `SearchValueSystemDecimalTest`: the `integerCases`, the `componentCases`, and the number and
  quantity cases with more than six fractional digits. Rounding through eight places gives the same
  six-place result there.
- `CanonicalDecimalAgreementTest.aKnownNumberDecodesAsItsTextDoesInThePlan`. It mirrors one side
  against the other, so both sides move together.
- `fhirpath/.../fhirpath/FhirPathQuantityTest.java`, which tests unit conversion in Java on
  `BigDecimal`.
- The following:
    - `fhirpath/.../fhirpath/collection/DecimalCollectionTest.cases()`;
    - `MathOperatorsDslTest:100-105` and `ShapeReconciliationTest:262`, which are decimal literals and
      arithmetic (R9);
    - `SystemQuantityShapeTest:77`, the System.Quantity type;
    - `ColumnRepresentationSafeCastTest`, `AnsiModeIndependenceTest` (`1E17`, `1E33`) and
      `DefaultYamlTestExecutor`.
- `QuantityCollectionTest.java:160,189` (`.value` and `toQuantity('g').value` of o5 = `0.000000`).
  These are System.Decimal values.
- io:
    - `DecimalRoundTripTest`, `ElementJsonTest`, `PrimitiveConverterTest`, `SemanticJsonTest` and
      `FhirXmlReaderTest`, which are text round trips;
    - `SyntheaRoundTripTest`, whose fixture `Observation.ndjson` has nine double-rounding values, but
      which round-trips text;
    - `DefinedSchemaParityTest:95`, which is a `decimal(38,10)` cast of the text.
- library-api:
    - `EvaluateFhirPathTest:521`, the System.Quantity at `(38,6)`;
    - `EvaluateFhirPathTest:388,425`, a longitude as text;
    - the bundle hits such as `8e31`, which are UUID fragments.
- Excluded by research R10: `library-api/src/test/java/au/csiro/pathling/library/io/SchemaEqualityTest.java:79`
  and the other schema-equality tests. Their `DECIMAL(38,6)` is an arbitrary annotation field.

## Owner decision

Approved by the owner on 2026-12-01, with these conditions:

1. **Firm entries** are approved as listed.
2. **UNSURE entries** are settled by running the tests in the phase that applies them. Any result
   that differs from this document, or any change to an expectation not listed here, goes back to
   the owner before it is applied.
3. **A quantity literal with more than 30 integer digits** (`QuantityNumericAnnotationTest:157`,
   `(1e30 'g').value`) keeps its value under System.Decimal's 32-digit range, as R9 says, and has no
   canonical annotation, as FR-008 says. The expectation stays `1e30`. Literals must therefore not
   pass through the 30-digit decode.
4. **Fixture changes** are both approved: `WIDER` in `DecimalCollectionTest` becomes `(38,10)`, with
   an added legacy `(38,6)` case, and 30-digit `WIDEST`/`e1` fixtures are added to
   `SearchValueSystemDecimalTest`.
