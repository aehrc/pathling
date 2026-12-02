# Existing test expectations this feature changes

> **Revised design, 2026-12-02.** This list was built and approved for the two-scale design, which
> [ADR-0009](../../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md) replaces with
> System.Decimal at `DECIMAL(38,8)`. Phase 8 of `tasks.md` (T037 to T042) rechecks every row below,
> adds the rows the new design changes, and returns the list to the owner. Until that gate, the
> approvals below apply only to what is already applied. The Phase 8 list follows; the sections
> after it are the history of the two-scale design.

## Phase 8: the list for System.Decimal at `DECIMAL(38,8)` (ADR-0009, 2026-12-02)

This section is the list T037 to T041 ask for. It supersedes, for the rework, every "New" value in
the sections below it, which are kept as the history of the two-scale design. The owner approves it
by group at T042.

### How it was measured (T037)

An uncommitted measurement build, on `53a03e2ada`, with three changes, restored with `git restore`
afterwards (the patch is kept in `.private/2893/phase8/measurement.patch`, with the logs):

1. `SystemDecimal.SCALE` = 8, so System.Decimal is `DECIMAL(38,8)` with 30 integer digits.
2. A decimal literal typed as System.Decimal (`lit(value).cast(DECIMAL(38,8))` in
   `DecimalCollection.fromLiteral`), per the owner's decision (c) below.
3. A quantity literal with more than 30 integer digits rejected at parse time
   (`QuantityCollection.fromLiteral`), per decisions (a) and (b) below. The message was a stub; its
   final wording is Phase 9's.

It ran `scripts/mvn-isolated.sh install -pl library-runtime -am -Dmaven.test.failure.ignore=true -fae`
(every core module, including the `fhirpath-js` and `fhirpath-ptl` YAML suites and search), then
`scripts/mvn-isolated.sh install -pl lib/python,lib/R -am` likewise. Failures were read from the
Surefire reports and the Python and R output. `toDecimal()` of a string, of an integer, and a
stored decimal already reach System.Decimal by a cast to its type, so they needed no change.

**Measured** means the build produced the new value. **Predicted** means no test in the build
reached it (a later assertion in a method that had already failed, a document, or a reading the
owner has not chosen), and the value is derived. Every row is measured unless it says predicted.

Result: io, encoders, utilities and the `fhirpath-ptl` YAML suite have no failure. fhir-schema has
6 failing tests, terminology none, fhirpath 168 (by parameterised case), library-api 4. Every failure is
explained by a row below; there is no other.

### Decisions taken by the owner on 2026-12-02 (answers to T041)

- **(a) and (b) Range.** A decimal literal and a quantity literal of `1e30` or more are errors at
  parse time. A stored or computed value out of range is empty. This supersedes the decision of
  2026-12-01 that `1e30 'g'` keeps its value.
- **(c) Precision.** Decimal literals and FHIRPath conversions to Decimal (`toDecimal()`, and any
  implicit Integer to Decimal conversion the specification defines for an operation) are
  `DECIMAL(38,8)`, so every decimal operand is `(38,8)`. Integer operands of arithmetic stay
  integers. Arithmetic uses Spark's operators on those operands, and tests pin the precision per
  operator and operand kind. The question this leaves open is OQ1 below.
- The wording fix of ADR-0009 is deferred to Phase 14.

### Open question for the owner (OQ1): is an integer operand of decimal arithmetic converted?

**Measured:** Pathling already converts it. `MathOperator` unifies its operands
(`CombiningLogic.promoteTypes`), so in `x / 3` with `x` a Decimal the `3` is cast to System.Decimal
before Spark's operator runs. The rows of group E show it: `position.latitude / 3` gives
`3.16666700` for `9.5`, six places, which is `(38,8) / (38,8)`; a raw integer would have kept eight.
The specification says the same (§ Conversion: "`5 + 10.0` ... the addition operator expects either
two Integers, or two Decimals, so implicit conversion is used to convert the integer to a decimal").
So decision (c), which converts every implicit Integer to Decimal conversion the specification
defines, and keeps "integer operands of arithmetic" as integers, contradicts itself for a mixed
operation, and research R13, the evidence README and US5 scenario 3 (`x / 2` keeps eight places,
`0.56172840`) describe raw-integer typing that Pathling does not do.

Worked example, `x = 1.12345678` (Spark 4.1.1, `evidence/spark_literal_operands_probe.sql`; each
result cast back to `DECIMAL(38,8)`):

| Expression             | Reading A: the integer stays `BIGINT`/`INT` | Reading B: the integer becomes `(38,8)` (today) |
| ---------------------- | ------------------------------------------- | ----------------------------------------------- |
| `x * 1.0`              | `1.12345700` (six places)                   | same                                            |
| `x / 1.5`              | `0.74897100` (six)                          | same                                            |
| `x + 0.0`              | `1.12345680` (seven)                        | same                                            |
| `x mod 0.3`            | `0.22345678` (eight)                        | same                                            |
| `x * 2`                | `2.24691400` (six)                          | `2.24691400` (six)                              |
| `x + 1`                | `2.12345680` (seven)                        | `2.12345680` (seven)                            |
| `x / 2`                | `0.56172839` (eight)                        | `0.56172800` (six)                              |
| `x / 3`                | `0.37448559` (eight)                        | `0.37448600` (six)                              |
| `1 / 3` (two Integers) | `0.33333333` (eight)                        | `0.33333300` (six)                              |

The first four rows hold under either reading, because both operands are decimals. Reading A and B
differ only where an Integer is divided into, or divides, a Decimal, and for Integer / Integer.

- **Reading B (spec, and today's code for a mixed operation)**: every decimal operator has one
  precision whatever the other operand is: `+` and `-` seven places, `*` and `/` six, `mod` eight.
  No code change for mixed operations. Integer / Integer, which today casts only the numerator
  (`IntegerCollection.java:231-235`) and so keeps eight places (`1 / 3` = `0.33333333`, measured
  through the probe only), would cast both and keep six, if B is applied there too.
- **Reading A (decision (c) as worded)**: division by an integer keeps eight places, which is more
  precise, but needs a change that bypasses the type promotion of `MathOperator` for an integer
  operand of arithmetic, against the specification's own example. US5 scenario 3 assumes it.

Which reading does the owner choose? The rows below are measured under reading B, because that is
what the code does. Under reading A, rows E4 change as the row says (predicted).

**Decided (owner, 2026-12-02): reading B.** The integer is converted, as the specification
requires; no code change for a mixed operation.

### Recheck of the rows below (T038)

| Row                      | Status under ADR-0009                                                                                                                                                                                                                                                                                                          |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| S1                       | Still holds.                                                                                                                                                                                                                                                                                                                   |
| S2                       | Superseded: `decode` is `try_cast(38,8)` then `try_cast(38,8)`, a no-op second cast until Phase 10 removes it. Rows B1 to B3.                                                                                                                                                                                                  |
| S3                       | Still holds (32 integer digits, null); the other `decodeValue` cases listed under it change (row B3).                                                                                                                                                                                                                          |
| I1 to I10                | Still hold (the annotation was already `(38,8)`); measured, io has no failure.                                                                                                                                                                                                                                                 |
| F1 to F3                 | Still hold (stored annotation at `(38,8)`).                                                                                                                                                                                                                                                                                    |
| F4                       | Still holds (`r1=null`).                                                                                                                                                                                                                                                                                                       |
| F5, F6, F8               | Still hold; measured, no failure.                                                                                                                                                                                                                                                                                              |
| F7                       | Still holds (`try_cast(try_cast(` two deep, three not), until Phase 10 collapses it.                                                                                                                                                                                                                                           |
| AnnotationLevelsTest     | Values change scale only: `10.000000` → `10.00000000` (row A4). The comparisons hold.                                                                                                                                                                                                                                          |
| Q1 to Q18                | Still hold; measured.                                                                                                                                                                                                                                                                                                          |
| C1 to C7                 | Still hold; measured.                                                                                                                                                                                                                                                                                                          |
| P1 to P4                 | Still hold; measured.                                                                                                                                                                                                                                                                                                          |
| P5                       | **Reverses**: `(valueQuantity \| 1 'g').count()` `o2=1` → `o2=2` (row C1).                                                                                                                                                                                                                                                     |
| P6                       | **Reverses**: `valueQuantity.toQuantity() = 1 'g'` `o2=true` → `o2=false` (row C2).                                                                                                                                                                                                                                            |
| P7                       | Still holds (`o5=3`).                                                                                                                                                                                                                                                                                                          |
| P8                       | **Reverses**: `(component.valueQuantity \| 1 month).count()` `o5=3` → `o5=4` (row C6).                                                                                                                                                                                                                                         |
| P9                       | **Reverses**: `(component.valueQuantity \| 1 'g').count()` `o5=2` → `o5=3` (row C5).                                                                                                                                                                                                                                           |
| P10                      | Still holds (`o5=false`).                                                                                                                                                                                                                                                                                                      |
| P11                      | **Reverses back** to the conformant value: `valueQuantity.toQuantity('mg') = valueQuantity` `o8=false, o9=false` → `o8=true, o9=true` (row C7).                                                                                                                                                                                |
| P12 to P14, P16, P17     | Still hold; measured.                                                                                                                                                                                                                                                                                                          |
| P15                      | **Changes by decision (a)/(b)**: `(1e30 'g').value` keeps `1e30` → a parse-time error (row D4). Not applied under the old design; now applied.                                                                                                                                                                                 |
| P18                      | Still holds: measured, the shape of `'5.5 \'mg\''.toQuantity()` is annotated, at `(38,8)` (row A13).                                                                                                                                                                                                                           |
| YAML `6.6_math.yaml:107` | Still passes; measured.                                                                                                                                                                                                                                                                                                        |
| YAML #2144 block         | Changes (group G).                                                                                                                                                                                                                                                                                                             |
| Checked, no change       | Still no change, except `AnnotationPlanBaselineTest:226,235`, `StoredNumericAnnotationTest`, `QuantityEncodingTest`, `NumericQuantityCanonicalTest`, `SystemQuantityShapeTest:77-78`, `QuantityCollectionTest:156-189` and `EvaluateFhirPathTest:505-540`, which are System.Decimal values and now change (groups A, B and D). |

### Group A: the type and the printed scale only (FR-003)

The value is unchanged; it prints with eight fractional digits, and a type reads `decimal(38,8)`.
A `BigDecimal` zero prints as `0E-8`, and a `BigDecimal` compared with `equals` must carry scale 8.

| #   | File:line                                                                                                                                                                                | Old                                                                                  | New                                    |
| --- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ | -------------------------------------- |
| A1  | `fhirpath/.../collection/DecimalCollectionTest.java:159-234` (`cases()`, run by `decimalOperations`, `…OverAnnotatedDecimals`, `…WithTheAnnotationDisabled`), the l1, l2, r and c values | `1.500000`, `-2.250000`, `100.000000`, `0.250000`, `12345678901234567890.000000`, …  | `1.50000000`, `-2.25000000`, …         |
| A2  | `DecimalCollectionTest.java:269,274,279` (`widerAnnotationCases`, `(38,10)` and legacy `(38,6)` annotations), the l1, l2, r and c values                                                 | as A1                                                                                | as A1                                  |
| A3  | `DecimalCollectionTest.java:375` (`outOfRangeCases`)                                                                                                                                     | `r1=0.500000`                                                                        | `r1=0.50000000`                        |
| A4  | `fhirpath/.../collection/AnnotationLevelsTest.java:335-346`                                                                                                                              | `[10.000000,g,…]`, `[9.000000,…]`, `[2000.000000,…]`, `[3.000000,kg,…]`              | `10.00000000`, …                       |
| A5  | `fhirpath/.../AbsentElementTest.java:409-410`                                                                                                                                            | `o1=5.000000`, `o1=3.000000`                                                         | `5.00000000`, `3.00000000`             |
| A6  | `fhirpath/.../collection/AnnotationPlanBaselineTest.java:226` (235 predicted, same method)                                                                                               | `value:decimal(38,6)`                                                                | `value:decimal(38,8)`                  |
| A7  | `fhirpath/.../collection/AnnotationsByExampleTest.java:270,277,285,291,313,325,387`                                                                                                      | `decimal(38,6)` in the System.Decimal and System.Quantity types                      | `decimal(38,8)`                        |
| A8  | `AnnotationsByExampleTest.java:355-356`                                                                                                                                                  | `[1.000000,ns,…]`, `[1.000000,g,…]`                                                  | `1.00000000`                           |
| A9  | `fhirpath/.../collection/ExtensionTraversalTest.java:243`                                                                                                                                | `o1=ArraySeq(2.000000)`                                                              | `ArraySeq(2.00000000)`                 |
| A10 | `fhirpath/.../collection/PrimitiveMetadataTest.java:513,518`                                                                                                                             | `decimal(38,6)`                                                                      | `decimal(38,8)`                        |
| A11 | `fhirpath/.../collection/QuantityCollectionTest.java:156-162,185-189` (o1 to o4, o6, o7)                                                                                                 | `1.500000`, `1500.000000`, `2.000000`, `3.000000`, `37.000000`, `2000.000000`        | `1.50000000`, …                        |
| A12 | `fhirpath/.../collection/QuantityTypesTest.java:138`                                                                                                                                     | `90.000000`                                                                          | `90.00000000`                          |
| A13 | `fhirpath/.../collection/SystemQuantityShapeTest.java:78` (the shape, 20 cases of two methods) and `:191-205` (the elements, 10 cases)                                                   | `DecimalType(38,6)`; `1.500000`, `3.000000`, `1.250000`, `100.000000`, `0.000000`, … | `(38,8)`; `1.50000000`, …, `0E-8`      |
| A14 | `fhirpath/.../StoredQuantityTest.java:153`                                                                                                                                               | `q2=4000.000000`                                                                     | `4000.00000000`                        |
| A15 | `fhirpath/.../column/StoredNumericAnnotationTest.java` (`aRepeating*`, `:104-140`)                                                                                                       | `2.500000`, `3.000000`                                                               | `2.50000000`, `3.00000000`             |
| A16 | `fhirpath/.../encoding/QuantityEncodingTest.java:73,84,86,87`                                                                                                                            | `1.500000`, `72500.000000`, `0.000000`, `0.000000`                                   | `1.50000000`, `72500.00000000`, `0E-8` |
| A17 | `fhirpath/.../QuantityNumericAnnotationTest.java:151,154,155` (o2 to o4)                                                                                                                 | `4.000000`, `7.000000`                                                               | `4.00000000`, `7.00000000`             |
| A18 | `fhirpath/.../sql/udf/TerminologyUdfTest.java:564` case 5, the decimal property of `terminology/.../AbstractTerminologyTestBase.java:139`                                                | `ArraySeq(1.110000)`                                                                 | `ArraySeq(1.11000000)`                 |
| A19 | `library-api/.../EvaluateFhirPathTest.java:505,517,529,540` (and the method name `computedDecimalIsReturnedAtSixFractionalDigits`)                                                       | `7.500000`, `7.500000`, `1.500000`, `3.000000`                                       | `7.50000000`, …                        |

### Group B: stored, decoded and converted values keep their seventh and eighth digits (FR-004, FR-005, FR-008)

Text is rounded once, to eight places, and no value is narrowed to six.

| #   | File:line                                                                                                                   | Expression or input                                                                             | Old                                | New                                                                |
| --- | --------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- | ---------------------------------- | ------------------------------------------------------------------ |
| B1  | `fhir-schema/.../kinds/DecimalNumericKindTest.java:85-96` (the corpus's third column), tests `:242`, `:299`                 | `1.123456785`, `0.1234565`, `0.123456495`, …                                                    | `1.123457`, `0.123457`, `0.123457` | `1.12345679`, `0.12345650`, `0.12345650` (equal to the annotation) |
| B2  | `DecimalNumericKindTest.java:267-284` (`aStoredAnnotationOfEitherDecimalTypeIsNarrowedHalfUp`)                              | a stored `(38,8)` annotation `0.1234565`                                                        | `0.123457`                         | `0.12345650` (no narrowing)                                        |
| B3  | `DecimalNumericKindTest.java:313-321`, `:336-352`                                                                           | `toSystemDecimalValue(1.0000005)`, `decodeValue(1.0000001)`, …                                  | `1.000001`, `1.000000`             | `1.0000005`, `1.0000001`                                           |
| B4  | `DecimalCollectionTest.java:159` l3 (stored `0.1234567`)                                                                    | `position.latitude`                                                                             | `l3=0.123457`                      | `l3=0.12345670`                                                    |
| B5  | `DecimalCollectionTest.java:163` l3 (stored `1.0E-7`)                                                                       | `position.longitude`                                                                            | `l3=0.000000`                      | `l3=1.0E-7` (`0.00000010`)                                         |
| B6  | `DecimalCollectionTest.java:175`                                                                                            | `position.longitude > 0`                                                                        | `l3=false`                         | `l3=true`                                                          |
| B7  | `DecimalCollectionTest.java:269` (`(38,10)` annotation) and the legacy `(38,6)` case                                        | `position.latitude` l3                                                                          | `0.123457`                         | `0.12345670`; legacy `0.12345700`                                  |
| B8  | `StoredNumericAnnotationTest.java` (`aSingular*`, `aRepeating*`, `aDecimalDecodedFromItsTextIsTheOneReadFromItsAnnotation`) | a stored `(38,8)` annotation `0.12345678`; text `0.123456495`                                   | `0.123457`                         | `0.12345678`; `0.12345650`                                         |
| B9  | `fhirpath/.../collection/AnnotatedTypesParityTest.java:385`                                                                 | `(valueQuantity.value + 1).toString()` (stored `1.0000001`)                                     | `o2=2`                             | `o2=2.0000001`                                                     |
| B10 | `AnnotatedTypesParityTest.java:397,398`                                                                                     | `(valueQuantity.value \| 1.5).first().toString()`, `(1.5 \| valueQuantity.value)[1].toString()` | `o2=1`                             | `o2=1.0000001`                                                     |
| B11 | `AnnotatedTypesParityTest.java:417`                                                                                         | `valueQuantity.value = 1`                                                                       | `o2=true`                          | `o2=false`                                                         |
| B12 | `AnnotatedTypesParityTest.java:623`                                                                                         | `valueQuantity.value = 0.123457` (stored `0.1234565`, `0.123456495`)                            | `o10=true, o11=true`               | `o10=false, o11=false`                                             |
| B13 | `fhirpath/.../dsl/ConversionFunctionsDslTest.java:258,261`                                                                  | `'0.1234565'.toDecimal() = 0.123457`, `'0.123456495'.toDecimal() = 0.123457`                    | `true`                             | `false` (now `0.12345650`)                                         |
| B14 | `ConversionFunctionsDslTest.java:924`                                                                                       | `'0.123456495 \'g\''.toQuantity().value = 0.123457`                                             | `true`                             | `false`                                                            |
| B15 | `ConversionFunctionsDslTest.java:927-928`                                                                                   | `(123.456495 'mg').toQuantity('g').value = 0.123456`                                            | `true`                             | `false` (now `0.12345650`, rounded once)                           |
| B16 | `QuantityCollectionTest.java:160,189` (o5, stored `0.0000002 kg`)                                                           | `.value`; `toQuantity('g').value`                                                               | `o5=0.000000`; `o5=0.000000`       | `o5=2.0E-7`; `o5=0.00020000`                                       |
| B17 | `QuantityNumericAnnotationTest.java:150,156` (o1 `1.2345678`, o5 `0.123456495`)                                             | `value.combine(7 'g').value.first()`                                                            | `o1=1.234568`, `o5=0.123457`       | `o1=1.23456780`, `o5=0.12345650`                                   |
| B18 | `QuantityNumericAnnotationTest.java:158-159`                                                                                | `(1.2345675 'g').value`, `'1.2345675 \'g\''.toQuantity().value`                                 | every row `1.234568`               | every row `1.23456750`                                             |
| B19 | `QuantityEncodingTest.java:85`                                                                                              | encoded value of `1.0000005`                                                                    | `1.000001`                         | `1.00000050`                                                       |
| B20 | `QuantityEncodingTest.java:117`                                                                                             | `encode` of a decoded `0.1234567891`                                                            | `0.123457`                         | `0.12345679`                                                       |

### Group C: the reversals of 2026-12-01 (FR-008 as revised by ADR-0009)

A stored quantity converted to a System quantity keeps its eight-place canonical form, and a unit
conversion starts from the eight-place value. Stored `o2` and `o9` are `1.0000001 g`, `o8` is
`0.0000005 g`, and `o5` holds `1.0000001 g`, `1 g` and `0.1234567 g`. These are the conformant
results that spec US3 scenario 5 states.

| #   | File:line                           | Expression                                             | Old                  | New                |
| --- | ----------------------------------- | ------------------------------------------------------ | -------------------- | ------------------ |
| C1  | `AnnotatedTypesParityTest.java:413` | `(valueQuantity \| 1 'g').count()` (P5)                | `o2=1`               | `o2=2`             |
| C2  | `AnnotatedTypesParityTest.java:414` | `valueQuantity.toQuantity() = 1 'g'` (P6)              | `o2=true`            | `o2=false`         |
| C3  | `AnnotatedTypesParityTest.java:415` | `valueQuantity.toQuantity('g') = 1 'g'`                | `o2=true`            | `o2=false`         |
| C4  | `AnnotatedTypesParityTest.java:416` | `valueQuantity.toQuantity('mg') = 1000 'mg'`           | `o2=true`            | `o2=false`         |
| C5  | `AnnotatedTypesParityTest.java:516` | `(component.valueQuantity \| 1 'g').count()` (P9)      | `o5=2`               | `o5=3`             |
| C6  | `AnnotatedTypesParityTest.java:518` | `(component.valueQuantity \| 1 month).count()` (P8)    | `o5=3`               | `o5=4`             |
| C7  | `AnnotatedTypesParityTest.java:551` | `valueQuantity.toQuantity('mg') = valueQuantity` (P11) | `o8=false, o9=false` | `o8=true, o9=true` |
| C8  | `AnnotatedTypesParityTest.java:552` | `valueQuantity.toQuantity('mg') = 0.001 'mg'`          | `o8=true`            | `o8=false`         |
| C9  | `AnnotatedTypesParityTest.java:553` | `valueQuantity.toQuantity('mg') = 1000 'mg'`           | `o9=true`            | `o9=false`         |

The comments and method names that state the six-place rule change with them
(the comments above C1, C5 and C7, the Javadoc of the conversion cases, and the method name
`aUnitConversionComputesFromTheSystemDecimalOverAnnotatedAndUnannotatedData`).

### Group D: the 30-digit range and literals beyond it (FR-003, FR-015, decisions (a) and (b))

| #   | File:line                                                                                     | Expression or input                                                           | Old                                                | New                                                                     |
| --- | --------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- | -------------------------------------------------- | ----------------------------------------------------------------------- |
| D1  | `DecimalNumericKindTest.java:288` (`aComputedDecimalWithThirtyTwoIntegerDigitsKeepsItsValue`) | a computed `99999999999999999999999999999999.999999`                          | the value                                          | `null`                                                                  |
| D2  | `fhirpath/.../encoding/NumericQuantityCanonicalTest.java:123-126`                             | `encodeNumeric` of the same number                                            | the value                                          | `null`                                                                  |
| D3  | `fhirpath/.../dsl/MathOperatorsDslTest.java:100`                                              | `12345678901234567890123456789012.5 + 0 = 12345678901234567890123456789012.5` | `true`                                             | error: "Decimal literal exceeded maximum integer digits supported (30)" |
| D4  | `MathOperatorsDslTest.java:104-105`                                                           | the error for `123456789012345678901234567890123.5 + 0`                       | message names `(32)`                               | names `(30)`                                                            |
| D5  | `QuantityNumericAnnotationTest.java:157-158` (P15)                                            | `(1000000000000000000000000000000 'g').value`                                 | every row `1000000000000000000000000000000.000000` | an error at parse time (message to be worded in Phase 9)                |
| D6  | `QuantityNumericAnnotationTest.java:159`                                                      | `(123456789012345678901234567890123 'g').value`                               | every row `null`                                   | an error at parse time                                                  |

D3 to D6 need the tests to assert the error rather than a value. The tests of the 32-digit range are
renamed (`…ThirtyTwoIntegerDigits…` → thirty).

### Group E: arithmetic at Spark's precision on `(38,8)` operands (FR-014, decision (c))

Measured under reading B of OQ1 (the integer is converted, as today). Stored `l1 = 1.5`,
`l2 = 9.5`, `l3 = 0.1234567` (latitude); longitude `-2.25`, `10.0`, `1.0E-7`.

| #   | File:line                                                | Expression                               | Old                                             | New (reading B, measured)                              | Reading A (predicted)                        |
| --- | -------------------------------------------------------- | ---------------------------------------- | ----------------------------------------------- | ------------------------------------------------------ | -------------------------------------------- |
| E1  | `DecimalCollectionTest.java:187-190`                     | `position.latitude + 1`                  | `l3=1.123457`                                   | `l3=1.12345670` (seven places)                         | same                                         |
| E2  | `DecimalCollectionTest.java:191-194`                     | `position.latitude - position.longitude` | `l3=0.123457`                                   | `l3=0.12345660` (seven)                                | same                                         |
| E3  | `DecimalCollectionTest.java:195-198`                     | `position.latitude * position.longitude` | `l1=-3.375000`, `l3=0.000000`                   | `l1=-3.37500000`, `l3=0E-8` (six)                      | same                                         |
| E4  | `DecimalCollectionTest.java:199-202`                     | `position.latitude / 3`                  | `l1=0.500000, l2=3.166667, l3=0.041152`         | `0.50000000, 3.16666700, 0.04115200` (six)             | `0.50000000, 3.16666667, 0.04115223` (eight) |
| E5  | `DecimalCollectionTest.java:217-220`, `:231-234`         | `…[1] * 2`, `factorOverride * 2`         | `r1=1.500000`; `c1=24691357802469135780.000000` | `1.50000000`; `…780.00000000`                          | same                                         |
| E6  | `fhirpath/.../operator/ShapeReconciliationTest.java:262` | `1.5 / 1001.7`                           | `p1=0.001498, p2=0.001498`                      | `0.00149700` (six places from the exact `0.00149745…`) | same                                         |
| E7  | `ShapeReconciliationTest.java:263`                       | `(1.5 / 1001.7) = 0.001498`              | `true`                                          | `false`                                                | same                                         |
| E8  | `ShapeReconciliationTest.java:264`                       | `(1.5 / 1001.7) > 0.001497`              | `true`                                          | `false`                                                | same                                         |

E6 to E8 change because of decision (c): a literal typed by its own digits made the quotient
`decimal(…,7)`, `0.0014975`, which the cast rounded again to `0.001498`. At `(38,8)` it is computed at
six places once, `0.001497`, which is the correctly rounded value. The comment at
`ShapeReconciliationTest.java:260-262` changes with it.

The new tests that pin each operator and operand kind are Phase 12's (T056); the worked example of
OQ1 is their seed.

### Group F: search (research R18)

Stored d1 `1.5`, d2 `0.0000002`, d3 `0`; i1 to i4 the integers 1, 2, 10 and 14; s3 `0.123457`; c1
holds `1.0000001`. A search value is no longer rounded to six places, so its implicit range is that
of the eight-place value.

| #   | File:line                                                   | Search                                     | Old            | New                |
| --- | ----------------------------------------------------------- | ------------------------------------------ | -------------- | ------------------ |
| F1  | `fhirpath/.../search/SearchValueSystemDecimalTest.java:219` | `eq0.0000002`                              | `[d2, d3]`     | `[d2]`             |
| F2  | `SearchValueSystemDecimalTest.java:220`                     | `eq2e-7`                                   | `[d2, d3]`     | `[d2]`             |
| F3  | `SearchValueSystemDecimalTest.java:221`                     | `ne0.0000002`                              | `[d1]`         | `[d1, d3]`         |
| F4  | `SearchValueSystemDecimalTest.java:223`                     | `ge0.0000004`                              | `[d1, d2, d3]` | `[d1]`             |
| F5  | `SearchValueSystemDecimalTest.java:263`                     | `eq0.0000002\|\|g` (no system)             | `[d2, d3]`     | `[d2]`             |
| F6  | `SearchValueSystemDecimalTest.java:292`                     | `eq1.0000001` (integers)                   | `[i1]`         | `[]`               |
| F7  | `SearchValueSystemDecimalTest.java:293`                     | `ne1.0000001`                              | `[i2, i3, i4]` | `[i1, i2, i3, i4]` |
| F8  | `SearchValueSystemDecimalTest.java:298`                     | `ge2.0000004`                              | `[i2, i3, i4]` | `[i3, i4]`         |
| F9  | `SearchValueSystemDecimalTest.java:299`                     | `le1.9999996`                              | `[i1, i2]`     | `[i1]`             |
| F10 | `SearchValueSystemDecimalTest.java:350`                     | `eq123456789012345678901234567890.1234564` | `[s2]`         | `[]`               |
| F11 | `SearchValueSystemDecimalTest.java:358`                     | `eq0.123456495`                            | `[s3]`         | `[]`               |
| F12 | `SearchValueSystemDecimalTest.java:359`                     | `eq0.1234565`                              | `[s3]`         | `[]`               |
| F13 | `SearchValueSystemDecimalTest.java:384`                     | `lt1.0000004` (component)                  | `[]`           | `[c1]`             |

F10: the search value `…890.1234564` has the implicit range `[…890.12345635, …890.12345645)`, which
no longer reaches the stored `…890.123456`. The comments above F1, F6, F8 and F11, which state the six-place rounding, change with them. `QuantitySearchPrecisionTest` has
no failure; its rows hold.

### Group G: YAML conformance exclusions (FR-016, research R16)

Measured in `YamlReferenceImplTest` (`fhirpath-js/config.yaml`); `YamlFhirPathTest`
(`fhirpath-ptl`) has no failure, and no case outside the #2144 block changes.

| #   | Case                                                       | Old                                     | New                                                                                                                                                                                                                                                                                        |
| --- | ---------------------------------------------------------- | --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| G1  | `testLiteralDecimalStep`: `0.00000001.convertsToDecimal()` | excluded (#2144), errors                | passes ("Excluded test passed"): remove from #2144                                                                                                                                                                                                                                         |
| G2  | `testNEquality22`: `1.2 / 1.8 != 0.6666667`                | excluded (#2144), errors                | passes: remove from #2144                                                                                                                                                                                                                                                                  |
| G3  | `1.2 / 1.8 = 0.66666667` (`testEquality`)                  | excluded (#2144), `outcome: error`      | fails, `0.666667` against `0.66666667`: move to the #3050 block, `outcome: failure`                                                                                                                                                                                                        |
| G4  | `testTruncate2`: `1.00000001.truncate() = 1`               | excluded (#2144), errors on the literal | the literal parses; `truncate()` is not implemented. **Predicted**: it is then skipped as unsupported, as `testTruncate1` and `testTruncate3` are without an exclusion, so the entry is removed. If the build shows it is not skipped, it is reclassified to the `truncate()` gap instead. |

With G1 to G4 the #2144 block, "Decimal literal exceeded maximum scale supported", is empty and is
deleted. The planned new block, the only exclusion added (FR-016):

```yaml
- title: "Make FHIRPath decimal arithmetic exact at eight fractional digits"
  id: "#3050"
  type: feature
  outcome: failure
  comment: |
      Decimal arithmetic uses Spark's operators, which keep six fractional digits for * and /
      and seven for + and - on DECIMAL(38,8) operands (ADR-0009). 1.2 / 1.8 is 0.666667.
  any:
      - "1.2 / 1.8 = 0.66666667"
```

One case (G3). No other conformance case fails only because arithmetic keeps fewer than eight
digits.

### Group H: Python and R

No expectation changes. Measured: R `[ FAIL 0 | WARN 0 | SKIP 0 | PASS 492 ]`; Python 693 passed.
The Maven run of the Python tests stops at the first failure (`pytest -x`), and it stopped at
`tests/cli/test_session.py::test_verbose_mode_surfaces_pathling_info_logging`, which fails the same
way in the T035 log before this change (a logging probe, unrelated to decimals). The whole suite was
then run with that test deselected, through the isolated Spark configuration of
`scripts/mvn-isolated.sh`. The R module's Maven failure is the packaging step ("A zip file cannot
include itself", `maven-source-plugin`), after its tests passed. The schema-equality tests'
`DECIMAL(38,6)` is an arbitrary annotation field and stays (research R10).

### Group I: documentation examples (predicted)

No `site/docs` page prints a computed decimal at six places. The prose that states six places changes
in Phase 14 (T070):

| #   | File:line                                | Old                                                                                                  | New                                                             |
| --- | ---------------------------------------- | ---------------------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| I1  | `site/docs/libraries/io/schema.md:83-84` | "a precision of 38 and a scale of 6"                                                                 | a scale of 8                                                    |
| I2  | `site/docs/libraries/io/schema.md:87-91` | "round that value half-up to six fractional digits … rounded twice … `0.123456495` gives `0.123457`" | rounded once, to eight places: `0.123456495` gives `0.12345650` |

### Counts by group

| Group                        | Rows | Measured | Predicted                                         |
| ---------------------------- | ---- | -------- | ------------------------------------------------- |
| A, type and printed scale    | 19   | 19       | 0 (A6's line 235 predicted within a measured row) |
| B, seventh and eighth digits | 20   | 20       | 0                                                 |
| C, reversals of 2026-12-01   | 9    | 9        | 0                                                 |
| D, range and literal errors  | 6    | 6        | 0                                                 |
| E, arithmetic precision      | 8    | 8        | 1 (E4's reading A column)                         |
| F, search                    | 13   | 13       | 0                                                 |
| G, YAML exclusions           | 4    | 3        | 1 (G4)                                            |
| H, Python and R              | 0    | 0        | 0                                                 |
| I, documentation             | 2    | 0        | 2                                                 |

### Generated code

The measurement build logged two code-generation fallbacks. One, in `encoders`
("No applicable constructor/method", near `ExpressionsInterpretedTest`), is in the baseline log of T034 too. The other, "Code grows beyond 64
KB", is in `library-api`, while `FhirPathToColumnTest` and the data source tests ran in parallel
forks, so the log does not attribute it. The T034 log, before `76e9896e3f`, had nine of them.
Phase 11 (T053) measures `toQuantity(unit)` and `convertsToQuantity(unit)` directly.

### Owner decision on this list (T042)

**Approved by the owner on 2026-12-02**, applied in Phase 9:

- Groups A, B, C, D, E, F and G are approved as listed. In group G the #2144 block is deleted, and
  the #3050 block, "Make FHIRPath decimal arithmetic exact at eight fractional digits", is added
  with the single case `1.2 / 1.8 = 0.66666667`, `outcome: failure`. `1.00000001.truncate() = 1`
  is handled as unsupported, as `testTruncate1` and `testTruncate3` are, with no exclusion.
- Group I is approved; the site documentation edit is Phase 14's (T070).
- **OQ1: reading B.** An integer operand of decimal arithmetic stays converted to System.Decimal,
  `DECIMAL(38,8)`, by the existing type promotion, as the specification's `5 + 10.0` example
  requires. With `x = 1.12345678`, `x / 2` is `0.56172800`. Row E4 stands as measured.
- The range decision stands: a decimal literal and a quantity literal of `1e30` or more are errors
  when the expression is built; a stored or computed value out of range is empty. The quantity
  literal's message follows the decimal literal's: "Quantity literal exceeded maximum integer
  digits supported (30): `<literal>`".
- Only the expectations in this list change. Any other change to a YAML, FHIRPath-layer or higher
  expectation returns to the owner, and no conformance exclusion other than the #3050 block is
  added.

### Full verification (T072 to T074, 2026-12-02, at `2b85a5fa66`)

Logs in `.private/2893/phase15/` of the worktree. No expectation changed in this phase.

**Builds (T072).** `scripts/mvn-isolated.sh install -pl library-runtime -am` passes (18:49 min):
utilities 52, fhir-schema 113, encoders 633, io 1087 (1 skipped), terminology 940, fhirpath 8726
(868 skipped, the unsupported conformance cases), library-api 550, no failures or errors.
`install -fae -pl lib/python,lib/R`, against that install: R passes 492 tests and then fails in
`maven-source-plugin` ("A zip file cannot include itself"); Maven's `pytest -x` stops at
`test_verbose_mode_surfaces_pathling_info_logging`, which fails under the isolated Spark
configuration (its `log4j2.xml`). The full Python suite with that one test deselected, under the
isolated configuration, passes 693. Both failures are not about decimals: they are in the Phase 8
measurement log (`phase8/langs.log`), before System.Decimal changed, and every phase since.

**Generated code.** "grows beyond 64 KB": none. "Failed to compile": one fallback (two lines of
one stack trace), in `encoders`, the `generated.java` line 8566 "No applicable constructor/method"
of `NarrowEncoderDecodingTest.fieldSharingANameButNotATypeFails`, as in every earlier phase.
"Excluded test passed": none. The only change to the conformance baselines on this branch is the
#2144 block replaced by the #3050 block with its one case (group G).

**Quickstart (T073).** Each step's classes ran in the full build; the spot values are pinned in the
classes named.

| Step | Result | Evidence                                                                                                                                                                                                                                                                                            |
| ---- | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1    | pass   | `DecimalNumericKindTest` 10, `QuantityCanonicalKindTest` 19; `1.123456785`, `0.12345650` and `123456789` pinned there                                                                                                                                                                               |
| 2    | pass   | `DecimalTransformTest` 10, `DefinedSchemaReadTest` 36; `DECIMAL(38,8)` asserted in both                                                                                                                                                                                                             |
| 3    | pass   | `AnnotatedTypesParityTest` 96, `StoredNumericAnnotationTest` 12, `QuantityNumericAnnotationTest` 29, `ConversionFunctionsDslTest` 368, `NumericQuantityCanonicalTest` 3, `SearchValueSystemDecimalTest` 74, `UcumQuantityRangeSearchTest` 16; the `1.0000001 g` cases in `AnnotatedTypesParityTest` |
| 3a   | pass   | `DecimalArithmeticPrecisionTest` 56; `1.00000000`, `1.12345700`, `0.56172800`                                                                                                                                                                                                                       |
| 4    | pass   | the builds above                                                                                                                                                                                                                                                                                    |
| 5    | pass   | the grep finds four lines, all in ADR 0003 and ADR-0009 naming the earlier type as history                                                                                                                                                                                                          |

**Success criteria (T074).**

| SC     | Result                                        | Evidence                                                                                                                                                                                    |
| ------ | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SC-001 | pass                                          | quickstart steps 1 and 2                                                                                                                                                                    |
| SC-002 | pass                                          | `AnnotatedTypesParityTest` (annotated, unannotated, numeric annotation disabled)                                                                                                            |
| SC-003 | pass                                          | `DecimalNumericKindTest` corpus; `toDecimal()` of `'0.123456495'` is `0.12345650` in `ConversionFunctionsDslTest` and `StoredNumericAnnotationTest`                                         |
| SC-004 | pass, with the two non-decimal failures above | builds above; only the #3050 block added; no "Excluded test passed"                                                                                                                         |
| SC-005 | pass                                          | quickstart step 5                                                                                                                                                                           |
| SC-006 | pass                                          | `DecimalArithmeticPrecisionTest` pins type and value per operator and operand kind; the tables in `engine-semantics.md`, `library-api.md` and the site's FHIRPath page give the same digits |
| SC-007 | pass                                          | `AnnotatedTypesParityTest`, the parity tests of T046                                                                                                                                        |

**Release-note claims checked against 10.0.0.** Measured with the released
`library-runtime-10.0.0.jar` (`fhirPathToColumn`, `.private/2893/phase15/v10_probe.py`), and read
at the `v10.0.0` tag (`DecimalCustomCoder` 32 and 6, `DecimalCollection.parseLiteral`,
`IntegerCollection.buildMathOperation`): `'0.123456495'.toDecimal()` gave `0.123456` at
`DECIMAL(32,6)`; `1.1234567` was an error ("exceeded maximum scale supported (6)");
`100000000000000.0 * 100000000000000.0` was empty. But `1 / 3` gave `0.333333333333`, a
`DECIMAL(38,12)`, not `0.333333`: Integer / Integer was not cast back to `DECIMAL(32,6)`; and a
decimal literal kept the type of its digits (`1.5` was `DECIMAL(2,1)`). `library-api.md` is
corrected for both, and the completion checklist (ticket 28) no longer says `DECIMAL(38,6)`.

---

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
