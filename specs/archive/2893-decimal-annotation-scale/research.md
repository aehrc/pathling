# Research: Decimal annotation at eight fractional digits

Each entry records a resolved question. The measurements cited are in `evidence/README.md`.

**Revised 2026-12-02.** [ADR-0009](../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md),
"System.Decimal holds eight fractional digits; arithmetic follows Spark", replaces the two-scale
design of R1 to R10: System.Decimal becomes `DECIMAL(38,8)`, the annotation's type, and arithmetic
uses Spark's operators as they are. Entries built on the two-scale design are kept below as history
and marked **Superseded** or **Amended**, with a pointer to the entry that replaces them. R12 to R18
are the new entries.

## R1. System.Decimal stays `DECIMAL(38,6)`

**Superseded by ADR-0009 (2026-12-02); see R12 and R13.** System.Decimal is `DECIMAL(38,8)`, and
the Spark narrowing this entry rejected it for is accepted as a documented deviation.

- **Decision**: Only the stored annotation moves to `DECIMAL(38,8)`. System.Decimal, every
  computed decimal and arithmetic stay at `DECIMAL(38,6)` (owner, 2026-12-01).
- **Rationale**: Spark types a decimal result from its operands' declared types and, at
  `DECIMAL(38,8)`, narrows `+` and `-` to 7 fractional digits and `*` and `/` to 6. `0.00000001 * 0.5`
  and `0.00000001 / 2` both give `0.000000` (evidence). An eight-digit System.Decimal would therefore
  not give eight-digit arithmetic, and would cost two integer digits. At `(38,6)` nothing is narrowed,
  because 6 is Spark's floor. Comparison and equality of stored values would gain the eighth digit,
  but only if every path decodes at eight places, which is the larger change the issue proposed.
- **Alternatives considered**:
    - System.Decimal at `(38,8)`. Rejected for the reasons above.
    - Our own arithmetic that keeps eight digits, through user-defined functions or rescaling the
      operands before each operation. Rejected: a framework change to every decimal operator, for a
      gain the FHIRPath conformance suite does not measure beyond the #2144 exclusions.
    - `spark.sql.decimalOperations.allowPrecisionLoss=false`. Rejected: it is a session setting that
      Pathling does not own, and it turns overflow into null instead of narrowing.

## R2. The annotation rounds half-up

- **Decision**: The annotation is the text cast to `DECIMAL(38,8)` by Spark, which rounds half away
  from zero. This diverges from the specification's round-half-even, is documented (FR-013), and is
  raised upstream as aehrc/parquet-on-fhir#17 (owner, 2026-12-01).
- **Rationale**: Casting text to a decimal rounds half-up in Spark and DuckDB (both measured) and in
  PostgreSQL and SQL Server (documented). Half-even from text is not native in Spark: `bround` is
  half-even on a decimal, but text given to it becomes a double (evidence). Half-up keeps ingest and
  every decoding a single native cast. The two modes give different annotations only for text exactly
  halfway at the ninth fractional digit.
- **Alternatives considered**:
    - A user-defined function with `BigDecimal` and `RoundingMode.HALF_EVEN`. Exact, and `fhir-schema`
      already uses UDFs for the canonical quantity. Rejected: it takes every decoding off native
      expressions, and the read path decodes every unannotated decimal.
    - Rewriting the text before the cast to correct ties. Rejected: fragile with signs, exponents,
      leading zeros and carries.
    - Cast to a wider decimal, then `bround`. Rejected: exact only while the wider cast keeps every digit
      of the text, and FHIR decimals are unbounded in length.
    - A Catalyst expression. Rejected: `fhir-schema` may not use Catalyst.
    - Asking upstream to revert to `(38,6)`. Rejected: the move to eight places is right for FHIRPath
      (aehrc/parquet-on-fhir#4), and the rounding mode is the only part that is hard to implement.

## R3. The narrowing to six places rounds half-up

**Superseded by ADR-0009 (2026-12-02); see R12.** Nothing is narrowed: text is rounded once, to
eight places, and `0.123456495` is `0.12345650`.

- **Decision**: The annotation becomes System.Decimal by a cast to `DECIMAL(38,6)`, which rounds
  half-up (owner, 2026-12-01).
- **Rationale**: A native cast, one rounding mode throughout, and today's result for text exactly
  halfway at the seventh digit (`0.1234565` gives `0.123457`). The cost is double rounding: text that
  rounds up to a tie at eight places moves by `0.000001` away from zero (`0.123456495` gives
  `0.123457`, where today it gives `0.123456`; evidence).
- **Alternatives considered**:
    - Half-even, through `bround` on the annotation. Native, but changes today's result for every
      seventh-digit tie, mixes two modes, and still double-rounds.
    - Rounding the text directly to six places, as today. Rejected: an annotated decimal would then
      differ from the same decimal unannotated, in exactly the double-rounding cases.

## R4. Two decoding paths: text and number

**Superseded by ADR-0009 (2026-12-02); see R12.** With System.Decimal at the annotation's type, the
text path and the number path are the same `try_cast` to `DECIMAL(38,8)`, and every number has the
30-integer-digit range (R14), so the split by input has nothing left to separate.

- **Decision**: `DecimalNumericKind` has three column operations:
    - `annotate(text)`: `try_cast` to `DECIMAL(38,8)`. The kind's `compute`.
    - `toSystemDecimal(number)`: `try_cast` to System.Decimal. The kind's `read`, and the decoding of a
      number that is not text, such as the input of `QuantityEncoding.encodeNumeric`.
    - `decode(text)`: `toSystemDecimal(annotate(text))`. Every text that becomes System.Decimal:
      `toDecimal()` of a string, and through `compute` and `read`, every unannotated stored decimal.
- **Rationale**: Text must go through the annotation, so that annotated and unannotated data agree.
  A computed number must not, because a value with 31 or 32 integer digits would not fit
  `DECIMAL(38,8)` and would become null, which the spec rules out. Today `decode` serves both; it is
  split by its input.
- **Alternatives considered**: One `decode` through `(38,8)` for everything. Rejected because it nulls
  large computed values. Leaving `ConversionLogic` on a direct cast. Rejected: `toDecimal()` would
  then disagree with stored text in the double-rounding cases (SC-003).

## R5. Where the annotation's type lives

**Amended by ADR-0009 (2026-12-02); see R12.** The annotation's type and System.Decimal are now the
same `DECIMAL(38,8)`. The constants stay where this entry put them, each the fact of its own owner,
and a test asserts that they are equal.

- **Decision**: `DecimalNumericKind` holds the annotation's precision (38), scale (8), integer digits
  (30) and type. `SystemDecimal` keeps System.Decimal's, and its javadoc stops calling it the
  annotation's type.
- **Rationale**: The annotation's type is a fact of the storage layout, and `fhir-schema` owns the
  layout. The kind is its only user. `LayoutFields` holds names, not types.
- **Alternatives considered**: `SystemDecimal` in `utilities`. Rejected: it is the engine's type,
  and putting the layout's type beside it invites confusing the two. `LayoutFields`. Rejected: no
  other type lives there.

## R6. The `BigDecimal` mirror

**Superseded in part by ADR-0009 (2026-12-02); see R12 and R14.** `decodeValue` and
`annotationValue` give the same value, so one mirror remains. The search note below changes too:
`systemValue` and `annotationRange` canonicalise and match from the same eight-place value.

- **Decision**: Two static methods mirror the plan for values known when the plan is built:
    - `annotationValue(BigDecimal)`: rounds half-up to eight places where the scale is larger, then
      returns null where a non-zero value has more than 30 integer digits, or any value has more than 38. A value with eight or fewer fractional digits keeps its own scale, as today.
    - `decodeValue(BigDecimal)`: `annotationValue`, then rounds half-up to six places where the scale is
      larger.
- **Rationale**: Literal quantities, `toQuantity()` of a string, search values and the canonical
  quantity's UDF are decoded outside the plan, and must give what the plan gives for the same text.
  The range rule keeps today's shape with the new limits, and the probe confirms Spark's boundaries
  (`0e35` fits, `0e40` does not, a carry past 30 digits is null). The mirror test compares both methods
  with Spark over a shared corpus.
- **Search**: `NumericMatchingSupport.systemValue` calls `decodeValue` and now gets the eight-place
  route and the 30-digit limit, as FR-004 requires for search values. Its `withinRange` also calls
  `decodeValue`, to ask whether a boundary is a System.Decimal. The answer changes only for boundaries
  with 31 or 32 integer digits, and those arise only from search values beyond 30 digits, which
  `systemValue` already nulls, so no result changes and the code stays as it is.
- **Alternatives considered**: Calling Spark for literal values. Rejected: the values are needed
  when the plan is built.

## R7. The canonical quantity is converted from the eight-place value

**Superseded in part by ADR-0009 (2026-12-02); see R12.** The decision stands: the canonical value is
converted from the eight-place value, which is now System.Decimal's own value. Both amendments are
superseded. The amendment of 2026-12-01 (option B: a stored quantity converted to a System quantity
follows its six-place value, choosing the carried or the computed canonical form) is withdrawn as a
rejected option of ADR-0009. The amendment of 2026-12-02 keeps its result
(`'1.234567891 \'mg\''.toQuantity() = 1.234567891 'mg'` is true), but no longer needs a mechanism of
its own.

- **Decision**: `QuantityCanonicalKind.canonicalise` and `QuantityEncoding.canonicalOf` take
  `annotationValue`, not `decodeValue` (owner, 2026-12-01). `QuantityMatcher.buildUcumMatch`
  canonicalises a quantity search value from `annotationValue` too, in place of
  `NumericMatchingSupport.systemValue`.
- **Rationale**: The canonical annotation and the numeric annotation in a row then come from the same
  value, and the canonical quantity keeps the digits the specification's annotation keeps. `1.234567891
mg` canonicalises to `0.00123456789 g`, where from System.Decimal it would be `0.001234568 g`. The
  search value follows, because decision 153 canonicalises it as the element is canonicalised: left
  on `systemValue`, a search for `1.234567891||mg` would no longer match the same stored quantity.
- **Alternatives considered**: From System.Decimal, as today. Rejected: throws away two digits the
  layout now stores. From the full text. Rejected: the canonical value would then disagree with the
  numeric annotation for long values.
- **Amendment (owner, 2026-12-01)**: once a stored quantity is converted to a System quantity
  (`QuantityEncoding.fromStored`: `toQuantity()`, a union, `distinct()`), its canonical form follows
  its six-place System.Decimal value, so that annotated and unannotated data agree. The stored
  canonical annotations are carried only where the stored number equals itself narrowed to six
  places, and are otherwise computed from the System.Decimal value. A stored quantity compared
  directly keeps the eight-place canonical form.
- **Amendment (owner, 2026-12-02)**: a quantity parsed from text by `toQuantity()` is canonicalised
  as a literal of the same text is: `QuantityEncoding.encodeParsed` carries its canonical form,
  computed from `annotationValue`, rather than leaving it to be computed later from the six-place
  System.Decimal value. So `'1.234567891 \'mg\''.toQuantity() = 1.234567891 'mg'` is true.

## R8. Annotations stored at another type

**Amended by ADR-0009 (2026-12-02); see R12.** Nothing is narrowed: `read` casts a stored
annotation of any decimal type to System.Decimal with `try_cast`. The rest stands.

- **Decision**: No code. `read` narrows any stored decimal annotation with `try_cast`, so a `(38,6)`
  annotation from a pre-release build is still read. The documentation says results over such data
  are unsupported.
- **Rationale**: The resolver chooses the stored annotation or the computed one once per schema, so a
  table never mixes the two types in one expression. No release wrote `(38,6)` annotations.
- **Alternatives considered**: Migration, or rejecting the old type. Rejected: nothing to migrate.

## R9. Decimal literals are unchanged

**Superseded by ADR-0009 (2026-12-02); see R14.** A decimal literal may have up to eight fractional
digits and 30 integer digits.

- **Decision**: `DecimalCollection`'s literal handling stays.
- **Rationale**: A literal with more than six fractional digits is already an error
  (`DecimalCollection.java:153`), so no literal is rounded and the eight-place route changes nothing
  for its fraction. Its integer range stays at System.Decimal's 32 digits, because a literal is not
  stored text. The #2144 conformance exclusions stay.

## R10. Test strategy

**Amended by ADR-0009 (2026-12-02); see R13 and R16.** The corpus reference rounds half-up to eight
places only; arithmetic gains tests that pin each operator's precision; and conformance cases that
need eight-place arithmetic are excluded rather than passing.

- **Decision**:
    - A shared rounding corpus in `DecimalNumericKindTest`, covering ties at the seventh and ninth
      digits of both signs, double rounding, carries, the 30-digit and 38-digit range edges, zeros with
      exponents, small exponents and non-decimal text. Each text is checked three ways: `annotate` and
      `decode` evaluated by Spark, `annotationValue` and `decodeValue`, and an independent `BigDecimal`
      reference written in the test.
    - Type assertions where annotations are written: `DecimalTransformTest` and
      `DefinedSchemaReadTest`.
    - Parity over the three read paths (annotated, unannotated, numeric annotation disabled) in
      `AnnotatedTypesParityTest` and `StoredNumericAnnotationTest`, using the corpus values that change.
    - `toDecimal()` in `ConversionFunctionsDslTest`; quantity values in `QuantityNumericAnnotationTest`;
      numeric search values in `SearchValueSystemDecimalTest`; the number path in
      `NumericQuantityCanonicalTest`. The canonical value in `QuantityCanonicalKindTest`,
      `NumericQuantityCanonicalTest` and, for search values, `UcumQuantityRangeSearchTest`.
    - The full core build, including the YAML conformance suites, as the regression check.
- **Rationale**: The rule is small but runs on many paths. A shared corpus is the most direct
  evidence of SC-001 and SC-003, and the parity tests are SC-002. An independent reference guards
  against the mirror and the plan sharing a mistake.
- **Approval**: Existing expectations that change are collected into one list with old and new
  values and approved by the owner before they are changed (FR-012). The Java, Python and R
  schema-equality tests name `DECIMAL(38,6)` for an arbitrary annotation field, not the numeric
  annotation, and do not change.

## R11. Release notes

- **Decision**: The user-visible changes are recorded in
  `specs/001-parquet-on-fhir/contracts/library-api.md`, and a line is added to the release-gate list
  in `specs/001-parquet-on-fhir/issues/28-completion-checklist.md`.
- **Rationale**: No file in the repository holds release notes. This is where ticket 41 recorded the
  last change to decimals.

## R12. System.Decimal is `DECIMAL(38,8)` (ADR-0009)

- **Decision**: System.Decimal, the engine's type for FHIRPath `Decimal`, is `DECIMAL(38,8)`, the
  annotation's type. Stored values, decoded text, literals, comparison and equality and canonical
  quantities all use the one eight-place value (owner, 2026-12-02).
- **Consequences for the code**: the narrowing to six places goes (R3), the text and number paths
  collapse (R4), the `(38,8)` casts that compared a number with its narrowed value go, and
  `QuantityEncoding.fromStored` carries the stored canonical form, or computes it from the same
  value, with no choice between the two. Carried and computed canonical forms agree by
  construction, so the results of R7's amendment of 2026-12-01 change back to the conformant ones:
  for a stored `1.0000001 g`, `valueQuantity = 1 'g'` and `valueQuantity.toQuantity() = 1 'g'` are
  false, `valueQuantity.toQuantity() = valueQuantity` is true, and
  `'1.0000001 \'g\''.toQuantity().toQuantity('mg') = 1000.0001 'mg'` is true.
- **Rationale**: ADR-0009. With two scales every decimal had two values and every operation had to
  choose one: text was rounded twice, carried and recomputed canonical forms disagreed (a union of
  System quantities counted 2 with the canonical annotation and 1 without), and the choice pushed
  generated code past the 64 KB method limit.
- **Alternatives considered** (ADR-0009):
    - Keep `(38,6)` under the `(38,8)` annotation, the design of R1 to R7. Rejected: two values per
      decimal, as above.
    - Store eight places, compute every canonical form from six. Rejected: non-conformant with
      aehrc/parquet-on-fhir#16, "Compute the canonical quantity from the numeric value", which fixes
      the canonical input at eight places.
    - Ask the specification to return to six places. Rejected: it withdraws
      aehrc/parquet-on-fhir#6 and #16, which Pathling proposed, and six is Spark's rule, not SQL's.
- **The held round-2 fixes** (merging the forms of a union through a deferred Spark expression, and a
  single-read fix for `toUnit`) were discarded by the owner. The union merge is not planned: with
  one scale there is nothing to merge. The `toUnit` risk is R17.

## R13. Arithmetic uses Spark's operators as they are

- **Decision**: `+`, `-`, `*`, `/` and `mod` use Spark's decimal operators with
  `spark.sql.decimalOperations.allowPrecisionLoss` at its default, and the result is cast back to
  System.Decimal with `try_cast`. This is a documented deviation from FHIRPath, which requires eight
  fractional digits, until #3050, "Make FHIRPath decimal arithmetic exact at eight fractional
  digits", makes it exact (owner, 2026-12-02).
- **What it gives** (`evidence/README.md`): Spark keeps at least six fractional digits where a
  result would need more than 38 digits. With both operands at `(38,8)`, `+` and `-` keep seven
  fractional digits, `*` and `/` six, rounded half away from zero, and `mod` eight. So `x + 0 = x`
  and `x * 1 = x` are false where `x` has a nonzero seventh or eighth digit. The precision depends
  on the operands' declared types, not on the operator alone. Pathling makes every operand
  `(38,8)`: a decimal literal is typed as System.Decimal, and an integer operand is converted to it
  by the type promotion of `MathOperator`, so each operator has one precision, whatever its other
  operand: `x / 2` keeps six places, as `x / y` does. The tests pin the precision for each operator
  and each kind of operand, and the documentation states it.
- **Rationale**: arithmetic stays within Spark's built-in expressions, so it adds no fallback from
  Photon (#3051, "Evaluate FHIRPath and views in Photon"). The exact options cost more than this
  feature should carry: operand casts are exact only within about 20 integer digits and grow the
  expression tree fourfold per chained `*`; a custom Catalyst expression is exact but Photon cannot
  run it.
- **Alternatives considered** (ADR-0009): exact arithmetic now, deferred to #3050; the session
  setting `allowPrecisionLoss=false`, rejected because Pathling does not own it and it breaks
  division at `(38,8)`; waiting for SPARK-26664, unresolved and absent from Spark 4.3.0.
- **Decided (owner, 2026-12-02), operand types**: decimal literals and FHIRPath conversions to
  Decimal (`toDecimal()`, and any implicit Integer to Decimal conversion the specification defines
  for an operation) are `DECIMAL(38,8)`, so every decimal operand is `(38,8)`. Tests pin the
  precision per operator and operand kind, including `mod`.
  With `x = 1.12345678`: `x * 1.0` is `1.12345700`, `x / 1.5` is `0.74897100`, `x + 0.0` is
  `1.12345680` and `x mod 0.3` is `0.22345678` (`evidence/spark_literal_operands_probe.sql`).
- **Decided (owner, 2026-12-02), integer operands (OQ1, reading B)**: an integer operand of decimal
  arithmetic is converted to System.Decimal, as it is today: `MathOperator` unifies its operands
  (`CombiningLogic.promoteTypes`), as the specification's implicit conversion requires (§
  Conversion, `5 + 10.0`). Measured, `position.latitude / 3` keeps six places (`9.5 / 3` =
  `3.16666700`), and with `x = 1.12345678`, `x / 2` is `0.56172800`. An earlier draft of this
  entry assumed the integer reached Spark as `INT`, which would keep eight places (`0.56172839`);
  that is reading A of OQ1 in `evidence/expectation-changes.md`, which the owner did not choose.
- **Decided (owner, 2026-12-02), Integer / Integer**: the division of two integers keeps today's
  behaviour. Only the numerator is converted to System.Decimal; the denominator reaches Spark as an
  integer (`BIGINT`, `DECIMAL(20,0)`), and Spark types the quotient `DECIMAL(38,8)`, so it keeps
  eight places: `1 / 3` is `0.33333333` and `10 / 4` is `2.50000000`. Converting the denominator
  too would give `0.33333300`, and was not chosen.
- **The precision of each operator** (pinned by `DecimalArithmeticPrecisionTest`, Phase 12). Every
  result is System.Decimal, `DECIMAL(38,8)`; the places are those Spark keeps before the cast back,
  rounded half away from zero, and a result of `1e30` or more is empty. A decimal operand is a
  stored decimal, a computed decimal (`toDecimal()`, or the result of arithmetic) or a decimal
  literal; all three are `(38,8)` and give the same result. With `x = 1.12345678` and
  `y = -1.12345675`:

    | Operator | decimal ∘ decimal             | decimal ∘ integer            | integer ∘ decimal           | integer ∘ integer         |
    | -------- | ----------------------------- | ---------------------------- | --------------------------- | ------------------------- |
    | `+`      | 7: `x + 0.7` = `1.82345680`   | 7: `y + 2` = `0.87654330`    | 7: `2 + x` = `3.12345680`   | Integer                   |
    | `-`      | 7: `x - y` = `2.24691350`     | 7: `y - 2` = `-3.12345680`   | 7: `2 - x` = `0.87654320`   | Integer                   |
    | `*`      | 6: `x * 0.7` = `0.78642000`   | 6: `x * 2` = `2.24691400`    | 6: `2 * x` = `2.24691400`   | Integer                   |
    | `/`      | 6: `x / 0.7` = `1.60493800`   | 6: `x / 2` = `0.56172800`    | 6: `2 / x` = `1.78022000`   | 8: `1 / 3` = `0.33333333` |
    | `mod`    | 8: `x mod 0.7` = `0.42345678` | 8: `y mod 2` = `-1.12345675` | 8: `2 mod x` = `0.87654322` | Integer                   |

    So `x + 0 = x`, `x - 0.0 = x`, `x * 1 = x` and `x / 1.0 = x` are false, and `x mod 2 = x` is
    true. `y + 2` and `y - 2` show a tie at the eighth digit rounding away from zero.
    `999999999999999999999999999999.5 + 0.5` and `100000000000000000000000000000.0 * 10` are empty.

## R14. Literals and the integer range

- **Decision**: A decimal literal may have up to eight fractional digits, and up to 30 integer
  digits, the limits of System.Decimal (`DecimalCollection.parseLiteral`). Every value and every
  arithmetic result of `1e30` or more is empty, stored, decoded and computed alike (was 32 integer
  digits for computed values).
- **Rationale**: ADR-0009. Both limits stay above FHIRPath's 20 integer digits and FHIR R5's 18
  significant digits. The literal limits follow the type, as they did at six places.
- **Decided (owner, 2026-12-02)**: a decimal literal and a quantity literal of `1e30` or more are
  errors at parse time; a stored or computed value out of range is empty. This supersedes the
  decision of 2026-12-01 that a quantity literal of `1e30` keeps its value under the 32-digit range.
  So `(1000000000000000000000000000000 'g').value` is an error, where it gave `1e30`
  (`evidence/expectation-changes.md`, row D5).

## R15. Results that change, and the gate before they change

- **Decision**: Every test expectation that ADR-0009 changes is listed in
  `evidence/expectation-changes.md`, with its old and new value, before any is changed, and the
  owner approves the list (FR-012). The list rechecks rows P1 to P18 and covers Java, the YAML
  conformance suites, Python, R and documentation examples.
- **Rationale**: the change reverses some of the approved expectations of the first design (P5, P6,
  P8, P9, P11) and moves every computed decimal's printed scale from six to eight places, so the
  approved list no longer describes the target.

## R16. Conformance exclusions for eight-place arithmetic

- **Decision**: FHIRPath conformance cases that fail only because arithmetic keeps fewer than eight
  fractional digits are excluded, in one block that names #3050. This overrides, for this class
  only, the earlier rule that the feature adds no exclusion (SC-004 of the first design; owner,
  2026-12-02).
- **Rationale**: ADR-0009 accepts the deviation and pins it in tests. The exclusions are what
  #3050 removes.
- **Measured (Phase 8, 2026-12-02)**: as expected for the first three; `1.00000001.truncate() = 1`
  now reaches `truncate()`, which is not implemented, and is predicted to be skipped as unsupported,
  as the other `truncate()` cases are. The #2144 block empties, and the #3050 block holds one case,
  `1.2 / 1.8 = 0.66666667` (`evidence/expectation-changes.md`, group G).
- **Expected movement** (written before the measurement): of the #2144 block, "Decimal literal
  exceeded maximum scale supported", `0.00000001.convertsToDecimal()` and `testNEquality22`
  (`1.2 / 1.8 != 0.6666667`) are expected to pass and so report `Excluded test passed`;
  `1.2 / 1.8 = 0.66666667` still fails, now for the arithmetic reason (`1.2 / 1.8` is `0.666667`);
  and `1.00000001.truncate() = 1` now fails because `truncate()` is not implemented, not because of
  the literal.

## R17. Generated code in unit conversion

- **Decision**: Measure, then fix only if Spark falls back. After the two-scale choice is removed,
  run the plans of `toQuantity(unit)` and `convertsToQuantity(unit)` over stored quantities and check
  whether whole-stage codegen falls back (the `64 KB` method limit). If it does, bind the quantity
  once with `element_at(transform(array(q), b -> ...), 1)` in `QuantityValue.toUnit`.
- **Rationale**: the fallback found during the first design had two causes: the choice between the
  carried and computed forms (removed by R12), and `SqlFunctions.let`, which inlines a deterministic
  value, so `toUnit` read its input about 116 times. Binding the input once fixed it in the held
  round-2 change, which the owner discarded.
- **Measured (Phase 11, 2026-12-02)**: the second cause alone still crosses the limit. With one scale,
  `toQuantity('g')` over stored quantities generated 2.7 MB of code that failed to compile ("Code
  grows beyond 64 KB"), and Spark ran it interpreted. A comparison after a conversion failed in the
  same way. Binding the quantity once brings every conversion measured to under 12 KB, with no method
  above 502 bytes. The fix is applied, and a guard test fails if a conversion falls back
  (`evidence/README.md`).

## R18. One scale simplifies search

- **Decision**: A numeric search value and a quantity search value are matched from the same
  eight-place System.Decimal value. `NumericMatchingSupport.systemValue` and `annotationRange` give
  the same number, and the boundary raising of `onTheSystemScale` works at eight places.
- **Rationale**: R12. A search for `0.0000002` now has the range of `0.0000002`, not of `0.000000`,
  so numeric search results change for values with a seventh or eighth digit.
