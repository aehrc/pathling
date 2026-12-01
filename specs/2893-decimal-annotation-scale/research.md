# Research: Decimal annotation at eight fractional digits

Each entry records a resolved question. The measurements cited are in `evidence/README.md`.

## R1. System.Decimal stays `DECIMAL(38,6)`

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

- **Decision**: `DecimalNumericKind` holds the annotation's precision (38), scale (8), integer digits
  (30) and type. `SystemDecimal` keeps System.Decimal's, and its javadoc stops calling it the
  annotation's type.
- **Rationale**: The annotation's type is a fact of the storage layout, and `fhir-schema` owns the
  layout. The kind is its only user. `LayoutFields` holds names, not types.
- **Alternatives considered**: `SystemDecimal` in `utilities`. Rejected: it is the engine's type,
  and putting the layout's type beside it invites confusing the two. `LayoutFields`. Rejected: no
  other type lives there.

## R6. The `BigDecimal` mirror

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

- **Decision**: No code. `read` narrows any stored decimal annotation with `try_cast`, so a `(38,6)`
  annotation from a pre-release build is still read. The documentation says results over such data
  are unsupported.
- **Rationale**: The resolver chooses the stored annotation or the computed one once per schema, so a
  table never mixes the two types in one expression. No release wrote `(38,6)` annotations.
- **Alternatives considered**: Migration, or rejecting the old type. Rejected: nothing to migrate.

## R9. Decimal literals are unchanged

- **Decision**: `DecimalCollection`'s literal handling stays.
- **Rationale**: A literal with more than six fractional digits is already an error
  (`DecimalCollection.java:153`), so no literal is rounded and the eight-place route changes nothing
  for its fraction. Its integer range stays at System.Decimal's 32 digits, because a literal is not
  stored text. The #2144 conformance exclusions stay.

## R10. Test strategy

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
