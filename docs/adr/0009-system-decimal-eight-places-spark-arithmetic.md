# System.Decimal holds eight fractional digits

System.Decimal, the engine's type for FHIRPath `Decimal`, is `DECIMAL(38,8)`,
the type of the Parquet on FHIR numeric annotation. Stored decimals, literals,
comparison and equality, and canonical quantities all use the one eight-place
value, so the engine no longer keeps a six-place value beside the stored
eight-place one. A value with more fractional digits is rounded to eight, half
away from zero. How arithmetic computes on it is decided by
[ADR-0016](0016-decimal-arithmetic-uses-sparks-operators.md).

The specification fixes eight places for both the numeric annotation
(aehrc/parquet-on-fhir#6) and the input of the canonical quantity
(aehrc/parquet-on-fhir#16). #2893 first kept System.Decimal at `DECIMAL(38,6)`
under an eight-place annotation, and that is what made the two scales coexist.

## Considered options

- **Keep System.Decimal at `DECIMAL(38,6)` under the eight-place annotation**
  (the first implementation of #2893). Rejected: every decimal then has two
  values, and the engine must decide which one each operation uses. Text was
  rounded twice, through eight places to six. Canonical forms were carried at
  eight places but recomputed at six, so results depended on whether an
  annotation was present (a union of System quantities counted 2 with the
  canonical annotation and 1 without), against ADR-0003, and
  `valueQuantity.toQuantity() = valueQuantity` was false. Choosing between the
  carried and the recomputed forms also needed conditional expressions that
  pushed generated code past the 64 KB method limit.
- **Store eight places, but compute every canonical form from six.** Rejected:
  the specification computes the canonical value from the eight-place value
  (aehrc/parquet-on-fhir#16), so the stored canonical annotations would not
  conform.
- **Propose that the specification return to six places.** Rejected: it would
  withdraw aehrc/parquet-on-fhir#6 and #16, which Pathling proposed. The
  narrowing is Spark's rule, which SQL Server and Hive share, but not one that
  DuckDB, Trino, Snowflake or PostgreSQL impose; and an engine that follows
  FHIRPath needs eight places.

## Consequences

Values, literals and comparisons keep eight fractional digits. A decimal
literal may have up to eight fractional digits. A decimal reaches a caller as
`decimal(38,8)` through `fhirPathToColumn` and `$fhirpath`; a view outputs a
decimal column as text whatever its declared type, so a view's columns do not
change type, though a computed decimal's text may show up to eight fractional
digits. The canonical form of a stored
quantity and of a System quantity agree, so carried and recomputed canonical
forms cannot diverge, and text is rounded once.

System.Decimal holds 30 integer digits instead of 32, so a stored, decoded or
computed value of 10^30 or more is empty, and a decimal or quantity literal of
10^30 or more is an error. Both limits are above FHIRPath's 20 integer digits and
FHIR R5's 18 significant digits.

The amendment of 2026-12-01 to ADR-0003 is superseded in part by this
decision. The annotation was always stored at eight places; that amendment had
the engine narrow the stored value to six places when reading it, and that
narrowing is what this decision removes.

## Decisions recorded at review

The owner made or confirmed these decisions on 2026-12-07, at the review of #3046. Each stands
unless challenged. To challenge one, comment on its row in the pull request, or open an issue
citing its ID. A decision that is reversed gets a new dated row, and the old row is marked
superseded. D1 and D7 concern arithmetic, which is now decided by ADR-0016. D2
was settled on 2026-12-07, when Parquet on FHIR adopted rounding half away from
zero (aehrc/parquet-on-fhir#18).

| ID  | Decision                                                                                                                                                                                                              | Example                                                                                                                                         | Rejected                                                       | Pinned by                                                     |
| --- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- | ------------------------------------------------------------- |
| D1  | 11.0.0 ships with Spark's arithmetic precision. Exact arithmetic is #3050.                                                                                                                                            | `0.00000001 + 0` is `0`; `1.2 / 1.8` is `0.66666700`                                                                                            | Holding the release for #3050                                  | `DecimalArithmeticPrecisionTest`                              |
| D2  | The annotation rounds half away from zero where the specification says half-even. aehrc/parquet-on-fhir#17 is settled before the release is cut; if it is rejected, the annotation moves to half-even before release. | `1.123456785` is stored as `1.12345679`; the specification gives `1.12345678`                                                                   | Shipping half-up whatever the outcome; moving to half-even now | `DecimalNumericKindTest`                                      |
| D3  | A quantity literal with more than eight fractional digits is an error.                                                                                                                                                | `1.000000001 'g'`                                                                                                                               | Rounding it to `1.00000000 'g'`                                | `QuantityNumericAnnotationTest`                               |
| D4  | `convertsToDecimal()` and `convertsToQuantity()` are true only where the conversion gives a value.                                                                                                                    | `(100000000000000000000000000000 'km').convertsToQuantity('nm')` is `false`                                                                     | True for any well-formed input                                 | `ConversionFunctionsDslTest`, `QuantityNumericAnnotationTest` |
| D5  | A unit conversion whose result is out of range is empty.                                                                                                                                                              | `(100000000000000000000000000000 'km').toQuantity('nm')` is empty                                                                               | A quantity with no value                                       | `QuantityNumericAnnotationTest`                               |
| D6  | A decimal column of a view stays a string column.                                                                                                                                                                     | A column `position.latitude` declared `decimal` is a `string` column holding `1.12345678`, and one of `position.latitude + 0` holds `1.1234568` | A `decimal(38,8)` column                                       | `SystemDecimalUsersTest`, `AnsiTypeHintingTest`               |
| D7  | Integer division keeps eight fractional digits.                                                                                                                                                                       | `1 / 3` is `0.33333333`, where it was `0.333333333333`                                                                                          | Keeping twelve                                                 | `DecimalArithmeticPrecisionTest`                              |
