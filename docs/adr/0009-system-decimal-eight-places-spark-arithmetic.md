# System.Decimal holds eight fractional digits; arithmetic follows Spark

System.Decimal, the engine's type for FHIRPath `Decimal`, is `DECIMAL(38,8)`,
the type of the Parquet on FHIR numeric annotation. Stored decimals, literals,
comparison and equality, and canonical quantities all use the one eight-place
value, so the engine no longer keeps a six-place value beside the stored
eight-place one. Arithmetic uses Spark's own decimal operators, and their
result types are accepted as they are: Spark keeps at least six fractional
digits when a result would need more than 38 digits, so the precision depends
on the operator. A decimal literal and a stored or computed decimal are all
`DECIMAL(38,8)`, and an integer operand of decimal arithmetic is promoted to it
first, so with any decimal operand `+` and `-` keep seven fractional digits,
`*` and `/` six, and `mod` eight, rounded half away from zero, before the result
is cast back to System.Decimal. The division of two integers converts only its
numerator and keeps eight places (`1 / 3` is `0.33333333`). This is a
documented deviation from FHIRPath, which requires eight digits, until #3050
("Make FHIRPath decimal arithmetic exact at eight fractional digits") makes the
arithmetic exact.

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
- **Make arithmetic exact now**, by casting operands narrower before each
  operation or with custom Catalyst expressions. Deferred to #3050. Operand
  casts stay in Photon but are exact only within integer-digit limits, and grow
  the expression tree about fourfold per chained `*`. Custom expressions are
  exact over the whole range and faster than Spark's operators on the JVM, but
  Photon cannot run them (#3051, "Evaluate FHIRPath and views in Photon").
- **Leave the session setting `spark.sql.decimalOperations.allowPrecisionLoss`
  to the user, or wait for SPARK-26664**, which would make Spark's minimum scale
  configurable. Rejected: both are session-wide settings that Pathling does not
  own. Disabling precision loss also breaks division at `DECIMAL(38,8)`, and
  SPARK-26664 is unresolved and absent from Spark 4.3.0.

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

Arithmetic results other than `mod` and integer division carry fewer digits
than their operands: `x + 0 = x` and `x * 1 = x` are false when `x` has a
nonzero seventh or eighth fractional digit,
and a column computed from a value can disagree with the value in its last
digits. The documentation states the precision of each operator, tests pin it,
and FHIRPath conformance cases that need eight-place arithmetic are excluded.
When #3050 makes arithmetic exact, those tests and exclusions change, and
arithmetic results change in their seventh and eighth digits; nothing else
changes.

Arithmetic stays within Spark's built-in expressions, so it adds no fallback
from Photon.

The amendment of 2026-12-01 to ADR-0003 is superseded in part by this
decision. The annotation was always stored at eight places; that amendment had
the engine narrow the stored value to six places when reading it, and that
narrowing is what this decision removes.
