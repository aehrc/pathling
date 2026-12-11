# Decimal arithmetic uses Spark's decimal operators

FHIRPath's `+`, `-`, `*`, `/` and `mod` on decimals use Spark's decimal
operators on System.Decimal's `DECIMAL(38,8)`
([ADR-0009](0009-system-decimal-eight-places-spark-arithmetic.md)), with the
scale Spark gives their result. Where a result would need more than 38 digits,
Spark reduces its scale, to six places at least. The owner chose this for
simplicity on 2026-12-07, at the review of #3046 (ADR-0009, D1).

## Considered options

- **Cast the operands before each operation**, so that Spark keeps eight
  places. Rejected for now: it is exact only within limits on the integer
  digits, and grows the expression about fourfold for each chained `*`.
- **Custom Catalyst expressions.** Rejected: Photon cannot run them (#3051,
  "Evaluate FHIRPath and views in Photon").
- **Turn off `spark.sql.decimalOperations.allowPrecisionLoss`.** Rejected: the
  session setting is not Pathling's to set, and with it off, division at
  `DECIMAL(38,8)` fails.
- **Make the minimum scale configurable in Spark.** Not available:
  [SPARK-26664](https://issues.apache.org/jira/browse/SPARK-26664), which would
  allow it, is unresolved. Contributing it would remove the cost without either
  rejected option.

[#3050](https://github.com/aehrc/pathling/issues/3050), "Make FHIRPath decimal
arithmetic exact at eight fractional digits", reassesses this decision.

## Consequences

Arithmetic can keep fewer than eight fractional digits. This departs from
FHIRPath and is accepted as a cost of this decision:
[DEV-16](../deviations.md#dev-16-decimal-arithmetic-keeps-fewer-than-eight-fractional-digits),
decimal arithmetic keeps fewer than eight fractional digits.
