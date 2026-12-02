# Evidence

The measurements behind the decisions in `research.md`. Both probes were run on 2026-12-01, with
Spark 4.1.1 (`spark-sql`, default configuration, so `spark.sql.decimalOperations.allowPrecisionLoss`
is true) and DuckDB 1.5.2.

| Script                             | Run with                                                        |
| ---------------------------------- | --------------------------------------------------------------- |
| `spark_decimal_probe.sql`          | `spark-sql -S -f spark_decimal_probe.sql`                       |
| `duckdb_decimal_probe.sql`         | `duckdb < duckdb_decimal_probe.sql`                             |
| `spark_operand_types_probe.sql`    | `spark-sql -S -f spark_operand_types_probe.sql` (2026-12-02)    |
| `spark_literal_operands_probe.sql` | `spark-sql -S -f spark_literal_operands_probe.sql` (2026-12-02) |

## Spark

| Probe                                         | Result                   |
| --------------------------------------------- | ------------------------ |
| `(38,8) + (38,8)`, `(38,8) - (38,8)`          | `decimal(38,7)`          |
| `(38,8) * (38,8)`, `(38,8) / (38,8)`          | `decimal(38,6)`          |
| `(38,6)` with `+`, `*`, `/`                   | `decimal(38,6)`          |
| `0.00000001 * 0.5` at `(38,8)`                | `0.000000`               |
| `0.00000001 / 2` at `(38,8)`                  | `0.000000`               |
| `try_cast('0.000000005' AS DECIMAL(38,8))`    | `0.00000001`             |
| `try_cast('-0.000000005' AS DECIMAL(38,8))`   | `-0.00000001`            |
| `try_cast('1.123456785' AS DECIMAL(38,8))`    | `1.12345679`             |
| `0.1234565` at `(38,8)`, narrowed to `(38,6)` | `0.123457`               |
| `'0.123456495'` via `(38,8)` to `(38,6)`      | `0.123457`               |
| `'0.123456495'` directly to `(38,6)`          | `0.123456`               |
| 31 integer digits to `(38,8)`                 | `NULL`                   |
| 30 integer digits to `(38,8)`                 | the value                |
| 30 nines `.999999995` to `(38,8)`             | `NULL` (the carry)       |
| `'0e35'`, `'0e40'` to `(38,8)`                | `0.00000000`, `NULL`     |
| `'1e-9'` to `(38,8)`                          | `0.00000000`             |
| `bround(0.000000005 :: DECIMAL(38,9), 8)`     | `0.00000000` (half-even) |
| `typeof(bround('0.000000005', 8))`            | `double`                 |

What it shows:

- At `DECIMAL(38,8)` Spark narrows arithmetic results to 7 or 6 fractional digits, so a
  System.Decimal of `(38,8)` would not give eight-digit arithmetic. At `(38,6)` nothing is narrowed.
- A cast from text, and a narrowing cast between decimals, both round half away from zero.
- The double rounding of `0.123456495` is real: through eight places it gives `0.123457`.
- Half-even is available from a decimal (`bround`), but text given to `bround` becomes a double, so
  an exact half-even decoding of text is not a native expression.

## DuckDB

| Probe                           | Result           |
| ------------------------------- | ---------------- |
| `(38,8) + (38,8)`               | `DECIMAL(38,8)`  |
| `(38,8) * (38,8)`               | `DECIMAL(38,16)` |
| `(38,8) / (38,8)`               | `DOUBLE`         |
| `'0.000000005'::DECIMAL(38,8)`  | `0.00000001`     |
| `'-0.000000005'::DECIMAL(38,8)` | `-0.00000001`    |
| `'1.123456785'::DECIMAL(38,8)`  | `1.12345679`     |

What it shows: the narrowing is Spark's rule, not SQL's, but the half-up cast from text is common
to both.

## System.Decimal at eight places (ADR-0009, 2026-12-02)

The two-scale design that the probes above support was replaced by
[ADR-0009](../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md). The measurements
behind that decision (operand-cast arithmetic, a custom Catalyst multiply, the range at `(38,8)`,
codegen growth, and benchmarks locally and on Databricks with and without Photon) are kept in the
project home, at `<project home>/shared/2893-decimal-arithmetic-evidence/README.md`, because their
Databricks job definitions name a personal workspace. Their conclusions:

- Spark's own operators at `(38,8)`: `x + 0`, `x * 1` and `x / 1` (all operands `(38,8)`) change a
  value with a nonzero seventh or eighth fractional digit.
- At `(38,8)` a result of `1e30` or more is null, where `(38,6)` held 32 integer digits.
- Casting operands narrower keeps eight places only within about 20 integer digits, and grows the
  analysed expression tree about fourfold per chained `*`. A custom Catalyst expression is exact and
  fastest on the JVM, but Photon cannot run it. Both are deferred to #3050 and #3051.
- Spark's `MINIMUM_ADJUSTED_SCALE = 6` is a constant at v4.3.0; SPARK-26664 is unresolved.

`spark_operand_types_probe.sql` (Spark 4.1.1, 2026-12-02) adds the result types when the other
operand is not `(38,8)`, as it would be if Pathling typed a decimal literal by its own digits and
an integer as `INT`. Pathling does neither (below), so the rows with a literal or an integer operand
show what Spark would do, not what Pathling does:

| Expression, `x` at `(38,8)`         | Result type      | Value                         |
| ----------------------------------- | ---------------- | ----------------------------- |
| `x + y`, `x - y` (`y` at `(38,8)`)  | `decimal(38,7)`  |                               |
| `x * y`, `x / y`                    | `decimal(38,6)`  |                               |
| `x % y`                             | `decimal(38,8)`  |                               |
| `x + 1` (integer)                   | `decimal(38,7)`  |                               |
| `x * 2` (integer)                   | `decimal(38,6)`  | `1.12345679 * 2 = 2.246914`   |
| `x / 2` (integer)                   | `decimal(38,8)`  | `1.12345679 / 2 = 0.56172840` |
| `x + 0.5` (literal, `decimal(1,1)`) | `decimal(38,7)`  |                               |
| `x * 1.5` (literal, `decimal(2,1)`) | `decimal(38,6)`  |                               |
| `x / 1.5` (literal, `decimal(2,1)`) | `decimal(38,7)`  |                               |
| `1.2 / 1.8` (two literals)          | `decimal(8,6)`   | `0.666667`                    |
| `1 / x` (raw `INT` numerator)       | `decimal(38,20)` |                               |
| `x / 3` (integer)                   | `decimal(38,8)`  | `0.33333333`                  |

Pathling does not divide by a raw `INT` numerator: `IntegerCollection` casts an integer numerator
to System.Decimal first, so `1 / x` is `(38,8) / (38,8)`, `decimal(38,6)`, and that result is not
cast back to System.Decimal today (`IntegerCollection.java:229-235`).

`spark_literal_operands_probe.sql` (Spark 4.1.1, 2026-12-02) is the worked example of the owner's
decision that every decimal operand, literal included, is `DECIMAL(38,8)`, with an integer operand
both kept as an integer and converted to `(38,8)`. The owner chose conversion (OQ1 in
`expectation-changes.md`, reading B), which is what `MathOperator` already does by unifying its
operands, as the specification's `5 + 10.0` example requires. So every operand of Pathling's decimal
arithmetic is `(38,8)`, and each operator has one precision: `+` and `-` seven places, `*` and `/`
six, `mod` eight. Measured, `position.latitude / 3` keeps six places, and with `x = 1.12345678`,
`x / 2` is `0.56172800`.
