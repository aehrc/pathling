# Evidence

The measurements behind the decisions in `research.md`. Both probes were run on 2026-12-01, with
Spark 4.1.1 (`spark-sql`, default configuration, so `spark.sql.decimalOperations.allowPrecisionLoss`
is true) and DuckDB 1.5.2.

| Script                     | Run with                                  |
| -------------------------- | ----------------------------------------- |
| `spark_decimal_probe.sql`  | `spark-sql -S -f spark_decimal_probe.sql` |
| `duckdb_decimal_probe.sql` | `duckdb < duckdb_decimal_probe.sql`       |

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
