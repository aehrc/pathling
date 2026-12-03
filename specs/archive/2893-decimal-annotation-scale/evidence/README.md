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
[ADR-0009](../../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md). The measurements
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

## Generated code in unit conversion (R17, Phase 11, 2026-12-02)

Measured with `debug.codegenStringSeq` over the executed plan, in
`QuantityCollectionTest.unitConversionStaysWithinWholeStageCodegen`, over the stored fixtures
without and with canonical annotations (Spark 4.1.0). Source is the generated Java in characters,
method is the largest method's bytecode in bytes, and `-1` means the code did not compile ("Code
grows beyond 64 KB"), so whole-stage codegen was disabled for the plan and Spark ran it interpreted.
Each expression produced one whole-stage subtree.

| Expression                                            | Before: source, method | After: source, method |
| ----------------------------------------------------- | ---------------------- | --------------------- |
| `value.ofType(Quantity).toQuantity('g')`              | 2.70 MB, -1 (fallback) | 7.4 KB, 502           |
| `'1.0000001 \'g\''.toQuantity().toQuantity('mg')`     | 750 KB, 48909          | 4.5 KB, 219           |
| text parsed per row, `.toQuantity().toQuantity('g')`  | 782 KB, 54154          | 6.8 KB, 418           |
| `value.ofType(Quantity).toQuantity('mg') = 1500 'mg'` | 7.4 KB, 502            | 7.4 KB, 502           |
| `value.ofType(Quantity).toQuantity('mg') > 1 'g'`     | 3.53 MB, -1 (fallback) | 7.4 KB, 502           |
| `value.ofType(Quantity).convertsToQuantity('mg')`     | 300 KB, 18535          | unchanged (not fixed) |

The figures are for the stored fixtures. The annotated ones are within 10% of them, and the results
of both are the same. So removing the two-scale choice (R12) did not remove the fallback. `let`
inlining a deterministic quantity in `QuantityValue.toUnit` caused it on its own, and binding the
quantity once with `element_at(transform(array(q), ...), 1)` (T054) fixes it. The guard fails on
four of its five expressions without the fix. It asserts that every stage compiles and that its
largest method stays within 8000 bytes, the largest the JVM compiles to native code. Two of the
expressions compiled before the fix, but their methods of about 50 KB were close to the 64 KB limit
and too large to be compiled to native code. `convertsToQuantity(unit)` compiles but is above
8000 bytes. It does not use `toUnit` and is out of scope here, so it may be a follow-up.

The "after" figures are small partly because the conversion moved out of the generated code. Spark's
`transform` (`ArrayTransform`) is `CodegenFallback` in Spark 4.1.0, so the body of the binding
lambda, the whole conversion, is interpreted on every row, for a plain stored quantity too, which
was compiled before. The fix keeps the surrounding stage compiled, not the conversion. Its cost is
not measured; binding without `transform`, for example with Spark's `With`, is a candidate of
#2889.

After the fix, a `install -pl library-runtime -am` log has one codegen fallback, down from two. The
`library-api` one, a `toQuantity` plan logged while `LocalTerminologyRelationsTest` was running, is
gone. The one left is an expression codegen error that `SafeProjection` reports in
`NarrowEncoderDecodingTest.fieldSharingANameButNotATypeFails` (encoders). That test sets out to
decode a field whose type does not match (`IntegerType` from a string) and expects it to fail. Its
log had been attributed to `ResolveOrNoneTest`. Nothing under `encoders/src/main` has changed on
this branch, so the fallback predates it.
