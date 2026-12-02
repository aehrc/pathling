-- Result types of Spark's decimal operators when one operand is System.Decimal at DECIMAL(38,8)
-- and the other is System.Decimal, an integer, or a decimal literal typed by its own digits, as
-- Pathling types a FHIRPath decimal literal (lit(BigDecimal)). Run with: spark-sql -S -f <this file>
SELECT typeof(x + y), typeof(x * y), typeof(x / y), typeof(x % y)
  FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x, CAST(1 AS DECIMAL(38,8)) y);
SELECT typeof(x + 1), typeof(x * 2), typeof(x / 2), x / 2, x * 2
  FROM (SELECT CAST(1.12345679 AS DECIMAL(38,8)) x);
SELECT typeof(x + 0.5BD), typeof(x * 1.5BD), typeof(x / 1.5BD)
  FROM (SELECT CAST(1.12345679 AS DECIMAL(38,8)) x);
SELECT typeof(1.2BD / 1.8BD), 1.2BD / 1.8BD;
SELECT typeof(CAST(1 AS INT) / CAST(3 AS DECIMAL(38,8))),
       typeof(CAST(1 AS DECIMAL(38,8)) / CAST(3 AS INT)),
       CAST(1 AS DECIMAL(38,8)) / CAST(3 AS INT);
