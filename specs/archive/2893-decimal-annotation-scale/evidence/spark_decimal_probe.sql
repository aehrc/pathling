-- Spark: the result types of decimal arithmetic at DECIMAL(38,8) and DECIMAL(38,6), and the
-- rounding of a cast from text. Run with: spark-sql -S -f spark_decimal_probe.sql
SELECT 'add (38,8)' AS probe, typeof(CAST(1 AS DECIMAL(38,8)) + CAST(1 AS DECIMAL(38,8))) AS result;
SELECT 'sub (38,8)', typeof(CAST(1 AS DECIMAL(38,8)) - CAST(1 AS DECIMAL(38,8)));
SELECT 'mul (38,8)', typeof(CAST(1 AS DECIMAL(38,8)) * CAST(1 AS DECIMAL(38,8)));
SELECT 'div (38,8)', typeof(CAST(1 AS DECIMAL(38,8)) / CAST(1 AS DECIMAL(38,8)));
SELECT 'add (38,6)', typeof(CAST(1 AS DECIMAL(38,6)) + CAST(1 AS DECIMAL(38,6)));
SELECT 'mul (38,6)', typeof(CAST(1 AS DECIMAL(38,6)) * CAST(1 AS DECIMAL(38,6)));
SELECT 'div (38,6)', typeof(CAST(1 AS DECIMAL(38,6)) / CAST(1 AS DECIMAL(38,6)));
-- Eight-digit arithmetic is lost at (38,8): 0.00000001 * 0.5 and 0.00000001 / 2.
SELECT 'mul value', CAST('0.00000001' AS DECIMAL(38,8)) * CAST('0.5' AS DECIMAL(38,8));
SELECT 'div value', CAST('0.00000001' AS DECIMAL(38,8)) / CAST('2' AS DECIMAL(38,8));
-- A cast from text rounds half away from zero.
SELECT 'cast tie +', try_cast('0.000000005' AS DECIMAL(38,8));
SELECT 'cast tie -', try_cast('-0.000000005' AS DECIMAL(38,8));
SELECT 'cast 1.123456785', try_cast('1.123456785' AS DECIMAL(38,8));
-- Narrowing a decimal rounds half away from zero too.
SELECT 'narrow 0.1234565', try_cast(CAST('0.1234565' AS DECIMAL(38,8)) AS DECIMAL(38,6));
-- Double rounding: text to (38,8) to (38,6), against text to (38,6).
SELECT 'double 0.123456495', try_cast(try_cast('0.123456495' AS DECIMAL(38,8)) AS DECIMAL(38,6)),
  try_cast('0.123456495' AS DECIMAL(38,6));
-- Range: 31 integer digits do not fit (38,8), and a carry can push a value out of it.
SELECT 'range 31 digits', try_cast('1234567890123456789012345678901' AS DECIMAL(38,8));
SELECT 'range 30 digits', try_cast('123456789012345678901234567890' AS DECIMAL(38,8));
SELECT 'carry', try_cast('999999999999999999999999999999.999999995' AS DECIMAL(38,8));
-- A zero with an exponent, and an exponent below the scale.
SELECT 'zero 0e35 / 0e40', try_cast('0e35' AS DECIMAL(38,8)), try_cast('0e40' AS DECIMAL(38,8));
SELECT 'exponent 1e-9', try_cast('1e-9' AS DECIMAL(38,8));
-- bround is half-even on a decimal, but takes text as a double.
SELECT 'bround decimal', bround(CAST('0.000000005' AS DECIMAL(38,9)), 8);
SELECT 'bround text type', typeof(bround('0.000000005', 8));
