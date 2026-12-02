-- The worked example of the owner decision of 2026-12-02 (c): every decimal operand, stored,
-- computed, literal or converted, is System.Decimal at DECIMAL(38,8). x = 1.12345678.
-- Reading A: an integer operand of decimal arithmetic stays INT.
-- Reading B: an integer operand is implicitly converted to Decimal, so it is DECIMAL(38,8) too.
-- Each result is then cast back to DECIMAL(38,8), as Pathling does. Run with: spark-sql -S -f <this file>
SELECT 'x * 1.0' e, typeof(x * l10) t, CAST(x * l10 AS DECIMAL(38,8)) v FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x, CAST(1.0 AS DECIMAL(38,8)) l10)
UNION ALL SELECT 'x / 1.5', typeof(x / l15), CAST(x / l15 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x, CAST(1.5 AS DECIMAL(38,8)) l15)
UNION ALL SELECT 'x + 0.0', typeof(x + l0), CAST(x + l0 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x, CAST(0.0 AS DECIMAL(38,8)) l0)
UNION ALL SELECT 'x mod 0.3', typeof(x % l3), CAST(x % l3 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x, CAST(0.3 AS DECIMAL(38,8)) l3)
UNION ALL SELECT 'A: x * 2', typeof(x * 2), CAST(x * 2 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x)
UNION ALL SELECT 'A: x / 2', typeof(x / 2), CAST(x / 2 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x)
UNION ALL SELECT 'A: x + 1', typeof(x + 1), CAST(x + 1 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x)
UNION ALL SELECT 'A: x / 3', typeof(x / 3), CAST(x / 3 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x)
UNION ALL SELECT 'A: 1 / 3 (numerator cast)', typeof(CAST(1 AS DECIMAL(38,8)) / 3), CAST(CAST(1 AS DECIMAL(38,8)) / 3 AS DECIMAL(38,8))
UNION ALL SELECT 'B: x * 2', typeof(x * i2), CAST(x * i2 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x, CAST(2 AS DECIMAL(38,8)) i2)
UNION ALL SELECT 'B: x / 2', typeof(x / i2), CAST(x / i2 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x, CAST(2 AS DECIMAL(38,8)) i2)
UNION ALL SELECT 'B: x + 1', typeof(x + i1), CAST(x + i1 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x, CAST(1 AS DECIMAL(38,8)) i1)
UNION ALL SELECT 'B: x / 3', typeof(x / i3), CAST(x / i3 AS DECIMAL(38,8)) FROM (SELECT CAST(1.12345678 AS DECIMAL(38,8)) x, CAST(3 AS DECIMAL(38,8)) i3)
UNION ALL SELECT 'B: 1 / 3', typeof(CAST(1 AS DECIMAL(38,8)) / CAST(3 AS DECIMAL(38,8))), CAST(CAST(1 AS DECIMAL(38,8)) / CAST(3 AS DECIMAL(38,8)) AS DECIMAL(38,8))
UNION ALL SELECT '1.2 / 1.8 (both literals at 38,8)', typeof(a / b), CAST(a / b AS DECIMAL(38,8)) FROM (SELECT CAST(1.2 AS DECIMAL(38,8)) a, CAST(1.8 AS DECIMAL(38,8)) b);
