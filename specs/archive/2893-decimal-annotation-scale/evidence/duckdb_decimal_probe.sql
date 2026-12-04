-- DuckDB: the result types of decimal arithmetic at DECIMAL(38,8), and the rounding of a cast
-- from text. Run with: duckdb < duckdb_decimal_probe.sql
SELECT typeof(1::DECIMAL(38,8) + 1::DECIMAL(38,8)) AS add_type,
       typeof(1::DECIMAL(38,8) * 1::DECIMAL(38,8)) AS mul_type,
       typeof(1::DECIMAL(38,8) / 1::DECIMAL(38,8)) AS div_type;
SELECT '0.000000005'::DECIMAL(38,8) AS tie_pos, '-0.000000005'::DECIMAL(38,8) AS tie_neg,
       '1.123456785'::DECIMAL(38,8) AS tie_mid;
