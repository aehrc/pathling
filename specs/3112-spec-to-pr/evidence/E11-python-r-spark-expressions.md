# E11: Spark expressions built by the Python and R libraries

- **Claim:** The Python and R libraries build few Spark expressions of their own, and none found is sensitive to the ANSI setting.
- **Status:** verified by a text search, not by a full review.
- **Source:** `origin/issue/2884-sync` at `ea01f16c28`.
- **Found:** Python `coding.py`, `functions.py`, `udfs.py` use `lit` and `struct`. Python CLI: `cli/fhirpath.py` casts a result column to string; `cli/terminology.py` uses `struct`, `lit`, `explode_outer`; `cli/import_terminology.py` filters and sorts; `cli/run.py` has a `spark.sql` aggregate. R builds SQL fragments for user-defined function calls and array literals for use inside `mutate`.
- **How to check:** `git grep -n -E "pyspark\.sql\.functions|\.cast\(|expr\(|selectExpr|spark\.sql\(" -- lib/python/pathling`, and the equivalent for `lib/R/R`.
- **Does not show:** expressions built through operators or indexing on columns, which a text search cannot find.
