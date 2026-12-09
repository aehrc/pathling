# E38: Python and R test sessions run with Spark's default ANSI setting, which is on in the Spark version used

- **Claim:** `pom.xml` on `origin/issue/2884` sets `pathling.sparkVersion` to 4.1.0. Nothing under `lib/python` or `lib/R` mentions `spark.sql.ansi`. Spark 4 enables ANSI mode by default, so the Python and R suites run with ANSI on.
- **Status:** the two repository facts are verified (unreviewed), requested by the round 4 solver, run by the orchestrator 2026-12-08; the Spark default is stated from general knowledge and was not looked up.
- **How to check:** `git grep -n -E "<pathling.sparkVersion>|spark\.sql\.ansi" origin/issue/2884 -- pom.xml lib/python lib/R`
- **Does not show:** whether a test session sets the option some other way.
