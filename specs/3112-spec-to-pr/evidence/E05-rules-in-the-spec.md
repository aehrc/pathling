# E05: The rules the spec sets for tests

- **Claim:** The #2884 spec states two rules and one final task that bear on this problem.
- **Status:** verified (quotations)
- **Source:** `specs/2884-schema-check-invalid-as-empty/` on `origin/issue/2884-sync` at `ea01f16c28`.
- **Quotations:**
    - `tasks.md`, header: "Every test runs under both `spark.sql.ansi.enabled` settings. Changes to YAML conformance, FHIRPath-layer and SQL on FHIR expectations need owner approval before they are committed; those tasks say "owner approval"."
    - `plan.md`: "Test-expectation approval: changing YAML, FHIRPath-layer and SQL on FHIR expectations needs owner approval. The tasks that do so are marked."
    - `tasks.md`, T048 (final phase, once per spec): "Run every core suite, the YAML conformance suites and the SQL on FHIR compliance suite under both ANSI settings (`-Dpathling.test.ansiEnabled=false` for the second), with primitive metadata stored and not stored where a suite takes the option, and the Python and R suites through `scripts/mvn-isolated.sh`".
- **Does not show:** any rule that a full build must run before each slice's pull request. That practice is reported in E08 and is not written in the spec. Whether other specs carry the same rules.
