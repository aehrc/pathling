# Quickstart: seeing the behaviour end to end

Each scenario reads fixtures of the shared corpus in `io/src/test/resources/nonconformant/` and runs
under both `spark.sql.ansi.enabled` settings. Build first with `mvn install -pl library-runtime -am`.

1. **A schema that does not comply fails early.** Encode `schema/` files, for example a Patient batch
   with `"multipleBirthInteger": "5"`. The read fails before any row is stored, naming `Patient`,
   `multipleBirthInteger`, `integer (inferred as bigint or a decimal of scale 0)` expected and `string` found. Reading Observation from
   `schema/mixed-patient-observation.ndjson` succeeds (US1).
2. **Stored data from another tool.** Read a Parquet table with an added `_rescued_data` column. The
   read fails. Select the FHIR columns into a view, read that, and it succeeds (US1, FR-006).
3. **Empty content.** Encode `empty/`, where `active` is `null` in every row. The load succeeds and
   `active.exists()` is false for every Patient (US1).
4. **Invalid values are elements.** On the directly written Patient with `birthDate` `2020-02-30`,
   `birthDate.exists()` is true, `birthDate > @2000-01-01` is empty, `birthDate.toString()` is empty,
   and a SQL on FHIR column selecting `birthDate` is NULL. On a directly written decimal with the stored
   text `1.50`, a SQL on FHIR column gives `1.50` and `toString()` gives `1.5`. The answers are the same
   with annotations and without them (US5, SC-004). Written to JSON, that decimal gives `1.50`, and a
   stored `abc` is left out, with its id and extensions still written (US3, FR-010a, R39).
5. **Values the check cannot see.** Encode `values/`. The load succeeds; `99999999999` for an integer is
   absent and `""` beside string content is stored as `""` (`empty-strings.ndjson`, US3).
6. **JSON and XML agree.** Encode `parity/` in both formats. The stored data is equal, decimals equal in
   value (SC-005).
7. **Null positions.** Encode `values/` with primitive metadata stored and again without it. In both,
   `given: ["Ann", null, "Peter"]` gives `given.count()` 2 and `given[1]` `"Peter"`, and a view with
   `forEach` over `given` gives two rows. For `given: [null, "Bob"]` beside
   `_given: [{"extension": [...]}, null]`, `given.count()` is 2 and `given[1]` is `"Bob"` with metadata
   stored, and `given.count()` is 1 and `given[0]` is `"Bob"` without it (US4).
8. **Documentation.** The "Conformance" section of `site/docs/libraries/io/schema.md` states the rule,
   the exceptions and the divergences, with an example of each (US2).
