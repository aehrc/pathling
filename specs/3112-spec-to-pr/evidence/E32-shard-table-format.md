# E32: A shard is a set of class paths to include or exclude, and can name one class

- **Claim:** `.github/test-shards.json` on `origin/issue/2884` lists, per module, shards with an `include` and/or `exclude` path. `terminology` has a shard that includes the single file `FhirTerminologyImporterTest.java`. `fhirpath` has two shards: `au/csiro/pathling/fhirpath/` and everything else. The workflow turns a shard into Surefire include and exclude files passed as `SHARD_ARGS` (`test.yml` lines 265–297), and its comment says these "add to" the module's own configuration.
- **Status:** verified (unreviewed), requested by the round 3 solver, run by the orchestrator 2026-12-08
- **Source:** `origin/issue/2884` at `b52e05112f`
- **How to check:** `git show origin/issue/2884:.github/test-shards.json`
- **Does not show:** whether a shard that includes `FhirViewShareableComplianceTest` would run it, given that `fhirpath/pom.xml` excludes that class from the default test execution (E06). This has to be tried.
