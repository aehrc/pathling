# E44: The compliance class runs and gates when named with `-Dtest`, under both ANSI settings; it cannot be selected by a CI shard

- **Claim:** In the measurement worktree at `b52e05112f`, `scripts/mvn-isolated.sh --batch-mode test -pl fhirpath -Dtest=FhirViewShareableComplianceTest` ran 124 tests with 0 failures in 29 s, and the same command with `-Dpathling.test.ansiEnabled=false` ran 124 tests with 0 failures in 28 s; the Surefire report of the second run shows the property as `false`. A CI shard cannot select the class: shards pass Surefire include and exclude files, which the workflow's own comment says "add to the patterns configured in the module's POM rather than replacing them, as -Dtest would" (`test.yml`, lines 265–268), and `fhirpath/pom.xml` excludes the class from the default execution (line 228).
- **Status:** verified, by the orchestrator on 2026-12-08, load average about 4–6
- **How to check:** the two commands above; `git show origin/issue/2884:.github/workflows/test.yml | sed -n '263,298p'`
- **Does not show:** the same commands in a CI job. That a failing case fails the build was shown for the ANSI-on form in E14 and not repeated here.
