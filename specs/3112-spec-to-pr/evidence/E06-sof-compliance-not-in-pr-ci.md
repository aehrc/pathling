# E06: Pull-request CI does not run the SQL on FHIR compliance suite

- **Claim:** `FhirViewShareableComplianceTest`, the official SQL on FHIR compliance suite, is excluded from the default test run of `fhirpath`. It runs only under the Maven profile `sofComplianceReport`, where its exclusions are disabled and its failures are ignored. `test.yml` does not use that profile, so no pull-request check fails when compliance regresses.
- **Status:** verified
- **Source:** `origin/issue/2884-sync` at `ea01f16c28`; CI run 47977303558.
- **How to check:**
    - `fhirpath/pom.xml`: default Surefire execution has `<exclude>**/FhirViewShareableComplianceTest.java</exclude>`; profile `sofComplianceReport` includes it with `<testFailureIgnore>true</testFailureIgnore>` and `au.csiro.pathling.views.test.disableExclusions=true`.
    - `git grep -n sofComplianceReport -- .github` finds it in `pre-release.yml`, `release.yml` and `warm-maven-cache.yml` only.
    - The log of job "Test fhirpath (other)" in run 47977303558 reports every other class in `au.csiro.pathling.views` and not this one.
    - Selecting the class with `-Dtest` runs it without the profile, exclusions on, failures counted (E07).
- **Does not show:** why it was set up this way. The other view tests (`FhirViewExtraTest` and others) do run in pull-request CI.
