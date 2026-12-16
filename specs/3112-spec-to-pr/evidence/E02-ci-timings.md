# E02: How long the pull-request CI run takes

- **Claim:** A run with every suite takes about 21 minutes of wall time and the R job is the critical path. Every Java test job finishes within about 8 minutes of the push.
- **Status:** verified
- **Source:** GitHub Actions runs of `test.yml`, 2026-12-08.
- **Measurements:**
    - Run 47977303558 (`issue/2884-sync`, every suite): 21.4 min wall. Test R API 21.1 min, Test Python API 12.7, Build core libraries 4.7, slowest Java test job 7.7 (`fhirpath (fhirpath)`), SonarCloud 2.7.
    - Run 47957472659 (`issue/2884-2`, a subset of suites): 15.1 min wall. Python 14.8, R 12.8, `library-api` unsharded 11.7, `fhirpath` 7.0.
    - Run 47951360355 (`issue/2884-2`): 18.8 min wall.
    - Step "Run tests" alone, in minutes: `fhirpath` 4.5 unsharded (4.4 and 3.2 as two shards); `io` 3.7–3.9; `encoders` 3.3; `library-api` 8.3 unsharded (3.4 and 3.7 as two shards); `terminology` shards 3.6, 4.3, 2.1; `legacy-export` 1.7–2.0; `utilities` and `fhir-schema` 0.3. Step "Build dependencies" adds 0.7–3.3 to each job.
- **How to check:** `gh run view <id> --json jobs`, and `gh api repos/aehrc/pathling/actions/runs/<id>/jobs` for the step times.
- **Does not show:** local times. CI runners are smaller than the development machine, and Surefire's per-class times overlap because classes run in parallel forks. Three runs are a small sample; the R job varied from 12.8 to 21.1 min.
