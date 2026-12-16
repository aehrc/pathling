# E31: The Java test job in `test.yml` checks out the `sql-on-fhir` submodule

- **Claim:** On `origin/issue/2884`, 5 of the 8 `actions/checkout` steps in `.github/workflows/test.yml` set `submodules: recursive`, including the one at line 249, which belongs to the per-module Java test job that starts at line 232.
- **Status:** verified (unreviewed), requested by the round 3 solver, run by the orchestrator 2026-12-08
- **Source:** `git show origin/issue/2884:.github/workflows/test.yml` at `b52e05112f`
- **How to check:** `git show 'origin/issue/2884:.github/workflows/test.yml' | grep -n -A4 actions/checkout`
- **Does not show:** which three jobs check out without submodules.
