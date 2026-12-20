# E33: `release/11.0.0` and `issue/2884` carry almost the same CI files and scripts

- **Claim:** `.github/` and `scripts/` differ between `origin/release/11.0.0` (`e1d4f1b998`) and `origin/issue/2884` (`b52e05112f`) in one file only, `.github/actions/trivy-scan/action.yml` (2 lines).
- **Status:** verified (unreviewed), requested by the round 3 solver, run by the orchestrator 2026-12-08
- **How to check:** `git diff --stat origin/release/11.0.0 origin/issue/2884 -- .github/ scripts/`
- **Does not show:** anything about `main`, which is older (E04).
