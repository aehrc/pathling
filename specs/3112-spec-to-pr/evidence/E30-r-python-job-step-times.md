# E30: The R and Python CI jobs spend most of their time in their own build-and-test step, not in building the core

- **Claim:** In CI run 47977303558 the R job's steps took: set up build environment 112 s, build core libraries 172 s, build and test R API 956 s (about 16 min). The Python job's: 29 s, 253 s, 452 s (about 7.5 min).
- **Status:** verified (unreviewed), requested by the round 3 solver, run by the orchestrator 2026-12-08
- **Source:** `gh api repos/aehrc/pathling/actions/runs/47977303558/jobs`
- **How to check:** the same call, summing each step's `completed_at - started_at`
- **Does not show:** how the 956 s splits between building the R package, starting Spark and running tests. One run only.
