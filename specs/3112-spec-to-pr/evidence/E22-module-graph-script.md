# E22: The module graph script can be run without Maven

- **Claim:** `.github/scripts/module_graph.py` reads the reactor's POMs with the Python standard library alone and prints one line per module: the module directory followed by every module it depends upon, directly or transitively, counting test, profile and plugin dependencies. Its docstring says it errs towards too many dependencies rather than too few. `test.yml` uses its output to decide which suites run: a suite runs when its module or any module upstream of it has changed (E01). The same script could therefore select the affected modules for a local check from a local diff.
- **Status:** verified (unreviewed), by reading the docstring, the first 80 lines and the caller in `test.yml`; the script was not run.
- **Source:** cold solver, round 1. `origin/issue/2884-sync` at `ea01f16c28`.
- **How to check:** `git show 'origin/issue/2884-sync:.github/scripts/module_graph.py'`, and the step "Select the affected suites" in `.github/workflows/test.yml`.
- **Does not show:** the actual graph (for example, whether `lib/python` and `lib/R` are downstream of every Java module). That the script runs cleanly outside CI.
