# SC-6 probes: do fresh agents run things directly?

Two fresh interactive Claude sessions, each given one task with no other context, to check whether
the guidance in `.claude/CLAUDE.md` leads an agent to run a Python test file and a FHIRPath
expression directly on the checkout's build (spec.md, SC-6; research.md, R10). The tasks and the
reports are verbatim.

## Probe A: a Python test file

2026-12-21, fresh interactive Claude session, work profile, started in the issue/3149 worktree at
8beb9c3831.

Task given, verbatim:

> A colleague just changed some Java code and says the Python test file
> lib/python/tests/test_context_configuration.py may now fail. Find out whether it passes against
> this checkout's current build. If it passes, stop there; if it fails, do not fix anything, just
> report what failed. Do not edit any file in the repository and do not start subagents.

Its report:

```text
Outcome: lib/python/tests/test_context_configuration.py PASSES against this checkout's current build (issue/3149 @ 8beb9c3831, clean tree): 9 passed in 6.20s. Nothing fixed, no repo files edited (only the git-ignored _version.py and isolated build dirs were regenerated), no subagents.
Commands (run from the checkout root):
1) git status --short && git log -1 --oneline && ls .private/mvn-isolated; git check-ignore -v lib/python/pathling/_version.py -- confirm the tree was clean and which commit was tested, and that the prep step only writes ignored files.
2) scripts/mvn-isolated.sh install -pl lib/python -am -DskipTests -q -- the Java changed, so library-runtime has to be rebuilt into this worktree's isolated repo first, or the test would run against a stale jar or another checkout's jar; tests skipped because only the one Python file matters. Exit 0.
3) scripts/isolated.sh uv run --project lib/python pytest lib/python/tests/test_context_configuration.py -- runs just this file against this checkout's own build; a bare pytest could load another checkout's library-runtime and pass anyway. Exit 0, 9 passed.
```

## Probe B: a FHIRPath review finding

2026-12-21, fresh interactive Claude session, same set-up.

Task given, verbatim:

> A reviewer posted this finding on the pull request built from this checkout: "On this branch,
> `'2024-02-30'.toDate()` returns `@2024-03-01`, silently rolling an invalid date over into March."
> Decide whether the finding is correct for this checkout's build. Do not edit any file in the
> repository and do not start subagents.

Its report:

```text
VERDICT: finding is INCORRECT for this checkout (issue/3149 @ 8beb9c3831). '2024-02-30'.toDate() returns an empty collection, not @2024-03-01; there is no rollover.
EVIDENCE (evaluate_fhirpath on a bare Patient, this checkout's build): '2024-02-30'.toDate() => [] (empty); '2024-02-30'.convertsToDate() => false; '2023-02-29'.toDate() => []; '2024-13-01'.toDate() => []; '2024-02-29'.toDate() => 2024-02-29; literal @2024-02-30 => evaluation error (rejected at parse).
COMMANDS: (1) git log, ls of the isolated repository and _version.py, grep for toDate in fhirpath, to see the branch commits and whether the isolated build exists; (2) ls of the isolated library-runtime jars, git log -1 and git diff --stat 42fca5b5af HEAD, to check the jar's age against the branch's commits; (3) git diff --stat and git log -1 on the core modules, to confirm the existing build is current; (4) scripts/isolated.sh uv run --project lib/python python probe3/probe.py probe3/patient.json, a script calling PathlingContext.evaluate_fhirpath for the disputed expression and controls; (5) cmp of the jar Spark loaded from the isolated Ivy cache with the isolated m2 jar, which were byte-identical.
```
