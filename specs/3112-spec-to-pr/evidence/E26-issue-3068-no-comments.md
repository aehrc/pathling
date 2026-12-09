# E26: Issue #3068 has no comments that the approved command could show

- **Claim:** `gh issue view 3068 --repo aehrc/pathling --comments` exited 0 with empty output, run twice (the second time with `GH_PAGER=cat`, output captured to a file of 0 bytes). When its output is not a terminal, `gh issue view --comments` prints only the comments, so the most likely reading is that issue #3068 (Run the core test suites with ANSI off in CI) has no comments. In particular, no agreed shape for an ANSI-off CI leg was recorded in comments.
- **Status:** verified (unreviewed) for the command's result; the reading that the issue has no comments is an inference from how `gh` formats non-interactive output, not checked.
- **Source:** cold solver, round 1, with the coordinator's approval. 2026-12-08.
- **How to check:** `gh issue view 3068 --repo aehrc/pathling --comments`; for the body, `gh issue view 3068 --repo aehrc/pathling` (not run: not approved).
- **Does not show:** the issue's body, state or labels. What it proposes is known only from E03's summary.
