# E23: The release-sync pull request has since been merged

- **Claim:** The head of `origin/issue/2884` is `b52e05112f` (2026-12-08 13:54 +1000), "Merge pull request #3096 from aehrc/issue/2884-sync". So #3096 (Merge release/11.0.0 into issue/2884), listed as an open draft in E04, has been merged. A `git fetch origin issue/2884-sync issue/2884` failed with "couldn't find remote ref issue/2884-sync", which suggests the branch has been deleted from the remote; the local remote-tracking ref `origin/issue/2884-sync` still points at `ea01f16c28`.
- **Status:** verified (unreviewed)
- **Source:** cold solver, round 1. `git log -1 origin/issue/2884`, `git log -1 origin/issue/2884-sync`, and the failed fetch, 2026-12-08.
- **How to check:** `git log -1 --format='%h %ci %s' origin/issue/2884`; `git ls-remote origin issue/2884-sync`.
- **Does not show:** whether #3096 was merged with CI green, or whether `issue/2884` has moved since the last successful fetch (the failed fetch updated nothing).
