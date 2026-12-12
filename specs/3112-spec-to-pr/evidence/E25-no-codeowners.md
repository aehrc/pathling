# E25: The repository has no CODEOWNERS file

- **Claim:** No file whose path contains "codeowners", in any letter case, exists anywhere in the tree of `origin/issue/2884`. So no code-owner review is required for the protected paths of H2 today.
- **Status:** verified (unreviewed)
- **Source:** cold solver, round 1, with the coordinator's approval. Local remote-tracking ref `origin/issue/2884` at `b52e05112f`, which was not refreshed (see E23).
- **How to check:** `git ls-tree -r --name-only origin/issue/2884 | grep -i codeowners` printed nothing and exited 1.
- **Does not show:** other branches, or commits on `issue/2884` after `b52e05112f`. Whether code-owner reviews would be enforced if a file were added, since that also needs branch protection or a ruleset (E24).
