# E24: No ruleset applies to the integration branch; classic protection could not be read

- **Claim:** No repository ruleset applies to `issue/2884`: the rules endpoint returns an empty list. The classic branch-protection endpoint returns HTTP 404 "Not Found" for `issue/2884`. GitHub answers that endpoint with a 404 both when a branch has no protection and when the caller may not read it, so this alone does not tell the two apart. Nothing found here shows required status checks enforcing H3 on the integration branch.
- **Status:** verified (unreviewed)
- **Source:** cold solver, round 1, with the coordinator's approval. 2026-12-08.
- **How to check:**
    - `gh api repos/aehrc/pathling/rules/branches/issue%2F2884` returned `[]`.
    - `gh api repos/aehrc/pathling/branches/issue%2F2884/protection` returned `{"message":"Not Found",...,"status":"404"}`.
- **Does not show:** whether classic protection exists and is hidden from this token. The protection of `release/*` or `main`. That a 404 means "not protected" rests on how GitHub documents the endpoint, which was not checked here.
