# E04: Where slice pull requests go

- **Claim:** For spec #2884 (Check schemas early, and read invalid values as empty), each slice is a pull request from `issue/2884-<n>` into the integration branch `issue/2884`, not into a release branch. The "release-sync" pull request merges `release/11.0.0` into `issue/2884` from the branch `issue/2884-sync`. `test.yml` runs on all of them, because none has a head branch starting with `release/`.
- **Status:** verified
- **Source:** `gh pr list --state all --search "head:issue/2884"`, 2026-12-08.
- **Data:** merged into `issue/2884`: #3067, #3069, #3071, #3075, #3079. Open draft: #3096 "Merge release/11.0.0 into issue/2884". CI ran on `issue/2884-sync` (runs 47975710692 failed, 47977303558 passed).
- **Does not show:** whether other specs use the same topology, or how `issue/2884` itself will reach `release/11.0.0`.
