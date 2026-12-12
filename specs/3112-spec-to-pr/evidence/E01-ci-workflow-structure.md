# E01: How the pull-request CI workflow is built

- **Claim:** `.github/workflows/test.yml` runs on every `pull_request` event, drafts included, except when the head branch starts with `release/`. It runs only the suites a change can affect, chosen from a module graph read out of the POMs. Some modules are split into shards. A second push does not cancel the run of the first, and one failing job does not stop the others.
- **Status:** verified
- **Source:** `origin/issue/2884-sync` at `ea01f16c28`, 2026-12-08.
- **How to check:**
    - Trigger and skip rule: top of `test.yml` (`on: pull_request`, `if: "!startsWith(github.head_ref, 'release/')"`).
    - Selection: step "Select the affected suites", which calls `.github/scripts/module_graph.py`.
    - Shards: `.github/test-shards.json` (`terminology` in 3, `library-api` in 2, `fhirpath` in 2).
    - `git grep -n "concurrency\|cancel-in-progress" -- .github/workflows/test.yml` returns nothing; `fail-fast: false` is set on the test matrix.
    - Pushes to `release/*` are tested by `pre-release.yml` instead.
- **Does not show:** how `main` differs. On `main` at `4c15df0ef9` the workflow is older: no shards, no affected-suite selection, and the modules `io`, `fhir-schema` and `legacy-export` do not exist.
