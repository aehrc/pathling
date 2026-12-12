# E08: What the pipeline does locally today

- **Claim:** Before each slice's pull request, the implementing agent runs a full local build twice, with ANSI on and then off. That build includes the Python and R suites. It takes 25–28 minutes. During development the agent runs single test classes, red then green, under both ANSI settings, in 30 seconds to 2 minutes each. After review, fixes are checked with single classes and whole suites are left to CI. The release-sync pull request gets the full local build too. All local Maven runs use `scripts/mvn-isolated.sh`.
- **Status:** reported, from three sources that do not fully agree.
- **Sources:**
    - The owner, 2026-12-08: Python and R run per slice as part of the full build. The `implement-pathling` skill is not used consistently and should not be taken as a description of the practice.
    - The first draft of the design (written by another model, not kept), citing a session named validation-main: the stages and the times, described there as "observed, not benchmarked". The draft also said the build command is `install -pl library-runtime -am` and that Python and R never run locally. The owner contradicts the second point, and that command does not include Python or R.
    - `scripts/mvn-isolated.sh` on `origin/issue/2884-sync` (verified): its header says the checkout gets its own Maven repository and the Python and R tests their own Ivy cache.
- **Does not show:** the exact commands of the full build. Whether 25–28 minutes includes Python and R. Whether the ANSI-off pass repeats Python and R, which the switch cannot affect (E03). How much of the time is caused by several builds sharing the machine (E10).
