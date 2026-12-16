# E15: Facts about the environment a solution has to work in

These were constraints H5, S3 and S4 in the round-2 problem statement (see [rounds.md](rounds.md)). From round 3 they are facts, not
requirements: a solution has to work with them, and may propose changing them.

- **Claim 1:** Local Maven runs go through `scripts/mvn-isolated.sh`, which gives each
  checkout its own Maven repository and Ivy cache, so that one checkout's build does not
  replace artifacts another checkout uses.
  **Status:** verified (script header; see E08, E21).
- **Claim 2:** The machine that runs local builds is shared with other agents' builds and
  is at times heavily oversubscribed.
  **Status:** verified for 2026-12-08 (E10). Whether that load is typical is not known.
- **Claim 3:** The `implement-pathling` skill is not used consistently by the implementing
  agents, so a process that lives only in that skill is not reliably followed.
  **Status:** reported (owner, 2026-12-08).
- **Claim 4:** The pipeline is meant to be used for later specs, not only for spec #2884
  (Check schemas early, and read invalid values as empty).
  **Status:** assumed (the judge's reading of the owner's intent; not confirmed).
- **Does not show:** how the implementing agents are instructed today, beyond E08.
