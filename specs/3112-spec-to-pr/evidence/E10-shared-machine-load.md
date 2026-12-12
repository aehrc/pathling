# E10: The development machine is shared and oversubscribed

- **Claim:** On 2026-12-08 at about 14:57, three Maven processes were running in one worktree (`issue/2884-3`), with the `library-api` suite (11 test forks) and the `encoders` suite (at least 4 forks) running at the same time. The load average was 145–175 on an 11-core machine. Earlier the same afternoon it was 35–85.
- **Status:** verified (observed with `ps` and `uptime`)
- **Related, verified in `CONTRIBUTING.md`:** tests run in one Surefire fork per processor; this "is the fastest setting measured for a build that has the machine to itself"; "doubling the fork count makes the `fhirpath` suite around 70% slower"; a module's suite can never finish faster than its slowest single class.
- **Does not show:** whether this load is typical. How much of the reported 25–28 minute local build (E08) is caused by it.
