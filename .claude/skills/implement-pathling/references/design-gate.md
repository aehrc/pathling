# The design gate

Reached only when the Step 4 design gate fires. A framework change is the case where a written
design, reviewed before any code exists, earns its ceremony. The design is a working file under
`.local/`, which git ignores. What outlasts it is the decision, recorded in `docs/adr/`.

**Before approval: write the design, but no tasks or code.**

1. Create `.local/design/<issue>-short-name/`.
2. Write `design.md` in it:
    - what the change is, and why a solution within the existing framework does not work;
    - the options considered, with the one you recommend;
    - the blast radius: which layers change, and which existing behaviour is affected;
    - the open questions the reviewer must answer.
3. Put any measurement or reproduction the design rests on beside it.
4. **Stop.** Present the design and wait for approval. Write no implementation code.

**After approval:**

5. Record the decision as an ADR in `docs/adr/`, following `docs/README.md`: the decision, its
   rationale, the rejected alternatives, and the figures of any measurement it rests on.
6. Resume at Step 5 and carry on through commit, review, and PR as normal. The ADR is committed
   with the change.

Under `--unattended`, abort after step 4 with the design in place. The gate never self-approves.

> Worked example: issue #2389 (`$index`) threads a new variable through expression-parameter
> evaluation. It touches evaluation context, so it gates. Issues like #2380 (string functions) and
> #2385 (existence functions) are registry-slot work and do not.
