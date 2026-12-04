# The design gate

Reached only when the Step 4 design gate fires. A framework change is the case where a written
design, reviewed before any code exists, earns its ceremony. The design lives in the issue's
specification directory, as described in `specs/README.md`.

**Before approval: write the design, but no tasks or code.**

1. Use the issue's directory, `specs/<issue>-short-name/`, creating it if the issue has none.
2. Write `design/<short-name>.md`:
    - what the change is, and why a solution within the existing framework does not work;
    - the options considered, with the one you recommend;
    - the blast radius: which layers change, and which existing behaviour is affected;
    - the open questions the reviewer must answer.
3. Put any measurement or reproduction the design rests on in `evidence/`.
4. **Stop.** Present the design and wait for approval. Write no implementation code.

**After approval:**

5. Record the decision in `research.md`: the decision, its rationale, and the rejected
   alternatives, pointing at the design document.
6. Resume at Step 5 and carry on through commit, review, and PR as normal. The specification
   directory is committed with the change.

Under `--unattended`, abort after step 4 with the design in place. The gate never self-approves.

> Worked example: issue #2389 (`$index`) threads a new variable through expression-parameter
> evaluation. It touches evaluation context, so it gates. Issues like #2380 (string functions) and
> #2385 (existence functions) are registry-slot work and do not.
