# E09: What local and CI runs have caught

- **Claim:** Four incidents from the #2884 pipeline.
    1. On pull request #3079, checking single classes only missed a failure in `AnnotatedTypesParityTest`, which still expected behaviour a fix had changed. CI caught it.
    2. A whole-`fhirpath` local run after the next fix passed, and CI agreed.
    3. On the release-sync pull request, a full local build found 5 failures before the push. CI would have run the same suites.
    4. A defect in an `io` projection appeared only with ANSI off, when pull request #3067 made `io` honour the switch.
- **Status:** 1–3 reported (first draft of the design, citing the validation-main session). 4 verified as stated in issue #3068.
- **Verified parts:** `AnnotatedTypesParityTest` exists at `fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/`. CI run 47975710692 on `issue/2884-sync` failed and the next run passed.
- **Does not show:** how often each kind of failure occurs. Four incidents are anecdotes, not a rate. Whether any of the 5 release-sync failures involved a protected expectation.
