# Requirements Checklist: Check schemas early, and read invalid values as empty

**Purpose**: Check the specification's quality before planning.
**Created**: 2026-11-24
**Revised**: 2026-12-02, re-run against the specification as revised on that date, then again after the
owner's decisions R27 to R30, on 2026-12-03 after R31 superseded R27, and again on 2026-12-03 after the
owner's decisions on the readiness review (R21 reversed, R26 and R28 amended) and R33, and again after
the owner's decisions on the second review (R29 amended, R34 and R35 added), and again on 2026-12-09
after R36 to R40 (R39 superseding R34 for JSON output, R40 dropping an undescribed element from an
inferred schema with a warning, a name that matches an element's only when case is ignored included).
**Feature**: [spec.md](../spec.md)

## Content quality

- [ ] CHK001 No implementation detail beyond what the behaviour is defined by. Spark's `dropFieldIfAllNull`
      and fail-fast mode (FR-004, FR-008) and `try_cast` (FR-010) are named because they define which
      schemas and values pass (owner, 2026-12-02). FR-011 also names the classes `FhirDateTime` and
      `FhirPathTime`, and the Assumptions name `SchemaCanonicalisation` and `storePrimitiveMetadata`;
      these are mechanisms, kept because what they hold is the definition, but strictly they are
      implementation detail.
- [x] CHK002 Focused on user value: a schema mismatch refused once and clearly, loads and queries that do
      not fail on a value, one rule for null positions at every level, and correct answers on conformant
      data.
- [x] CHK003 Mandatory sections complete.

## Requirement completeness

- [x] CHK004 No `[NEEDS CLARIFICATION]` markers, and no open questions: OQ-A, OQ-B and OQ-C were settled on
      2026-12-02 (research.md R10, R13, R8), the plan's first review by R27 to R30 (R27 since superseded by
      R31), the readiness review of 2026-12-03 by the owner's reversal of R21, amendments to R26 and R28,
      and R33, which the owner confirmed, and the second review of the same day by the amendment to R29
      and by R34 and R35. R36 to R40 followed, each settled by the owner.
- [x] CHK005 Requirements are testable and unambiguous. FR-016a and US5 scenario 9 are dropped (R21),
      FR-017 states the output for valid and invalid decimals and for decimals beyond `DECIMAL(38,8)`
      (R29), FR-010a states how a stored decimal is written to JSON (R39, which supersedes R34), and FR-015.3 states membership
      by side. US4 no longer
      evaluates `hasValue()`, which Pathling does not provide (plan.md, open point 2, resolved by R31).
- [x] CHK006 Success criteria are measurable. SC-006 is measured against the benchmark's own noise.
- [x] CHK007 Acceptance scenarios defined for every story; edge cases listed.
- [x] CHK008 Scope bounded by an explicit out-of-scope list.
- [x] CHK009 Assumptions recorded and true. The primitive metadata assumption now states that storage
      is optional and off by default, which matches `SchemaConfiguration`.
- [x] CHK010 Requirements are consistent with each other. The decimal edge case agrees with FR-012
      (R29), and FR-021 covers partial sink output from a check failure as well as a fail-fast read.

## Feature readiness

- [ ] CHK011 Every functional requirement has acceptance criteria. FR-001 and FR-002 (US2), FR-003 to
      FR-007 (US1), FR-008 to FR-010a (US3), FR-011, FR-012, FR-015 to FR-017 (US5), FR-013 and FR-014
      (US4), FR-017a (US4 scenario 7), and FR-021 and FR-022 (US2 scenario 3) have them. FR-015.3 has a
      scenario for membership only (US5 scenario 2), and FR-015.4 (quantity canonicalisation) has none;
      FR-018 to FR-020 are process and documentation requirements without one. The tasks cover them
      (T019, T022, T034, T016, T046).
- [x] CHK012 User scenarios cover the primary flows: inferred and defined ingest of JSON and XML, stored
      data from other writers, queries over invalid values, and arrays with the metadata option on and
      off.

## Notes

- Items left unticked are findings for the owner, recorded with their reasons in the items themselves.
  None blocks US1.
