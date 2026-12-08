# Specification Quality Checklist: Decimal annotation at eight fractional digits

**Purpose**: Validate that the specification is complete and of sufficient quality before planning.
**Created**: 2026-12-01
**Feature**: [spec.md](../spec.md)

## Content quality

- [x] CHK001 No implementation detail (languages, classes, APIs). Spark's typing rule appears only in
      the Background, as the reason System.Decimal stays at six digits; no requirement depends on it.
- [x] CHK002 Focused on user value: compliant tables (US1) and results independent of how data was
      written (US2).
- [x] CHK003 Mandatory sections complete: user scenarios, requirements, success criteria,
      assumptions.

## Requirement completeness

- [x] CHK004 No `[NEEDS CLARIFICATION]` markers remain.
- [x] CHK005 Requirements are testable and unambiguous: each names a type, a rounding mode or a
      range, with worked values in the acceptance scenarios.
- [x] CHK006 Success criteria are measurable (identical results, equality with a reference rounding,
      a passing build) and technology-agnostic.
- [x] CHK007 Acceptance scenarios are defined for every user story.
- [x] CHK008 Edge cases are identified: halfway values at the seventh and ninth digits, double
      rounding, carry into a further integer digit, zero, non-decimal text, exponents, literals,
      computed values beyond 30 integer digits, annotations at another type, view output.
- [x] CHK009 Scope is bounded: System.Decimal and arithmetic are explicitly unchanged (FR-003), and
      data written before the change is unsupported (FR-009).
- [x] CHK010 Assumptions are recorded: unreleased 11.0.0, `trust` mode, other writers' compliance,
      view output, conformance exclusions.

## Feature readiness

- [x] CHK011 Every functional requirement has acceptance criteria: FR-001 and FR-002 by US1; FR-013 by US4; FR-003
      to FR-007 by US2; FR-008 by US3; FR-009 by the edge cases and SC-002's disabled-annotation
      path; FR-010 and FR-011 by US4 and SC-005; FR-012 by SC-004.
- [x] CHK012 User scenarios cover the primary flows: writing, reading on every path, canonical
      quantities, documentation.

## Notes

- Revised after the owner chose half-up for the annotation (a divergence from upstream, FR-013,
  aehrc/parquet-on-fhir#17). Examples were recomputed for half-up. The literal-parity scenario was
  removed: literals with more than six fractional digits are already an error, so FR-004 no longer
  covers literals. US3's comparison example was corrected to two quantities that round to the same
  canonical value. All items pass.
- First pass found no failing items. One example was corrected during grilling: `0.00000003 / 2`
  does not distinguish half-even from half-up; `0.00000001 / 2` does.
- Consistency check, 2026-12-01: FR-008 extended to the values of quantity search parameters, which
  decision 153 canonicalises as the element is, with acceptance scenario 4 of US3. All items still
  pass.
- Revised 2026-12-02 for ADR-0009: System.Decimal at `DECIMAL(38,8)`, arithmetic at Spark's
  precision as a documented deviation (FR-014), literals to eight places (FR-015), and conformance
  exclusions for eight-place arithmetic only (FR-016). CHK001 and CHK009 no longer hold as written:
  Spark's typing rule now appears in FR-014, because the precision of arithmetic is the user-visible
  behaviour, and System.Decimal is no longer unchanged. US5 covers arithmetic; SC-006 and SC-007
  were added. To be rechecked after the Phase 8 owner gate.
