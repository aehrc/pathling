# Feature Specification: Decimal annotation at eight fractional digits

**Feature**: `2893-decimal-annotation-scale`
**Issue**: [#2893](https://github.com/aehrc/pathling/issues/2893), "Consider 8 fractional digits for
System.Decimal", a follow-up of #2367 (Parquet on FHIR)
**Created**: 2026-12-01
**Status**: Draft

## Background

The Parquet on FHIR specification now gives the `numeric` annotation of a decimal the type
`DECIMAL(38,8)`, holding the element's value rounded to eight fractional digits with round-half-even
([decimal values](https://github.com/aehrc/parquet-on-fhir/blob/0377d7dcff/README.md#decimal-values),
aehrc/parquet-on-fhir#6, "Use DECIMAL(38,8) for the numeric annotation", merged 2026-11-26). Pathling
stores `__numeric` at `DECIMAL(38,6)`, so the tables it writes do not comply.

The issue proposed moving the engine's System.Decimal to `DECIMAL(38,8)` with the annotation. That
was rejected during specification (owner, 2026-12-01): Spark derives the type of a decimal result
from the declared types of its operands, and at `DECIMAL(38,8)` it narrows the result of `+` and `-`
to 7 fractional digits and of `*` and `/` to 6. A System.Decimal of `DECIMAL(38,8)` would therefore
not give eight-digit arithmetic without new arithmetic, and today's `DECIMAL(38,6)` loses nothing,
because its scale equals the floor Spark narrows to. System.Decimal stays `DECIMAL(38,6)`, and only
the stored annotation moves. The FHIRPath deviation already recorded for System.Decimal (FR-035 of
`specs/001-parquet-on-fhir/spec.md`) stays.

Pathling rounds the annotation half away from zero ("half-up"), not half-even (owner, 2026-12-01).
Casting text to a decimal rounds half-up in Spark and in the other SQL engines checked, and half-even
from text needs a user-defined function or a rewrite of the text. Half-up keeps every decoding a
native cast. This is a documented divergence from the specification, and
aehrc/parquet-on-fhir#17, "`numeric` annotation: reconsider round-half-even in favour of half away
from zero", asks upstream to change the rule. The two modes differ only for text that is exactly
halfway at the ninth fractional digit.

The stored annotation and the engine's type then no longer agree, and the engine must still give
the same answer whether a decimal is annotated or not. It does so by decoding every decimal text
through the annotation's value: the text is rounded to the annotation, and the annotation is narrowed
to System.Decimal.

## User Scenarios & Testing _(mandatory)_

### User Story 1 - Pathling writes compliant numeric annotations (Priority: P1)

A data engineer encodes FHIR resources with Pathling and hands the Parquet on FHIR tables to another
reader that implements the specification. The `__numeric` annotation of every decimal has the type
the specification requires, and the value it requires for every text that is not exactly halfway at
the ninth fractional digit, so the other reader can use it without knowing Pathling wrote it.

**Why this priority**: Without it Pathling's tables do not comply with the specification, which is
the reason for the issue.

**Independent Test**: Encode resources holding decimals with every rounding and range case below,
and check the type of every `__numeric` field and its value against a reference rounding of the
text.

**Acceptance Scenarios**:

1. **Given** an Observation with `valueDecimal` `1.123456785`, **When** it is encoded with numeric
   annotations on, **Then** `_valueDecimal.__numeric` has the type `DECIMAL(38,8)` and the value
   `1.12345679` (a halfway value rounds away from zero).
2. **Given** a decimal `1.1234567851`, **When** it is encoded, **Then** its annotation is
   `1.12345679`, as the specification's half-even rule also gives.
3. **Given** a decimal with 31 integer digits, **When** it is encoded, **Then** its annotation is
   null and its text is stored unchanged.
4. **Given** a quantity with value `0.000000005`, **When** it is encoded, **Then**
   `valueQuantity._value.__numeric` is `0.00000001`.
5. **Given** a defined schema (spec 2881) that includes the numeric annotation, **When** resources
   are read with it, **Then** the annotation is declared and stored at `DECIMAL(38,8)`.

---

### User Story 2 - Annotated and unannotated data give the same answers (Priority: P1)

An analyst runs the same FHIRPath expressions and views over the same resources, stored once with
numeric annotations and once without. Every result is the same, because the engine's number for a
stored decimal is derived from its text in the same way the annotation is.

**Why this priority**: A stored annotation is only the engine's fast path to the number. If the
annotation and the text gave different numbers, a query's result would depend on how the data was
written, which is a correctness defect.

**Independent Test**: Evaluate a corpus of expressions over decimals and quantities against the same
resources read with annotations, without annotations, and with the numeric annotation disabled, and
compare the results.

**Acceptance Scenarios**:

1. **Given** a stored decimal `0.1234565`, **When** it is read on any of the three paths, **Then**
   its value is `0.123457`, as it is today.
2. **Given** a stored decimal `0.123456495`, **When** it is read on any path, **Then** its value is
   `0.123457`: it rounds to `0.12345650` at eight places, and that rounds half-up to `0.123457`.
3. **Given** a stored decimal with 31 integer digits, **When** it is read on any path, **Then** it is
   empty, as a decimal outside the range already is.
4. **Given** the string `'0.123456495'`, **When** `toDecimal()` is evaluated on it, **Then** the
   result is `0.123457`, the same as the stored decimal of scenario 2.
5. **Given** two decimals, **When** they are added, subtracted, multiplied or divided, **Then** the
   result is as it is today: six fractional digits, rounded half-up, with up to 32 integer digits.

---

### User Story 3 - The canonical quantity agrees with the stored annotation (Priority: P2)

A data engineer encodes quantities with canonical annotations. The canonical value is converted from
the same eight-place value as the quantity's `numeric` annotation, so the two annotations in a row
agree.

**Why this priority**: The canonical value is computed from a decoded value today, and the decoded
value it uses changes with this feature. It needs a defined rule, but a wrong rule affects only
quantities with more than six fractional digits.

**Independent Test**: Encode quantities with more than six fractional digits and compare
`__canonical_exact` with the conversion of the eight-place half-up value. Compare stored quantities
on annotated and unannotated data.

**Acceptance Scenarios**:

1. **Given** a quantity `1.234567891 mg`, **When** it is encoded with canonical annotations, **Then**
   its canonical value is `0.00123456789 g` (value 123456789, scale 11).
2. **Given** a quantity whose value has 31 integer digits, **When** it is encoded, **Then** its
   canonical annotations are both null.
3. **Given** a stored quantity `1.0000001 g`, **When** it is compared with a stored quantity
   `1000.0001 mg`, **Then** they are equal on annotated and unannotated data alike, because both
   canonicalise to `1.0000001 g`, where from the six-place System.Decimal they would be `1 g` and
   `1.0000001 g`.
4. **Given** stored quantities `1 m`, `1.0000001 m` and `1000.0001 mm`, **When** they are searched
   for with `gt1|http://unitsofmeasure.org|m`, **Then** `1.0000001 m` and `1000.0001 mm` match and
   `1 m` does not, because the stored values and the search value are canonicalised at eight
   fractional digits.

---

### User Story 4 - The change is documented (Priority: P3)

A user upgrading to the release that carries this change can find what changed in the stored layout
and in query results, where Pathling diverges from the Parquet on FHIR specification, and where it
still deviates from FHIRPath.

**Why this priority**: The behaviour changes are small and at the margins, but they are visible in
stored data and, for a few values and for very large values, in results.

**Independent Test**: Review the storage-layout contract, the engine-semantics contract, the site's
schema page and the release notes against the requirements.

**Acceptance Scenarios**:

1. **Given** the storage-layout contract, **When** a reader looks up decimals, **Then** it gives the
   annotation at the specification's type, the half-up rounding as a divergence from the
   specification with a link to aehrc/parquet-on-fhir#17, and the placement as the other deviation.
2. **Given** the release notes, **When** a user reads them, **Then** they list the annotation's new
   type and rounding, the decoding through eight places, and the reduced range of stored decimals.

### Edge Cases

- A value exactly halfway at the ninth fractional digit, positive and negative: rounds away from
  zero (`-0.000000005` gives `-0.00000001`). This is the only case where the annotation differs
  from the specification's.
- A value exactly halfway at the seventh fractional digit, such as `0.1234565`: rounds up at six
  places, as it does today.
- Double rounding: a value that rounds up to a halfway value at eight places, such as `0.123456495`,
  gives `0.123457`, where rounding the text directly to six places, as today, gives `0.123456`.
  Results change for these values, by `0.000001`, always away from zero. This is accepted so that
  every path agrees.
- Rounding that carries into a further integer digit, such as 30 nines followed by `.999999995`: the
  rounded value has 31 integer digits, so the annotation is null and the decimal is empty.
- A zero written with many integer digits or an exponent, such as `0e10`: follows the range rule the
  annotation has today, with the new limits.
- Text that is not a decimal: no annotation, and the decimal is empty, as today.
- Text with an exponent, such as `1e-9`: decodes as the number it denotes, giving `0.00000000` at
  eight places.
- A decimal literal: unchanged. A literal with more than six fractional digits is already an error,
  so no literal is rounded, and the literal's integer range stays at 32 digits.
- A computed value with 31 or 32 integer digits, such as the product of two large decimals: still a
  value, because only decoding text is limited to 30 integer digits, not System.Decimal.
- An annotation stored at another decimal type, such as `DECIMAL(38,6)` by a pre-release 11.0.0
  build: read by narrowing it to System.Decimal, but results are not guaranteed to match its text.
- A view's output of a stored decimal: its stored text, unchanged by this feature.

## Requirements _(mandatory)_

### Functional Requirements

**The stored annotation**

- **FR-001**: The `numeric` annotation of a decimal MUST be stored at `DECIMAL(38,8)`, wherever
  Pathling writes it: the annotation of a decimal element, a quantity's `_value.__numeric`, and the
  annotation declared by a defined schema.
- **FR-002**: The annotation's value MUST be the decimal's text rounded to eight fractional digits,
  with a halfway value rounded away from zero. Where the rounded value has more than 30 integer
  digits, or the text is not a decimal, the annotation MUST be null. The rule for a zero written with
  many integer digits MUST be the one the annotation has today, with the new precision and scale.
- **FR-013**: The rounding of FR-002 is a divergence from the specification's round-half-even. It
  MUST be documented as such, with the values it affects (text exactly halfway at the ninth
  fractional digit) and a link to aehrc/parquet-on-fhir#17.

**The engine's numbers**

- **FR-003**: System.Decimal MUST stay `DECIMAL(38,6)`. Arithmetic MUST be unchanged: six fractional
  digits, rounded half-up as Spark rounds, with up to 32 integer digits. The FHIRPath deviation
  recorded in FR-035 of `specs/001-parquet-on-fhir/spec.md` stays, and MUST state that arithmetic
  results are rounded half-up.
- **FR-004**: Every conversion of a decimal text to System.Decimal MUST give the annotation's value
  (FR-002) rounded half-up to six fractional digits, and MUST give null where the annotation would be
  null. This covers stored text without an annotation, `toDecimal()` and the other conversions of a
  string to a decimal, a quantity's value, and the values of search parameters. Decimal literals are
  unchanged.
- **FR-005**: Reading a stored annotation MUST give the annotation rounded half-up to six fractional
  digits, so that for a decimal stored by Pathling it gives exactly what FR-004 gives for its text.
- **FR-006**: A decimal whose number is null by FR-004 or FR-005 MUST be empty, as a decimal outside
  the range is today.
- **FR-007**: The engine's System.Quantity MUST keep carrying its value's annotation at
  System.Decimal's type, filled by FR-004 or FR-005.

**The canonical quantity**

- **FR-008**: The canonical value of a quantity MUST be converted from the quantity's value rounded to
  eight fractional digits by FR-002, for stored quantities and for quantities the engine builds
  (literals, `toQuantity()`, unit conversion) alike, and the value of a quantity search parameter MUST
  be canonicalised the same way. Where that value is null, the quantity MUST have no canonical
  annotations. The eight places apply to a stored quantity compared directly; once a stored quantity
  is converted to a System quantity (`toQuantity()`, a union, `distinct()`), its canonical form MUST
  follow its six-place System.Decimal value, carrying the stored canonical form where no digit was
  lost in narrowing (owner decision 2026-12-01).

**Data written before this change**

- **FR-009**: An annotation stored at a decimal type other than `DECIMAL(38,8)` MUST still be read,
  by narrowing it to System.Decimal as FR-005 does. Results over such data, and merging it with data
  written after this change, are not supported, and the documentation MUST say so. No migration is
  provided, because no release wrote it.

**Documentation and verification**

- **FR-010**: The storage-layout contract, the engine-semantics contract, the data model and FR-002,
  FR-035 and FR-059 of `specs/001-parquet-on-fhir/spec.md`, and the site's schema page MUST describe
  the annotation's type and rounding, the decoding rule, and the 30-digit range of stored decimals.
- **FR-011**: The user-visible changes MUST be recorded for the release notes: the annotation's type
  and rounding, the decoding through eight places and the values it changes (FR-004's double
  rounding), and stored decimals with 31 or 32 integer digits becoming empty.
- **FR-012**: Each existing test whose expected value changes MUST be listed with its old and new
  values and approved by the owner before it is changed.

### Key Entities

- **Decimal text**: The stored value of a FHIR decimal, kept as written. The source of every number.
- **Numeric annotation**: The decimal's value at `DECIMAL(38,8)`, rounded half-up, or null. Stored
  beside the text as the specification defines, and read by the engine as a fast path.
- **System.Decimal**: The engine's decimal, `DECIMAL(38,6)`. Every decimal the engine computes with,
  derived from the annotation's value by rounding half-up to six places.
- **Canonical quantity**: A quantity's value converted to its canonical unit, held as a scaled
  integer. Converted from the annotation's value.

## Success Criteria _(mandatory)_

### Measurable Outcomes

- **SC-001**: In tables Pathling writes, every `__numeric` field has the type `DECIMAL(38,8)`, and for
  every case of a rounding corpus its value equals the text rounded half-up to eight places by an
  independent reference.
- **SC-002**: For every expression in a parity corpus covering decimals and quantities, the results
  over annotated data, unannotated data and data with the numeric annotation disabled are identical.
- **SC-003**: `toDecimal()` and stored text give identical numbers for every text in the rounding
  corpus.
- **SC-004**: The full build of the core libraries passes, with every changed test expectation
  approved under FR-012 and no FHIRPath conformance exclusion added.
- **SC-005**: Every document named in FR-010 states the new rule and the divergence of FR-013, and
  none still gives `DECIMAL(38,6)` as the annotation's type.

## Assumptions

- 11.0.0 is not released (the core version is `11.0.0-SNAPSHOT`), so no released Pathling wrote
  `DECIMAL(38,6)` annotations. The change ships in the 11.0.0 line.
- The engine runs in the `trust` mode of #2367: it takes a stored annotation as given, whoever wrote
  it.
- An annotation written by another implementation that complies with the specification differs from
  Pathling's only for text exactly halfway at the ninth fractional digit. FR-005 then gives a number
  that differs from Pathling's own by at most `0.000001`, and only where that eight-place value is
  itself halfway at the seventh digit.
- The narrowing to six places rounds half-up, like the annotation (owner, 2026-12-01). It keeps
  every decoding a native cast, uses one rounding mode throughout, and leaves today's result
  unchanged for text halfway at the seventh digit.
- The view output of a stored decimal is its stored text and is not affected. `fhirPathToColumn` and
  `$fhirpath` keep returning System.Decimal.
- The FHIRPath conformance exclusions for eight-digit decimals (#2144) stay, because System.Decimal
  keeps six digits.
