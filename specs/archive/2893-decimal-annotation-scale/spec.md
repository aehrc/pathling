# Feature Specification: Decimal annotation at eight fractional digits

**Feature**: `2893-decimal-annotation-scale`
**Issue**: [#2893](https://github.com/aehrc/pathling/issues/2893), "Consider 8 fractional digits for
System.Decimal", a follow-up of #2367 (Parquet on FHIR)
**Created**: 2026-12-01
**Status**: Draft, revised 2026-12-02 by ADR-0009

## Background

The Parquet on FHIR specification now gives the `numeric` annotation of a decimal the type
`DECIMAL(38,8)`, holding the element's value rounded to eight fractional digits with round-half-even
([decimal values](https://github.com/aehrc/parquet-on-fhir/blob/0377d7dcff/README.md#decimal-values),
aehrc/parquet-on-fhir#6, "Use DECIMAL(38,8) for the numeric annotation", merged 2026-11-26). Pathling
stores `__numeric` at `DECIMAL(38,6)`, so the tables it writes do not comply.

**Revision of 2026-12-02.** The engine's System.Decimal moves to `DECIMAL(38,8)` with the
annotation
([ADR-0009](../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md), "System.Decimal
holds eight fractional digits; arithmetic follows Spark"). The first version of this specification
kept System.Decimal at `DECIMAL(38,6)` under the eight-place annotation (owner, 2026-12-01). That
gave every decimal two values, an eight-place stored one and a six-place computed one, and every
operation had to choose between them: text was rounded twice, canonical forms carried at eight
places disagreed with those recomputed at six, and the choice grew generated code past Java's
method limit. With one scale, stored values, decoded text, literals, comparison and equality and
canonical quantities all use the same eight-place value.

Arithmetic uses Spark's decimal operators as they are. Spark derives a result's type from its
operands' declared types and keeps at least six fractional digits when a result would need more
than 38 digits: with both operands at `DECIMAL(38,8)`, `+` and `-` keep seven fractional digits and
`*` and `/` six, rounded half away from zero, and the result is cast back to System.Decimal. This is
a documented deviation from FHIRPath until #3050, "Make FHIRPath decimal arithmetic exact at eight
fractional digits". System.Decimal holds 30 integer digits, where `DECIMAL(38,6)` held 32.

Pathling rounds the annotation half away from zero ("half-up"), not half-even (owner, 2026-12-01).
Casting text to a decimal rounds half-up in Spark and in the other SQL engines checked, and half-even
from text needs a user-defined function or a rewrite of the text. Half-up keeps every decoding a
native cast. This is a documented divergence from the specification, and
aehrc/parquet-on-fhir#17, "`numeric` annotation: reconsider round-half-even in favour of half away
from zero", asks upstream to change the rule. The two modes differ only for text that is exactly
halfway at the ninth fractional digit.

The engine gives the same answer whether a decimal is annotated or not, because every decimal text
becomes System.Decimal by the same cast that computes the annotation.

_Superseded background (2026-12-01)_: the issue proposed moving System.Decimal to `DECIMAL(38,8)`,
and that was first rejected because of Spark's narrowing of arithmetic; only the stored annotation
moved, and the engine decoded every text through the annotation and narrowed it to six places.
ADR-0009 records why that was reversed.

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
stored decimal is its annotation's value, computed from its text in the one way.

**Why this priority**: A stored annotation is only the engine's fast path to the number. If the
annotation and the text gave different numbers, a query's result would depend on how the data was
written, which is a correctness defect.

**Independent Test**: Evaluate a corpus of expressions over decimals and quantities against the same
resources read with annotations, without annotations, and with the numeric annotation disabled, and
compare the results.

**Acceptance Scenarios**:

1. **Given** a stored decimal `0.1234565`, **When** it is read on any of the three paths, **Then**
   its value is `0.1234565` (was `0.123457` under the first design).
2. **Given** a stored decimal `0.123456495`, **When** it is read on any path, **Then** its value is
   `0.12345650`, rounded once (was `0.123457`, rounded twice).
3. **Given** a stored decimal with 31 integer digits, **When** it is read on any path, **Then** it is
   empty, as a decimal outside the range already is.
4. **Given** the string `'0.123456495'`, **When** `toDecimal()` is evaluated on it, **Then** the
   result is `0.12345650`, the same as the stored decimal of scenario 2.
5. **Given** stored decimals `1.00000001` and `1.00000002`, **When** they are compared, **Then**
   they are not equal and the first is less than the second, on every path.
6. _Moved to User Story 5_: arithmetic.

---

### User Story 3 - The canonical quantity agrees with the stored annotation (Priority: P2)

A data engineer encodes quantities with canonical annotations. The canonical value is converted from
the same eight-place value as the quantity's `numeric` annotation, so the two annotations in a row
agree.

**Why this priority**: The canonical value is computed from a decoded value, and the decoded value
it uses changes with this feature. It needs a defined rule, but a wrong rule affects only
quantities with more than six fractional digits. With one scale, a quantity's canonical form is the
same whether it was carried from storage or computed, so the rule is the same for stored, parsed,
literal and System quantities.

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
5. **Given** a stored quantity `1.0000001 g`, on annotated and unannotated data alike (ADR-0009),
   **Then** `valueQuantity = 1 'g'` is false, `valueQuantity.toQuantity() = 1 'g'` is false,
   `valueQuantity.toQuantity() = valueQuantity` is true, and `(valueQuantity | 1 'g').count()` is 2.
   (Under the first design's option B the second was true and the last was 1.)
6. **Given** the string `'1.0000001 \'g\''`, **When** `.toQuantity().toQuantity('mg')` is evaluated,
   **Then** it equals `1000.0001 'mg'`.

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
   type and rounding, System.Decimal at eight places, the precision of each arithmetic operator,
   the range of 30 integer digits, literal range errors, and unit conversion rounded once.
3. **Given** the engine-semantics contract and the site's FHIRPath page, **When** a reader looks up
   arithmetic, **Then** they state the precision each operator keeps, as the FHIRPath deviation, with
   a link to #3050.

---

### User Story 5 - Arithmetic precision is predictable and documented (Priority: P2)

An analyst computes with decimals and needs to know how many digits a result keeps. Each operator
keeps the precision Spark gives it, which the documentation states and the tests pin, so the
deviation from FHIRPath's eight digits is known rather than discovered.

**Why this priority**: The deviation is visible only in the seventh and eighth digits, but it makes
`x + 0 = x` false for some `x`, which surprises anyone who meets it undocumented.

**Independent Test**: Evaluate each operator with each kind of operand (stored or computed decimal,
decimal literal, integer) on values with a nonzero seventh and eighth digit, and compare the result
type and value with the documented precision.

**Acceptance Scenarios**:

1. **Given** a stored decimal `x = 1.00000001`, **When** `x + 0` is evaluated, **Then** the result is
   `1.00000000`: seven places rounded half up, cast back to System.Decimal, so `x + 0 = x` is false.
2. **Given** `x = 1.12345679` at System.Decimal, **When** `x * 1` and `x / y` with `y = 1` at
   System.Decimal are evaluated, **Then** each gives `1.12345700`: six places rounded half up, cast
   back to System.Decimal.
3. **Given** `x = 1.12345678`, **When** `x / 2` is evaluated with an integer `2`, **Then** the
   integer is converted to System.Decimal before dividing, as FHIRPath's implicit conversion
   requires, so the result keeps six places, `0.56172800`, as `x / y` with `y = 2` at
   System.Decimal does (owner, 2026-12-02, OQ1 in `evidence/expectation-changes.md`).
4. **Given** two decimals whose sum is `1e30` or more, **When** they are added, **Then** the result
   is empty.
5. **Given** the result of any operator, **When** its type is read, **Then** it is System.Decimal,
   `DECIMAL(38,8)`.

### Edge Cases

- A value exactly halfway at the ninth fractional digit, positive and negative: rounds away from
  zero (`-0.000000005` gives `-0.00000001`). This is the only case where the annotation differs
  from the specification's.
- A value exactly halfway at the seventh fractional digit, such as `0.1234565`: kept, at eight
  places (was rounded up to `0.123457`).
- Double rounding: none. Text is rounded once, to eight places, so `0.123456495` is `0.12345650`
  (the first design gave `0.123457`).
- Rounding that carries into a further integer digit, such as 30 nines followed by `.999999995`: the
  rounded value has 31 integer digits, so the annotation is null and the decimal is empty.
- A zero written with many integer digits or an exponent, such as `0e10`: follows the range rule the
  annotation has today, with the new limits.
- Text that is not a decimal: no annotation, and the decimal is empty, as today.
- Text with an exponent, such as `1e-9`: decodes as the number it denotes, giving `0.00000000` at
  eight places.
- A decimal literal: up to eight fractional digits and 30 integer digits. A literal with more
  fractional digits is an error, as one with more than six is today, so no literal is rounded.
- A computed value with 31 or 32 integer digits, such as the product of two large decimals: empty,
  as System.Decimal holds 30 integer digits (was a value under the first design).
- A quantity literal of `1e30` or more: an error at parse time, as a decimal literal is (owner,
  2026-12-02). This supersedes the decision of 2026-12-01 that it keeps its value. A stored or
  computed value of `1e30` or more is empty.
- An arithmetic result with fewer than eight fractional digits: cast back to System.Decimal, so it
  prints with eight places but its seventh and eighth digits are zero where Spark dropped them.
- `mod`: keeps eight places at `(38,8)`, so it is exact.
- An annotation stored at another decimal type, such as `DECIMAL(38,6)` by a pre-release 11.0.0
  build: read by casting it to System.Decimal, but results are not guaranteed to match its text.
- A view's output of a decimal: a string, whether the column declares `decimal` or not and whether
  the decimal is stored or computed (decision 76), so no view column is `decimal(38,8)`. The string
  is the text of the System.Decimal number without trailing zeros, for a stored decimal too until
  ticket 16 keeps its stored text (`1.123456789` gives `1.12345679`). A decimal is `DECIMAL(38,8)`
  where it leaves the engine as a number, through `fhirPathToColumn` and `$fhirpath`. _Corrected
  2026-12-02 (T059); this said that a view column of type `decimal` is `decimal(38,8)` and that a
  stored decimal's output is its stored text._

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

- **FR-003**: System.Decimal MUST be `DECIMAL(38,8)`, the annotation's type (ADR-0009). Every value
  of 10^30 or more, stored, decoded or computed, MUST be empty. _Revised 2026-12-02; was: System.Decimal
  stays `DECIMAL(38,6)` with arithmetic unchanged._
- **FR-004**: Every conversion of a decimal text to System.Decimal MUST give the annotation's value
  (FR-002), rounded once, and MUST give null where the annotation would be null. This covers stored
  text without an annotation, `toDecimal()` and the other conversions of a string to a decimal, a
  quantity's value, and the values of search parameters. _Revised 2026-12-02; was: the annotation's
  value rounded half-up to six places._
- **FR-005**: Reading a stored annotation MUST give the annotation's value unchanged, so that for a
  decimal stored by Pathling it gives exactly what FR-004 gives for its text. _Revised 2026-12-02;
  was: narrowed to six places._
- **FR-006**: A decimal whose number is null by FR-004 or FR-005 MUST be empty, as a decimal outside
  the range is today.
- **FR-007**: The engine's System.Quantity MUST keep carrying its value's annotation at
  System.Decimal's type, filled by FR-004 or FR-005.

**Arithmetic and literals** (added 2026-12-02, ADR-0009)

- **FR-014**: Decimal arithmetic MUST use Spark's decimal operators with the session's default
  precision handling, and cast each result to System.Decimal with a safe cast. The precision each
  operator keeps for each kind of operand (System.Decimal, decimal literal, integer) MUST be pinned
  by tests and documented as the FHIRPath deviation of FR-035 of `specs/001-parquet-on-fhir/spec.md`,
  with a link to #3050. Every operator that returns a decimal, including integer division, MUST
  return System.Decimal.
- **FR-015**: A decimal literal MUST be accepted with up to eight fractional digits and up to 30
  integer digits, and rejected beyond them as today. A decimal literal is System.Decimal,
  `DECIMAL(38,8)`, whatever its own digits, and so is the result of a conversion to Decimal; a
  quantity literal with more than 30 integer digits MUST be rejected at parse time too (owner,
  2026-12-02).
- **FR-016**: FHIRPath conformance cases that fail only because arithmetic keeps fewer than eight
  fractional digits MUST be excluded, in one block that names #3050. No other exclusion is added
  (owner, 2026-12-02).

**The canonical quantity**

- **FR-008**: The canonical value of a quantity MUST be converted from the quantity's System.Decimal
  value, which is its value rounded to eight fractional digits by FR-002, for stored quantities and
  for quantities the engine builds (literals, `toQuantity()`, unit conversion) alike, and the value
  of a quantity search parameter MUST be canonicalised the same way. Where that value is null, the
  quantity MUST have no canonical annotations. A stored quantity converted to a System quantity
  (`toQuantity()`, a union, `distinct()`) MUST keep the same canonical form, carried where the
  schema stores it. _Revised 2026-12-02 (ADR-0009); the owner decision of 2026-12-01, that a converted
  quantity follows its six-place value, is withdrawn._

**Data written before this change**

- **FR-009**: An annotation stored at a decimal type other than `DECIMAL(38,8)` MUST still be read,
  by casting it to System.Decimal. Results over such data, and merging it with data
  written after this change, are not supported, and the documentation MUST say so. No migration is
  provided, because no release wrote it.

**Documentation and verification**

- **FR-010**: The storage-layout contract, the engine-semantics contract (rule A and the decimal
  rules), the data model and FR-002, FR-035 and FR-059 of `specs/001-parquet-on-fhir/spec.md`,
  ADR-0003 and its amendment of 2026-12-01, the design documents, and the site's schema and FHIRPath
  pages MUST describe the annotation's type and rounding, System.Decimal at eight places, the
  precision of arithmetic, and the 30-digit range.
- **FR-011**: The user-visible changes MUST be recorded for the release notes: the annotation's type
  and rounding, System.Decimal at `DECIMAL(38,8)` (as `fhirPathToColumn` and `$fhirpath` return it;
  view columns stay strings), literals with up to eight fractional digits, the precision of each
  arithmetic operator, decimal and quantity literals of 10^30 or more becoming errors and every
  other value of 10^30 or more becoming empty, and unit conversion rounded once, at eight places.
  _Corrected 2026-12-02 (T059); this said view columns of type `decimal` become `decimal(38,8)`._
- **FR-012**: Each existing test whose expected value changes MUST be listed with its old and new
  values and approved by the owner before it is changed. This covers Java tests, the YAML
  conformance cases and their exclusions, the Python and R tests, and documentation examples.

### Key Entities

- **Decimal text**: The stored value of a FHIR decimal, kept as written. The source of every number.
- **Numeric annotation**: The decimal's value at `DECIMAL(38,8)`, rounded half-up, or null. Stored
  beside the text as the specification defines, and read by the engine as a fast path.
- **System.Decimal**: The engine's decimal, `DECIMAL(38,8)`, the annotation's type. Every decimal the
  engine computes with; for a stored decimal, the annotation's value. Arithmetic results are cast to
  it with the precision Spark gives each operator.
- **Canonical quantity**: A quantity's value converted to its canonical unit, held as a scaled
  integer. Converted from the System.Decimal value, which is the annotation's value.

## Success Criteria _(mandatory)_

### Measurable Outcomes

- **SC-001**: In tables Pathling writes, every `__numeric` field has the type `DECIMAL(38,8)`, and for
  every case of a rounding corpus its value equals the text rounded half-up to eight places by an
  independent reference.
- **SC-002**: For every expression in a parity corpus covering decimals and quantities, the results
  over annotated data, unannotated data and data with the numeric annotation disabled are identical.
- **SC-003**: `toDecimal()` and stored text give identical numbers for every text in the rounding
  corpus.
- **SC-004**: The full build of the core libraries, and the Python and R tests, pass, with every
  changed test expectation approved under FR-012 and no FHIRPath conformance exclusion added except
  the eight-place arithmetic block of FR-016.
- **SC-005**: Every document named in FR-010 states the new rule and the divergence of FR-013, and
  none still gives `DECIMAL(38,6)` as the annotation's type or as System.Decimal's.
- **SC-006**: For every operator and kind of operand, a test pins the result's precision, and the
  documented precision matches it (FR-014).
- **SC-007**: For every quantity in the parity corpus, the canonical form compared directly, after
  `toQuantity()`, in a union and after `distinct()` is the same, on annotated and unannotated data.

## Assumptions

- 11.0.0 is not released (the core version is `11.0.0-SNAPSHOT`), so no released Pathling wrote
  `DECIMAL(38,6)` annotations. The change ships in the 11.0.0 line.
- The engine runs in the `trust` mode of #2367: it takes a stored annotation as given, whoever wrote
  it.
- An annotation written by another implementation that complies with the specification differs from
  Pathling's only for text exactly halfway at the ninth fractional digit, by `0.00000001`.
- _Withdrawn 2026-12-02_: the narrowing to six places (owner, 2026-12-01). There is no narrowing.
- A view outputs every decimal as a string, the text of its System.Decimal number without trailing
  zeros, until ticket 16 outputs a stored decimal as its stored text (decision 76).
  `fhirPathToColumn` and `$fhirpath` keep returning System.Decimal, now at `DECIMAL(38,8)`.
  _Corrected 2026-12-02 (T059); this said the view output of a stored decimal is its stored text._
- The session runs with `spark.sql.decimalOperations.allowPrecisionLoss` at its default, `true`. The
  precision of FR-014 is stated for that setting.
- The FHIRPath conformance exclusions for eight-digit decimal literals (#2144) are rechecked: some
  are expected to pass, and the rest are reclassified (research R16).
