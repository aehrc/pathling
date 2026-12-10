# Rulings

The accepted readings of rules that are unclear, or that contradict themselves:
external specifications, [principles](principles.md) and
[architecture decisions](adr/) alike. A ruling interprets a rule; it does not
depart from it. A reading that contradicts the rule's text is a
[deviation](deviations.md) instead.

Each entry names the rule and what is unclear in it, gives the reading adopted
with a concrete example, and says why. An entry does not name the
tests that hold it, since a ruling can be made when a specification is written,
before any test exists. Code and tests that rely on a ruling cite its id
instead. Where a ruling breaks a law a reader would expect, such as an index
matching a stored position, its entry says so under **Surprising**.

A ruling's id is not reused. RUL-8, on metadata groups beyond a primitive's
values, contradicted the text of Parquet on FHIR, and is now
[DEV-13](deviations.md#dev-13-a-primitives-metadata-groups-are-kept-beyond-its-values).
RUL-3, on null positions in a primitive's array,
followed from FHIR JSON once Parquet on FHIR gives each field FHIR JSON's
meaning. RUL-5 and RUL-6, which read how the engine treats an invalid value,
are now examples in
[ADR-0012](adr/0012-what-pathling-makes-of-data-fhir-forbids.md),
which decides it.

## RUL-1. Quantity search parameter format

**FHIR Spec Reference:** [Search - Quantity](https://hl7.org/fhir/search.html#quantity)

### Issue

The FHIR specification defines the quantity search format as `[prefix][number]|[system]|[code]` but does not clearly specify:

1. Which combinations of empty/present system and code are valid
2. The semantics of an empty system component (e.g., `5.4||kg`)

### Clarification

Based on analysis of the token search parameter specification and practical considerations, Pathling implements the following interpretation:

#### Valid Formats

| Format                       | Example                              | System | Code  | Description                     |
| ---------------------------- | ------------------------------------ | ------ | ----- | ------------------------------- |
| `[number]`                   | `5.4`                                | any    | any   | Value-only search               |
| `[number]\|[system]\|[code]` | `5.4\|http://unitsofmeasure.org\|kg` | exact  | exact | Full match with system and code |
| `[number]\|\|[code]`         | `5.4\|\|kg`                          | any    | exact | Match code in any system        |

#### Invalid Formats

| Format                 | Example                            | Reason                                            |
| ---------------------- | ---------------------------------- | ------------------------------------------------- |
| `[number]\|[system]\|` | `5.4\|http://unitsofmeasure.org\|` | Empty code with non-empty system is not supported |

#### System Semantics

An empty or omitted system component is interpreted as "match any system" (no constraint). This differs from token search where `|[code]` specifically matches resources where the system is not present (null).

**Rationale:** The quantity search format `[number]|[system]|[code]` is structurally different from token search `[system]|[code]`. Requiring users to match null-system quantities would be an unusual use case, and the simpler "any system" interpretation is more practical.

---

## RUL-2. Quantity search UCUM normalisation

**FHIR Spec Reference:** [Search - Quantity](https://hl7.org/fhir/search.html#quantity)

### Issue

The FHIR specification mentions that quantity searches "should" support UCUM unit conversion but does not specify the exact implementation details:

1. When should normalization be applied?
2. How should failures in normalization be handled?
3. Should range semantics (eq/ne) apply to canonicalized values?

### Clarification

Pathling implements UCUM normalization with the following behavior:

#### When UCUM Normalization Applies

UCUM normalization is applied when **all** of the following conditions are met:

1. The search specifies a system component
2. The system is the UCUM system (`http://unitsofmeasure.org`)
3. The search specifies a code component
4. The UCUM library successfully canonicalizes the search value and code

If any of these conditions is not met, the matcher falls back to standard value comparison.

#### Normalization Behavior

When UCUM normalization applies:

- The search value and code are canonicalized using the UCUM library
- Comparison is performed against pre-computed canonical values in the resource's Quantity struct
- This enables matching across equivalent unit representations (e.g., `1000|http://unitsofmeasure.org|mg` matches a resource with value `1 g`)

#### Range Semantics for Canonical Values

For `eq` and `ne` prefixes with canonical values, Pathling matches the **implicit range** of the search value, as it does for a number search and for a quantity search without a UCUM system. The specification's own example gives `5.4|http://unitsofmeasure.org|mg` the range 5.4 ± 0.05 mg.

1. The search value is rounded half-up to eight fractional digits, the scale of the stored `numeric` annotation, `DECIMAL(38,8)`, as the canonical form of a stored value is computed from its value at eight places. A search value with more than 30 integer digits has no canonical form, and matches nothing.
2. The implicit range is taken from the significant figures of the search value, so `5.40` has the narrower range [5.395, 5.405).
3. Both boundaries of the range are canonicalised, and the stored value's canonical value is compared with them. So `5.4|http://unitsofmeasure.org|mg`, the range [5.35, 5.45) mg, matches a stored `5.41 mg` and a stored `0.00541 g`, and `ne` matches neither.
4. A unit whose canonical value falls as its value rises, such as `[pH]`, reverses the order of the canonical boundaries, and the range still includes the lower boundary of the search value and excludes the upper.

The comparison prefixes `gt`, `ge`, `lt` and `le` compare the stored value's canonical value with the canonical form of the search value itself.

#### Fallback Behavior

If canonicalization fails (e.g., unknown unit, invalid code), the canonical form of the search value or of a boundary of its range has more than 38 integer digits, or the canonical search value does not lie strictly between the canonical boundaries (as for `[m/s2/Hz^(1/2)]`, which ucumate squares, so that the boundaries of `0` both canonicalise to 0.25), the matcher:

1. Does **not** throw an error
2. Falls back to standard value comparison with exact system/code matching, which also matches the implicit range under `eq` and `ne`
3. This ensures searches remain functional even for non-standard units

The same fallback applies to each stored UCUM quantity that has no canonical form. Because both paths match the implicit range, one search no longer matches some stored quantities by a range and others exactly.

---

## RUL-4. A System.Decimal does not carry the precision of its input

**Interprets:** [FHIRPath's Decimal type](https://hl7.org/fhirpath/#decimal),
which gives a range and a step size of 10^-8, but does not say whether a value
carries the precision it was written with, as a FHIR `decimal` must. FHIR
requires a `decimal`'s precision to be preserved, so `1.50` and `1.5` are
different FHIR content, while FHIRPath equality ignores trailing zeros. What
`toString()` of a FHIR `decimal` gives is not in question: it is converted to a
System.Decimal first, as the FHIR binding converts every FHIR primitive used in
an expression, and `toString()` gives the text of that.

**Ruling:** a System.Decimal is a number only. It keeps nothing of the text it
came from:

- an input with more fractional digits than System.Decimal holds is rounded to
  it ([ADR-0009](adr/0009-system-decimal-eight-places-spark-arithmetic.md));
- arithmetic is done at a fixed scale, whatever the precision of its operands,
  so a result has no precision of its own (DEV-16 gives the scale of each
  operator);
- `toString()` gives the value without trailing zeros.

The stored FHIR `decimal` keeps its text, so a SQL on FHIR column over the
element outputs it as stored.

**Example:** decimals stored as `1.50` and `1.123456789`:

```fhirpath
value.toString()          // '1.5' and '1.12345679'
(value * 2).toString()    // '3' and '2.246914'
```

**Surprising:**

- The same element gives two texts: a column over `value` outputs `1.50`, and
  a column over `value.toString()` outputs `1.5`.
- `1.5 * 2` gives `3`, not `3.0`: a result does not take its precision from
  its operands.

**Why:** FHIRPath equality ignores trailing zeros, so a System value that
carried them could not be told apart by any comparison, and keeping them would
need a precision beside every value through every operation.

---

## RUL-7. A column leaves out items with no value, and `forEach` passes them (provisional)

**Interprets:** [SQL on FHIR v2](https://sql-on-fhir.org/), which does not say
how a column and `forEach` treat a primitive element that has an id or
extensions but no value. FHIRPath's
[FHIR binding](https://hl7.org/fhir/fhirpath.html) separates a FHIR primitive,
an element with an `id`, extensions and a value, from the System value it
converts to, and a column holds values (spec 2884, FR-017a).

**Ruling:** a column converts to System values and leaves out every item with
none: NULL where the column is singular, omitted from a collection. `forEach`,
`forEachOrNull` and `repeat` pass elements unconverted, items with no value
included. Provisional until the question is settled upstream.

**Example:** a Patient's first given name has an id but no value:

```json
"given": [null, "Bob"],
"_given": [{"id": "g0"}, {"id": "g1"}]
```

Under `forEach: name.given`, with the columns `id`, the value and the index,
the rows are `(g0, NULL, 0)` and `(g1, Bob, 1)`. A collection column over
`name.given` gives `["Bob"]`.

**Surprising:** `forEach` over a path gives more rows than a collection column
over the same path has items: two rows, and one item.

**Why:** a column holds values, and an item with no value has none, while
`forEach` iterates elements, which can carry an id without a value.

**Tracked by:** [HL7/sql-on-fhir#444](https://github.com/HL7/sql-on-fhir/issues/444).
