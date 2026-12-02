# Data Model: Decimal annotation at eight fractional digits

**Revised 2026-12-02** by [ADR-0009](../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md):
System.Decimal is the annotation's type, so a stored decimal has one number, not two. The model of
the first design is kept at the end as history.

A stored decimal passes through up to three values. Each is derived from the one before it, so every
path that reaches a later value gives the same result.

```text
decimal text ──annotate──▶ numeric annotation = System.Decimal ──convert──▶ canonical quantity
  (string)                 DECIMAL(38,8), half-up                           (quantities only)
                                 │
                                 └──arithmetic (Spark)──▶ System.Decimal, 7 or 6 digits kept
```

## Decimal text

- **Stored as**: the element's string value, as written.
- **Rules**: any text. It is the source of every other value.
- **Unchanged** by this feature. A view outputs a decimal as the text of its System.Decimal number
  without trailing zeros, not its stored text, until ticket 16 (decision 76; corrected 2026-12-02,
  T059, where this said the view output was the stored text).

## Numeric annotation (`__numeric`)

- **Type**: `DECIMAL(38,8)`, on a decimal element's `_<name>.__numeric` and on a quantity's
  `_value.__numeric`, and declared at this type by a defined schema.
- **Value**: the text rounded to eight fractional digits, with a halfway value rounded away from zero.
- **Null when**: the text is null or not a decimal; the rounded value is non-zero with more than 30
  integer digits; or any value, zero included, has more than 38 integer digits.
- **Divergence**: the specification rounds half-even. The two differ only where the text is exactly
  halfway at the ninth fractional digit (aehrc/parquet-on-fhir#17).
- **Read** as System.Decimal unchanged; an annotation stored at another decimal type is cast to it.

## System.Decimal

- **Type**: `DECIMAL(38,8)`, the annotation's type (was `DECIMAL(38,6)`).
- **From a stored decimal or a string**: the annotation, stored or computed. Null where the annotation
  is null, and the decimal is then empty.
- **From a number that is not text** (an integer, a computed decimal): cast to the type with a safe
  cast; a value of `1e30` or more is null.
- **From a decimal literal**: up to eight fractional digits and 30 integer digits; beyond them the
  literal is an error.
- **Arithmetic**: Spark's operators, the result cast back to System.Decimal. With both operands at
  `DECIMAL(38,8)`, `+` and `-` keep seven fractional digits, `*` and `/` six, rounded half away from
  zero, and `mod` eight. A decimal literal is System.Decimal, and an integer operand is converted to
  it (owner, 2026-12-02), so every operand is `(38,8)` and each operator has this one precision
  (research R13). The division of two integers converts only its numerator and keeps eight places
  (owner, 2026-12-02). A documented FHIRPath deviation until #3050.
- **Comparison and equality**: at eight places, on the one value.

## Canonical quantity (`__canonical_code`, `__canonical_value_exact`)

- **Source**: the quantity's System.Decimal value, which is the eight-place value, for stored
  quantities, quantities the engine builds and the values of quantity search parameters alike.
- **Null when**: that value is null, or the unit has no canonical form, as today.
- **Carried or computed**: a stored quantity, and the System quantity it converts to
  (`toQuantity()`, a union, `distinct()`), carries the stored canonical form where its schema has it;
  otherwise it is computed where a comparison reads it. Both come from the same value, so they agree.
- **A quantity parsed from text** (`toQuantity()` of a string): canonicalised as a literal of the
  same text is.

## State transitions

None. The values are derived, not updated.

## Superseded: the two-scale model (2026-12-01)

The first design kept System.Decimal at `DECIMAL(38,6)` under the eight-place annotation:

```text
decimal text ──annotate──▶ numeric annotation ──narrow──▶ System.Decimal
  (string)                 DECIMAL(38,8), half-up          DECIMAL(38,6), half-up
                                 │
                                 └──convert──▶ canonical quantity (quantities only)
```

Text was rounded twice (`0.123456495` gave `0.123457`); a number that was not text was cast straight
to `DECIMAL(38,6)` and kept 32 integer digits; literals kept six fractional digits; and a stored
quantity converted to a System quantity followed its six-place value, carrying the stored canonical
form only where narrowing lost no digit (owner, 2026-12-01). ADR-0009 records why this was replaced.
