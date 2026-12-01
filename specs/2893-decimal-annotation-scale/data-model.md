# Data Model: Decimal annotation at eight fractional digits

A stored decimal passes through up to four values. Each is derived from the one before it, so every
path that reaches a later value gives the same result.

```text
decimal text ──annotate──▶ numeric annotation ──narrow──▶ System.Decimal
  (string)                 DECIMAL(38,8), half-up          DECIMAL(38,6), half-up
                                 │
                                 └──convert──▶ canonical quantity (quantities only)
```

## Decimal text

- **Stored as**: the element's string value, as written.
- **Rules**: any text. It is the source of every other value.
- **Unchanged** by this feature, including in a view's output.

## Numeric annotation (`__numeric`)

- **Type**: `DECIMAL(38,8)`, on a decimal element's `_<name>.__numeric` and on a quantity's
  `_value.__numeric`, and declared at this type by a defined schema.
- **Value**: the text rounded to eight fractional digits, with a halfway value rounded away from zero.
- **Null when**: the text is null or not a decimal; the rounded value is non-zero with more than 30
  integer digits; or any value, zero included, has more than 38 integer digits.
- **Divergence**: the specification rounds half-even. The two differ only where the text is exactly
  halfway at the ninth fractional digit (aehrc/parquet-on-fhir#17).
- **Read** at whatever decimal type it was stored at, by narrowing it to System.Decimal.

## System.Decimal

- **Type**: `DECIMAL(38,6)`, unchanged.
- **From a stored decimal or a string**: the annotation, computed or stored, rounded half-up to six
  places. Null where the annotation is null, and the decimal is then empty.
- **From a number that is not text** (an integer, a computed decimal): cast directly, so a value with
  up to 32 integer digits is kept.
- **From a decimal literal**: unchanged, at most six fractional digits and 32 integer digits.
- **Arithmetic**: unchanged, six fractional digits, rounded half-up by Spark.

## Canonical quantity (`__canonical_code`, `__canonical_exact`)

- **Source**: the quantity's value as the numeric annotation, the eight-place value, for stored
  quantities, quantities the engine builds and the values of quantity search parameters alike.
- **Null when**: that value is null, or the unit has no canonical form, as today.
- **A quantity parsed from text** (`toQuantity()` of a string): carries its canonical form, computed
  when it is parsed from the eight-place value, as a literal of the same text does (owner,
  2026-12-02).
- **Once converted to a System quantity** (`toQuantity()`, a union, `distinct()`): the canonical form
  follows the six-place System.Decimal value, and the stored one is carried only where narrowing lost
  no digit (owner, 2026-12-01).

## State transitions

None. The values are derived, not updated.
