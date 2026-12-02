# Contract: the `numeric` annotation

How the `numeric` annotation of a decimal appears to any reader of a table Pathling writes. FR-010
folds this into the decimal section of `specs/001-parquet-on-fhir/contracts/storage-layout.md`.

## Field

| Element                 | Field                         | Parquet                    | Logical type    |
| ----------------------- | ----------------------------- | -------------------------- | --------------- |
| A `decimal` element `x` | `_x.__numeric`                | `fixed_len_byte_array(16)` | `DECIMAL(38,8)` |
| A `Quantity`'s `value`  | `<quantity>._value.__numeric` | `fixed_len_byte_array(16)` | `DECIMAL(38,8)` |

Written where the numeric annotation is switched on, and declared at this type by a defined schema
that includes it.

## Value

- The element's text rounded to eight fractional digits, with a halfway value rounded **away from
  zero**.
- Null where the text is not a decimal, where the rounded value is non-zero and has more than 30
  integer digits, or where any value has more than 38 integer digits.

| Text                                       | Annotation    | Specification (half-even) |
| ------------------------------------------ | ------------- | ------------------------- |
| `1.123456785`                              | `1.12345679`  | `1.12345678`              |
| `1.1234567851`                             | `1.12345679`  | `1.12345679`              |
| `0.000000005`                              | `0.00000001`  | `0.00000000`              |
| `-0.000000005`                             | `-0.00000001` | `0.00000000`              |
| `1e-9`                                     | `0.00000000`  | `0.00000000`              |
| 31 integer digits                          | null          | does not fit              |
| `999999999999999999999999999999.999999995` | null          | does not fit              |

## Divergence from the specification

The specification
([decimal values](https://github.com/aehrc/parquet-on-fhir/blob/0377d7dcff/README.md#decimal-values))
rounds half-even. Pathling rounds half away from zero, because that is what a cast from text to a
decimal does in Spark and other SQL engines, and an exact half-even rounding of text is not available
as a native Spark expression. The annotations differ only where the text is exactly halfway at the
ninth fractional digit, as in the first, third and fourth rows above. aehrc/parquet-on-fhir#17,
"`numeric` annotation: reconsider round-half-even in favour of half away from zero", asks for the
specification to change.

## Reading

Under `trust`, Pathling takes a stored annotation as given; it is the engine's System.Decimal,
`DECIMAL(38,8)`, unchanged (ADR-0009). An annotation stored at another decimal type, such as
`DECIMAL(38,6)` by a pre-release 11.0.0 build, is still read, by casting it to System.Decimal, but
results over it are not supported.

_Superseded (2026-12-01)_: Pathling narrowed the annotation, half-up, to a System.Decimal of
`DECIMAL(38,6)`.
