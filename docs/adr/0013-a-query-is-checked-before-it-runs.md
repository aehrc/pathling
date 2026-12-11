# A query is checked before it runs

A query is written by the user who runs it, who can correct it. So unlike data,
which Pathling reads and cannot reject (ADR-0010), a query that Pathling cannot
evaluate as written fails, and fails before it reads any data.

This covers everything a query carries besides the data it reads: a FHIRPath
expression, and a SQL on FHIR view with its columns and constants. Each is
checked as it is built, and fails where:

- it does not parse, or names a function, a type or an element that does not
  exist;
- a literal or a constant holds a value its System type cannot hold, such as a
  decimal with more integer digits or more fractional digits than
  System.Decimal keeps.

For example, a decimal literal of 31 integer digits fails the expression before
any data is read, where System.Decimal holds 30:

```fhirpath
value.ofType(Quantity).value > 1234567890123456789012345678901.0
```

A view's constant is held to the same rule:

```json
"constant": [{"name": "big", "valueDecimal": 1234567890123456789012345678901}]
```

Out of scope: the errors FHIRPath requires as an expression runs on valid
data, such as a single-item function given several items, which depend on the
data and follow the FHIRPath specification.

## Considered options

- **Treat a literal or a constant that does not fit as empty**, as a stored
  value that does not fit is (ADR-0012). Rejected: a stored value is data
  Pathling cannot reject, while a literal or a constant is part of the query,
  which its author can correct, so an empty result would hide a mistake the
  author would want to see.
- **Round a literal or a constant with more fractional digits than its type
  keeps.** Rejected for the same reason: the query would silently compute with
  a value other than the one written.

## Consequences

A query that passes the check can still give empty results where the data holds
invalid values (ADR-0012), but not because of a value written in the query.
