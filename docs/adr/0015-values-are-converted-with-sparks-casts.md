# Values are converted with Spark's casts

Where a FHIR value held as text becomes a typed value, and where FHIRPath
converts a String to a Decimal or a Boolean, Pathling uses Spark's `try_cast`.
It gives null where Spark cannot read the text, and a value wherever Spark can,
whether or not FHIR's or FHIRPath's grammar allows the text. It decides how an
XML integer is read, how a decimal's text becomes a System value, and what
`toDecimal()` and `toBoolean()` give for a String. An XML boolean, and a date or
a time, are read by FHIR's grammar.

## Considered options

- **Check each text against the grammar before casting it.** Rejected: it adds
  a pattern match per value, and a stored integer cannot hold a value that is
  present but invalid, so for an integer the check would make the value
  absent, which
  [ADR-0012](0012-what-pathling-makes-of-data-fhir-forbids.md) rejects. The
  rework of ingest ([#2883](https://github.com/aehrc/pathling/issues/2883)) is
  to check dates and decimals by a grammar shared with `fhir-schema`, and
  reassesses this decision for ingest.
- **Cast with Spark's ANSI cast.** Rejected: it fails the query on a value,
  which ADR-0012 rejects, and its result depends on the session's ANSI mode,
  which principle 3 rules out.

## Consequences

A value whose text FHIR or FHIRPath forbids can have a System value. Each of
these departs from a rule and is accepted as a cost of this decision:

- [DEV-19](../deviations.md#dev-19-an-integer-or-decimal-fhir-forbids-can-be-read-as-a-value),
  an integer or decimal FHIR forbids can be read as a value;
- [DEV-20](../deviations.md#dev-20-a-string-fhirpath-cannot-convert-to-a-decimal-or-a-boolean-can-convert),
  a string FHIRPath cannot convert to a decimal or a boolean can convert.

## Revisit when

- [#2883](https://github.com/aehrc/pathling/issues/2883), "Rework the ingest
  mechanism for per-value validation and lossless decimals", adds a grammar
  check for dates and decimals at ingest.
- Demand recorded on the issues of its costs shows a cost is higher than was accepted: [#3138](https://github.com/aehrc/pathling/issues/3138) (DEV-19) and
  [#3139](https://github.com/aehrc/pathling/issues/3139) (DEV-20).
