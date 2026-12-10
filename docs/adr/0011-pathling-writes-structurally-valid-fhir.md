# Pathling writes FHIR JSON and XML that are valid up to their structure

Whatever Pathling has stored, the FHIR JSON and XML it writes conform at levels
1 to 3 of [conformance](../conformance.md#conformance-levels): they are
well-formed, they follow the encoding rules of their format, and every element
has the cardinality, and in JSON the type, its definition gives. So any FHIR
parser can read them, Pathling included. ADR-0010 lets invalid values into
storage; this decision keeps them from leaving it in a form FHIR forbids.

Level 4 is not promised. A value invalid only at level 4 is written as stored
where the format allows it, as a `birthDate` of `2020-02-30` or a `code` of
`" male"` is written as that text. A reader that checks values can reject it,
as it would the same value from any other source.

In both formats, an empty string is left out, as both forbid it, where it is
stored by a producer that keeps it, though ADR-0012 reads it as absent. In XML,
an element left with nothing to write is left out with it.

In JSON:

- A value that cannot be written in the JSON type its definition gives is left
  out, with its id and extensions kept in `_x`.
- A stored decimal is written as a JSON number. Text that is a JSON number is
  written as stored. Other text that `try_cast` to `DECIMAL(38,8)` reads is
  written as that number, without trailing zeros. Any other text is left out.
- In a repeating primitive, a position with no value is written as `null` only
  where the `_` array has content at that position, and is otherwise left out
  of both arrays.

## Considered options

- **Write an invalid decimal as a JSON string.** Rejected: it breaks level 3,
  and reading it back would need a defined schema that declares the field as
  text.
- **Leave out every value invalid at level 4.** Rejected: it would need the
  level 4 check that ADR-0010 leaves to a validator, and it would lose text that
  is still useful to a reader, where writing it breaks no rule of the encoding.
- **Fail the write.** Rejected: one invalid value would stop the export of every
  resource of its type, while ADR-0012 lets queries over the same data succeed.
- **Make the treatment of invalid values an option of the writer.** Rejected:
  one behaviour, for the reasons ADR-0010 gives.
- **Write a bare `null` in an array.** Rejected: FHIR JSON allows a `null` in a
  primitive's array only where the `_` array has an entry at that position.

## Consequences

Pathling can read back everything it writes. A position left out of a
primitive's array shifts the positions after it, so an index into the written
array can differ from one into the stored array.
