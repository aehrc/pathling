# Pathling is not a FHIR validator

Pathling reads FHIR data for analysis; it does not validate it. Validating data
and making it conformant is the job of a separate tool, based on the HL7 FHIR
validator run in batch mode.

Pathling makes only static checks: of the schema a resource type is read with,
once per read (spec 2884, FR-003). It makes no per-row, runtime validation.
Within a schema that passes:

- an invalid value is read silently as empty (null);
- content the FHIR definitions do not describe is dropped from a read that
  infers its schema from JSON or XML, with one warning per resource type naming
  the paths dropped, and fails only where its name differs only in case from a
  name the definitions give at its level (spec 2884, R40). Otherwise valid data
  can then be used now for its known fields, and fully once such fields are
  supported ([#2925](https://github.com/aehrc/pathling/issues/2925)).

Input that is not well-formed JSON or XML, such as single-quoted JSON strings
or the number `NaN`, still fails the read. That is the container format, not
FHIR validation.

## Considered options

- **Fail every field the definitions do not describe**, in an inferred schema
  as in a defined or stored one. Rejected: users would have to edit their source
  data before Pathling could read any of it, and HL7's own fhirpath.js test
  resources carry four kinds of such content.
- **Drop such fields silently**, as earlier releases did. Rejected: the loss
  cannot be seen, and a field whose name differs only in case from an element's
  could be read in its place.
- **Validate each row** and report what does not conform. Rejected: it costs a
  pass over the data on every read, and duplicates a tool built for the purpose.

## Consequences

A read reports nothing about the content of the rows beyond the failures of the
schema check and the warning of dropped fields (spec 2884, FR-018). Data that is
read without error is not thereby shown to be valid FHIR. A field whose name differs
from a defined name only in case fails, because Spark cannot hold both spellings
apart. A JSON read with a defined schema drops keys the schema lacks
without a warning, until
[#3099](https://github.com/aehrc/pathling/issues/3099) detects them.
