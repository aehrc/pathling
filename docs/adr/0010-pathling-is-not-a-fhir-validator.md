# Pathling is not a FHIR validator

Pathling reads FHIR data for analysis; it does not validate it. It is an
analytical system, not a transactional one: it reads data that others wrote and
that it cannot reject, as schema-on-read systems do. Validating data and making
it conformant is the job of a separate tool, based on the HL7 FHIR validator run
in batch mode.

Pathling checks what it can check without reading values, and does so before
any row of a resource type is stored or queried. It never fails a read on a
value. By the levels of [conformance](../conformance.md#conformance-levels):

| Level               | What Pathling does                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| ------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1. Container format | Input that is not well-formed JSON or XML fails the read, including JSON that only a lenient parser accepts, such as single-quoted strings or the number `NaN`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| 2. FHIR encoding    | Content FHIR JSON forbids does not fail the read. What it means is decided by [ADR-0012](0012-what-pathling-makes-of-data-fhir-forbids.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| 3. Structure        | The schema a resource type is read with is checked against the definitions before any row is read, and a failure fails that type, naming the path. A batch read of JSON or XML checks the schema inferred from its input, whether or not a schema is defined: it must give each field a type correctly encoded FHIR JSON could give it, and content the definitions do not describe is dropped from it with one warning per resource type naming the paths. A defined or stored schema must be a subset of the layout's fields, at its types. A stored schema may differ in two ways, and is then presented as Pathling stores it: `bigint` for an `unsignedInt` or a `positiveInt`, which Parquet on FHIR requires a reader to accept, is converted to `int`, and a field named as an annotation that cannot be used as it is dropped, with one warning per resource type naming the paths. |
| 4. Value            | An invalid value does not fail the read, and nothing is reported per value. What it means is decided by [ADR-0012](0012-what-pathling-makes-of-data-fhir-forbids.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| 5. Valid FHIR       | Not checked.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |

A defined schema is not a looser contract for the data. It selects a subset of
the layout's fields, at the layout's types (ADR-0007, ADR-0008), and the data
read with it must meet the same levels as data read without one.

A stream cannot have its input inferred, because its data has not arrived
when the read starts, so only its defined schema is checked before it starts,
and content the defined schema has no field for is dropped without a warning.
No value fails a read: a value that does not fit its field is absent
([ADR-0012](0012-what-pathling-makes-of-data-fhir-forbids.md)), in a stream as
in a batch.

A JSON batch read with a defined schema can be told to skip the input check,
for input that is not FHIR JSON by design, such as test subjects that write
decimals as JSON strings to keep their precision. It is then read as a stream
is: only its defined schema is checked, content the schema has no field for is
dropped without a warning, and a value that does not fit its field is absent.
For example, of these two Patients, read with a defined schema:

```json
{"resourceType":"Patient","id":"p1","multipleBirthInteger":1}
{"resourceType":"Patient","id":"p2","multipleBirthInteger":"5"}
```

a checked read fails with
`Patient: multipleBirthInteger: expected integer (inferred as bigint or a decimal of scale 0), found string`,
and a read that skips the check gives both, with `multipleBirthInteger` `1` and
absent. The check is skipped only when the caller asks.

An annotation is derived from an element, so a query over data with one dropped
computes it instead. But the data is not equivalent to annotated data: appended
to a table that carries the annotation, the data holds null for it, and a query
reads that null (#2923). Such data must be annotated again before it is
appended, which the warning says. Parquet on FHIR recognises an annotation by
its name, its type and the element it annotates, and forbids reading the values
of a field that has only its name. The two canonical annotations of a quantity
are kept or dropped together, since each producer chooses its own canonical
units.

FHIR names are case-sensitive, so a name that matches a defined one only when
case is ignored, such as `Gender`, is undescribed content, and the defined
element keeps exactly its own value.

A query is not data, and is checked before it runs (ADR-0013).

## Considered options

- **Fail the read on a value**, as a parser checking values would. Rejected:
  one invalid value in a large dataset would stop every resource of its type
  being read, and an analytical system cannot have the value corrected at its
  source. ADR-0012 makes the same choice for queries.
- **Validate each row**, and report what does not conform. Rejected: it costs a
  pass over the data on every read, and duplicates a tool built for the purpose.
- **Infer the input only where no schema is defined.** Rejected as the
  default: a defined schema describes the layout the data is stored in, not the
  input, and a batch read can infer its input whatever layout it stores it in.
  Skipping inference by default would let a defined schema accept input that a
  read without one refuses, so it is done only when the caller asks.
- **Modes**, such as `strict`, `tolerate`, `repair` and `trust`. Rejected: one
  behaviour is simpler to state, to test and to rely on. Skipping the input
  check reads a batch as a stream is already read, so it adds no behaviour of
  its own.
- **No way to skip the input check.** Rejected: input that is not FHIR JSON by
  design could then be read only as a stream.
- **Cast a column whose type does not match the definitions.** Rejected: it
  lets the data decide a type, which ADR-0005 reserves for the definitions. The
  conversion of a stored unsigned integer is not such a cast: the specification
  allows both types for the element, and the definitions still decide the one it
  is read at.
- **Read a stored unsigned integer as `bigint`.** Rejected: the element's type
  would depend on who wrote the data, and the data could not be appended to a
  table that Pathling wrote.
- **Fail a field named as an annotation that cannot be used as it.** Rejected:
  the specification makes it a field to ignore, and every query can be answered
  without it.
- **Fail every field the definitions do not describe**, in an inferred schema
  as in a defined or stored one. Rejected: users would have to edit their source
  data before Pathling could read any of it, and HL7's own fhirpath.js test
  resources carry four kinds of such content.
- **Drop such fields silently**, as earlier releases did. Rejected: the loss
  cannot be seen, and a field whose name differs only in case from an element's
  could be read in its place.
- **Fail a name that matches a defined one only when case is ignored.**
  Rejected: such a field is not the element but ordinary undescribed content,
  and failing on it would refuse data whose known fields are usable.

## Consequences

Data that is read without error is not thereby shown to be valid FHIR. A read
reports nothing about the content of the rows beyond the failures of the schema
check and the warnings of dropped fields and annotations. A stored unsigned
integer beyond the range of `int` is absent, without a report.

An inferred schema depends on every value in the batch, so one value whose JSON
form changes the type Spark infers, such as `1.0` for an integer, fails its
whole resource type.

A batch read with a defined schema costs a pass over the input to infer its
schema, as a read without one does, unless it skips the input check.

A source of datasets checks each dataset as it is added, so a dataset that fails
stops the source being created; the remedy is to remove or fix that dataset.

What Pathling writes is decided by [ADR-0011](0011-pathling-writes-structurally-valid-fhir.md).
