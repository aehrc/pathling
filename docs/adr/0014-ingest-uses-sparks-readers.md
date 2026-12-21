# Ingest uses Spark's readers until its mechanism is chosen

JSON is read with Spark's JSON reader: a batch of files with the schema Spark
infers from them, and documents and streams with `from_json`, in its permissive
mode. A generated transform then turns the rows into the layout, and `to_json`
writes them back. XML is read the same way with `from_xml` and written with
`to_xml`. Pathling owns no parser of its own.

This is an interim decision. The owner deferred the choice of ingest mechanism
on 2026-10-20, until it is settled how much checking
of each value is needed and how much code the project is willing to own for
it. [#2883](https://github.com/aehrc/pathling/issues/2883) makes that choice,
and with it reassesses this decision.

## Considered options

The options were measured in a
[spike](https://github.com/aehrc/pathling/blob/320281d0c1/specs/001-parquet-on-fhir/evidence/spike-08/README.md),
whose "Summary of phase 2" sets them side by side.

- **A parser of Pathling's own, run on each partition** (candidate B). Not
  chosen yet: what Spark's reader accepts would no longer decide what Pathling
  reads, and through a UDF it ingested JSON in about 0.4 of the bar's time, but
  it is about 1,270 lines to own, and its value depends on the checking still
  to be agreed.
- **Spark's reader with a pass over the text before it** (candidates A+ and
  A-variant). Not chosen yet: the pass catches some of what Spark's reader
  accepts, but A+ took about three to five times the bar's time to ingest
  JSON.
- **HAPI as a parser for each row.** Rejected by
  [ADR-0004](0004-no-per-row-hapi-no-catalyst-in-encoding.md).
- **A parser built as Catalyst expressions.** Rejected by ADR-0004.

## Consequences

What Spark's reader accepts, and what it makes of a value, decide part of what
Pathling reads. Each of these departs from a rule and is accepted as a cost of
this decision:

- [DEV-3](../deviations.md#dev-3-a-string-field-keeps-any-json-value-as-its-json-text),
  a string field keeps any JSON value as its text;
- [DEV-10](../deviations.md#dev-10-some-json-that-is-not-one-object-per-line-is-read),
  some JSON that is not one object per line is read;
- [DEV-12](../deviations.md#dev-12-an-integer-of-more-than-38-digits-fails-its-resource-type),
  an integer of more than 38 digits fails its resource type;

## Revisit when

- [#2883](https://github.com/aehrc/pathling/issues/2883), "Rework the ingest
  mechanism for per-value validation and lossless decimals", chooses the ingest
  mechanism.
- Demand recorded on the issues of its costs shows a cost is higher than was accepted: [#3130](https://github.com/aehrc/pathling/issues/3130) (DEV-3),
  [#3132](https://github.com/aehrc/pathling/issues/3132) (DEV-10) and
  [#3134](https://github.com/aehrc/pathling/issues/3134) (DEV-12).
