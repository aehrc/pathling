# Principles

The rules every other rule in Pathling derives from. An
[architecture decision](adr/) settles a choice these principles leave open,
and may accept a departure from an external specification as one of its
costs. An accepted reading of an unclear rule is a
[ruling](rulings.md), and an accepted departure from a rule is a
[deviation](deviations.md). Neither changes the rule it applies to.

## 1. Conform to the external specifications

Pathling follows the specifications it implements, at the versions it pins:

- [FHIR R4](https://hl7.org/fhir/R4/), its data model and its JSON and XML
  formats;
- [FHIRPath](https://hl7.org/fhirpath/), with its FHIR bindings;
- [SQL on FHIR v2](https://sql-on-fhir.org/);
- [Parquet on FHIR](https://github.com/aehrc/parquet-on-fhir).

Where Pathling does otherwise, the departure is a deviation, recorded with its
reason, if it was accepted, and a defect otherwise.

For example, FHIR JSON forbids an empty string, so Pathling does not write one,
although it stores one it was given ([ADR-0011](adr/0011-pathling-writes-structurally-valid-fhir.md), [ADR-0012](adr/0012-what-pathling-makes-of-data-fhir-forbids.md)).

## 2. Pathling is an analytical system, not a transactional one

Pathling reads data that others wrote and that it cannot reject, as
schema-on-read systems do. Making data conformant is the job of a validator,
before or beside Pathling.

For example, a `birthDate` of `2020-02-30` does not stop Pathling reading the
Patient that holds it, or querying any other ([ADR-0010](adr/0010-pathling-is-not-a-fhir-validator.md), [ADR-0012](adr/0012-what-pathling-makes-of-data-fhir-forbids.md)).

## 3. The outcome does not depend on Spark's ANSI mode

A read or a query gives the same result, and fails or succeeds alike, with
`spark.sql.ansi.enabled` on or off. A user should not have to know how the
session is set, and a result should not change when the same data and query
move to a cluster set the other way.

For example, ANSI mode decides whether Spark's `cast` of `abc` to a decimal
fails or gives null. Pathling uses `try_cast`, or a parse that gives null, which
behave the same either way, so a decimal stored as `abc` is empty on conversion
with ANSI mode on or off ([ADR-0012](adr/0012-what-pathling-makes-of-data-fhir-forbids.md)).
