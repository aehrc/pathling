# Feature Specification: Load FHIR resources with a schema defined up front

**Feature**: `2881-defined-schemas`
**Created**: 2026-11-25
**Status**: Draft
**Issue**: [#2881](https://github.com/aehrc/pathling/issues/2881) (Load FHIR resources with a
schema defined up front), with its
[notes](https://github.com/aehrc/pathling/issues/2881#issuecomment-7150594803).
**Follows**: `specs/001-parquet-on-fhir/` (#2367). It replaces that specification's dense mode
(tickets 18 and 19). The inferred schema here is 001's fitted schema.
**Depends on**: [#2884](https://github.com/aehrc/pathling/issues/2884) (Check schemas early, and
read invalid values as empty), whose specification,
[`specs/2884-schema-check-invalid-as-empty`](../2884-schema-check-invalid-as-empty/spec.md), adds the
fail-fast check of a schema against the uber-schema (its FR-003 to FR-007). It applies the check to
inferred schemas, to defined schemas, and to stored schemas read with or without a defined schema:
FR-006b and FR-006c are delivered by #2884, not by this feature (owner decision, 2026-11-30). This
feature is released only together with #2884, and until #2884 lands a defined schema is not checked
against the definitions. A stored schema that departs from the definitions fails the read (#2884
FR-007, owner decision, 2026-12-02); this feature's projection itself never casts.

## Context

Since Parquet on FHIR (11.0, not yet released), the encoder infers each batch's schema from the
data in that batch. Two batches of the same resource type can therefore have different schemas,
and a table's schema becomes the merge of every batch loaded so far. That works for loading and
querying through Pathling, which is why it stays the default. It fails in three cases:

- **Streaming ingestion.** A stream has no complete data to infer from, so a streaming encode is
  refused. 10.x supported it, because its schema was known up front.
- **Downstream streaming consumers.** A job that reads a Pathling table as a stream stops whenever
  the table's schema changes, and every append that brings a new element changes it.
- **Consumers outside Pathling.** Direct SQL, dbt, BI tools and Delta Sharing recipients fail on an
  element no batch has carried yet.

This feature lets the user define the schema up front. Every way data enters Pathling accepts an
optional schema per resource type, and every batch is projected to it. Sinks take no schema: data
reaches a sink already shaped by the source it was loaded with.

## Terms

The terms are those of `CONTEXT.md`: **uber-schema**, **PoF schema**, **inferred schema**,
**defined schema**, **schema set**, **base schema**, **projection**, **absent element**,
**canonical field order**, **equal** and **equivalent** schemas, and **canonicalisation**. The
decisions behind them are ADR-0007 (the engine evaluates every PoF schema as the uber-schema) and
ADR-0008 (a defined schema takes the place of the inferred schema). In addition:

- **Schema** (on the API): a Spark struct type (`StructType` in Java and Python). In R, which has no
  struct type, a string holding the struct type's JSON form, as Spark itself writes and reads it.
- **Schema set file**: a JSON object mapping each resource type code to that type's schema in
  Spark's JSON form, as `StructType.json()` writes it. It is the same in every binding, so a file
  written by one is read by the others (data-model.md).

## User Scenarios & Testing _(mandatory)_

### User Story 1 - Load and write with a defined schema (Priority: P1)

A data engineer appends a daily NDJSON drop to a Delta lake. They take the lake's schema set from
the lake itself, pass it to the read and to the write, and the lake's schema never changes,
whatever elements the day's data does or does not carry.

**Why this priority**: It is the core capability every other story rests on, and on its own it
fixes the downstream streaming consumers and the external consumers.

**Independent Test**: Load a schema set of PoF schemas; read three NDJSON batches with differing content
through it and append each to a Delta table; the table's schema equals the given schema after every
append.

**Acceptance Scenarios**:

1. **Given** a Delta lake, **When** the user asks the lake's source for its schemas, saves them as
   JSON, loads them back and passes them to an NDJSON read, **Then** every resource type the read
   returns has exactly the lake's base schema plus the annotations the configuration enables.
2. **Given** a schema set of PoF schemas and a batch lacking elements the schema has, **When** the batch is
   loaded with the set, **Then** the missing elements are present and null.
3. **Given** a schema set of PoF schemas and a batch carrying elements the schema lacks, **When** the batch
   is loaded with the set, **Then** those elements are absent from the result, with no error.
4. **Given** a Delta table and batches with differing content, **When** each is loaded with the
   table's own schema set and appended, **Then** the table's schema is unchanged
   after every append.
5. **Given** data loaded with a schema set, **When** it is written to any sink, **Then** each named
   resource type is written with that set's schema.
6. **Given** the same resources as JSON, XML and stored Parquet, **When** each is loaded with the
   same schema set, **Then** the three results are equal.
7. **Given** a schema set naming only some of the source's resource types, **When** the source is
   read, **Then** the named types are projected and the others are inferred as today.

---

### User Story 2 - Encode a stream with a defined schema (Priority: P1)

A developer reads FHIR bundles from Kafka, encodes them with a defined schema, and writes each
micro-batch of encoded resources to Delta or Parquet with a Pathling sink inside Spark's
`foreachBatch`, as the 10.x streaming documentation did. Every check a Pathling sink makes applies
to each micro-batch. Pathling reads the result back like any other table.

**Why this priority**: Streaming encode worked in 10.x and is refused in 11.0. It is the use case
that inference cannot serve at all.

**Independent Test**: Encode a streaming source of NDJSON lines with a schema, write each
micro-batch to Delta and to Parquet with a Pathling sink in `foreachBatch`, and read both back
through Pathling.

**Acceptance Scenarios**:

1. **Given** a streaming dataset of FHIR JSON or XML and a schema, **When** the user encodes it,
   **Then** the result is a streaming dataset with the schema, in every language binding.
2. **Given** a streaming dataset of bundles and a schema, **When** the user encodes it as bundles,
   **Then** the same holds.
3. **Given** a streaming dataset and no schema, **When** the user encodes it, **Then** the encode is
   refused with a message telling the user to supply a schema.
4. **Given** the streaming example in the documentation, **When** it is run, **Then** it works.

---

### User Story 3 - Removed

Removed. A stream written through a Pathling sink inside `foreachBatch` gets every check the sink
makes, so a separate destination check is not needed (see Out of Scope).

---

### User Story 4 - Take a schema set from existing data (Priority: P2)

A user asks any data source for its schema set, saves it, edits it, shares it, and passes it to a
later load.

**Why this priority**: Until a schema generator exists, existing data is the only source of a
schema. It is also how a table's schema is carried to the next load.

**Independent Test**: For every source, get the schema set, round-trip it through a schema set file
with the binding's write and read functions, and pass it to every source.

**Acceptance Scenarios**:

1. **Given** any data source, **When** the user asks for its schemas, **Then** they get a schema
   set with one entry for each resource type it holds.
2. **Given** a Parquet source whose files have differing schemas, **When** the user asks for its
   schemas, **Then** each schema is the union the reader merges those files into.
3. **Given** a schema set from any source, written to a schema set file and read back, **When** it
   is passed to any source, **Then** it is accepted. A single schema from it is accepted by `encode` and
   `encodeBundle`.
4. **Given** a schema set whose fields are not in canonical field order, such as one taken from an
   evolved Delta table, **When** the user canonicalises it, **Then** they get an equivalent set in
   canonical field order, and loading with it gives canonical output.

---

### Edge Cases

- **A defined schema that is not a PoF schema** for its resource type is to be refused by the check
  #2884 adds, by the rule it applies to stored schemas (FR-006b); until #2884 delivers it, such a
  schema is not refused. With the check, a field the definitions do not describe, or a field whose
  type or cardinality contradicts them, fails the read, `encode` or `encodeBundle` with an error
  naming the resource type and the field's path. Annotation fields are not checked (FR-007).
- **A defined schema whose fields are not in canonical field order** is a PoF schema all the same.
  The output keeps its order at every depth. Canonicalising the schema first gives canonical
  output.
- **A blank or null JSON document** in an encode with a schema, of a dataset or a stream, or in a
  read of NDJSON with a schema, is handled as Spark's JSON reader (`spark.read.json`) handles it in
  fail-fast mode, which is how the encode without a schema reads: a document that is empty or holds
  only JSON whitespace (space, tab, carriage return, line feed) gives no row, and a null document
  fails the encode. A document of other whitespace, such as a form feed, is not JSON and fails, as
  without a schema. With a schema, a null document fails with `USER_RAISED_EXCEPTION`, whose
  message names the null document, rather than the `MALFORMED_RECORD_IN_PARSING` of the encode
  without one (owner decision, 2026-11-30).
- **Annotation fields in the given schema** are ignored. The configuration decides which
  annotations the output carries, as in an inferred load.
- **Primitive metadata groups** are kept or dropped as the given schema says, whatever the
  primitive metadata option is set to. A schema without `_birthDate` therefore drops a
  data-absent-reason extension on `birthDate` even when the option is on.
- **A resource type the schema set names but the source lacks** behaves as today: it is not listed,
  reading it is an error, and sinks write nothing for it. Reading it as an empty table is a
  follow-up (#2997).
- **A resource type the source holds but the set does not name** is inferred, as today.
- **A schema that cannot be read** (a value that is not a struct type, in R a string that is not a
  struct type's JSON form) is refused with an error naming the resource type. A schema set file
  that cannot be read is refused with an error naming the file.
- **A key in the set that is not a resource type code** is refused with an error naming it.
- **A schema set file that names a resource type more than once** is refused with an error naming
  the type.
- **An empty schema set** behaves as no schema set.
- **A Delta merge (upsert) with a schema narrower than the table** replaces each matched resource
  in full, so the fields the schema lacks become null on every matched row. This is accepted and
  documented.
- **An append through a Pathling sink of data whose schema differs from the table's** widens the
  table, as an inferred append does today.
- **A stored type that clashes with the definitions**, such as a Parquet `Patient.birthDate` stored
  as `int`, is handled in a read with a defined schema exactly as in a read without one, by the
  check of the stored schema that #2884 adds: a defined schema does not bypass it. The check fails
  the read with an error naming the resource type and path (#2884 FR-003 and FR-007). The
  projection of this feature casts nothing.
- **A stored field whose name differs from the defined schema's only in case**, such as a stored
  `Patient.name.Family` where the schema has `name.family`, fails the stored schema check (#2884
  FR-007) with an error naming the resource type and the stored field's path, instead of both
  paths. So does a stored struct holding two fields whose names differ only in case, with an error
  naming the resource type and the path of the field the definitions do not describe, wherever the
  struct is in the stored schema, since the check runs before the projection. FHIR names are
  case-exact, so neither is read as a match or as two unrelated fields.
- **NDJSON, bundle, XML and streaming input carrying content the defined schema has no field for**
  loses that content silently, with no error, as a read of the same data without a schema loses
  content the definitions do not describe (#2884 FR-006). Content the definitions describe but whose
  inferred type contradicts them fails a read without a schema (#2884 FR-004), while a batch read with a
  defined schema infers and checks its input as a read without one does, and a stream, which cannot be
  inferred, reads a value of the wrong JSON type or shape as absent (#2884 FR-008, amended 2026-12-10;
  formerly a read with a defined schema ran no inference and failed on such a value while it ran)
  (FR-006a).

## Requirements _(mandatory)_

### Functional Requirements

Inputs:

- **FR-001**: The NDJSON, bundle, Parquet, Delta, catalog table, bulk and dataset sources MUST each
  accept an optional schema set, in Java, Python and R.
- **FR-002**: `encode` and `encodeBundle` MUST each accept an optional single schema, for JSON and
  XML input, in Java, Python and R.
- **FR-003**: The Parquet source's existing schema option MUST be replaced by the schema set of
  FR-001, which every source accepts (in Java, `parquetWithSchemas` is removed in favour of
  `withSchemas`). It is unreleased, so this needs no deprecation.
- **FR-004**: Pathling MUST accept a schema in the form defined under Terms: a `StructType` in Java
  and Python, and a string holding a struct type's JSON form in R. A schema set MUST be a map from
  resource type code to schema: `Map<String, StructType>` in Java, `dict[str, StructType]` in
  Python, and a named list of strings in R. No other form is accepted.
- **FR-005**: A schema set MUST be accepted in the same form by every source, and a single schema
  in the same form by `encode` and `encodeBundle`.

Projection:

- **FR-006**: Projecting a batch to a schema MUST give the result that inference gives when it
  observes exactly the given schema's base schema: the elements and primitive metadata groups the
  schema names are kept, with the type, cardinality and field order the given schema gives them;
  elements the batch lacks are present and null; content the schema has no field for is dropped,
  with no error. A stored source also checks its stored schema first (FR-006c).
- **FR-006a**: When a source reads stored data whose schema is known without reading rows
  (Parquet, Delta, catalog tables and datasets), it MUST log at debug level the paths that the
  defined schema drops. They MUST be found by comparing the stored schema with the defined schema
  alone, with no extra Spark job and no per-row work. NDJSON, bundle and XML reads with a defined
  schema MUST NOT detect it, and log nothing about it beyond the warning of #2884 FR-006: a stream runs
  no inference, so finding it would need per-row work, and a batch infers its input only to check it
  (#2884 FR-008, amended 2026-12-10).
- **FR-006b**: A defined schema that is not a PoF schema MUST be refused. A field the definitions do
  not describe, or a field whose type or cardinality contradicts them, MUST fail the read, `encode`
  and `encodeBundle` with an error naming the resource type and the field's path. The check MUST be
  the check of a schema against the uber-schema that #2884 adds, by the exact layout rule it applies
  to stored schemas (#2884 FR-007): each primitive has exactly the layout's type, and any subset of
  fields is allowed. It is applied to the defined schema alone, with no Spark job; the check of a
  batch's input, which #2884 FR-008 adds as amended 2026-12-10, is a pass of its own.
  Annotation fields in the given schema MUST NOT be checked (FR-007).
  Delivered by #2884, not by this feature (owner decision, 2026-11-30), as its FR-003, FR-006 and
  FR-007.
- **FR-006c**: A source that reads stored data (Parquet, Delta, catalog tables and datasets) with a
  defined schema MUST check the stored schema with the check of a schema against the uber-schema
  that #2884 adds, as a read without a schema does, and MUST fail on a clash as that read does,
  with an error naming the resource type and path (#2884 FR-007). Stored fields
  that the definitions describe but the defined schema omits are not a clash: they are dropped and
  logged as FR-006a says. The check is delivered by #2884, not by this feature (owner decision,
  2026-11-30); the dropping and logging are this feature's.
- **FR-007**: Annotation fields in a given schema MUST be ignored. The output's annotations MUST be
  those the configuration enables, computed as in an inferred load.
- **FR-008**: The output's base schema MUST equal the given schema's base schema exactly, in the
  given field order, whatever that order is. Fields the configuration adds and the given schema
  lacks are placed as canonical field order places them: annotations last in their struct, and a
  metadata group that holds only annotations immediately after its primitive. The given schema's
  nullability is ignored: each field keeps the nullability that the same source gives without a
  schema, which is nullable from JSON, XML, NDJSON, bundles, bulk exports and Parquet files, and
  the stored flags from Delta tables, catalog tables and datasets. Stored flags pass through
  subtrees rebuilt to match the given schema too, except that a field inside a nullable struct
  that is rebuilt comes out nullable, as Spark makes any field reached through a nullable struct.
  A field that only the given schema has, and the source lacks, is nullable. The output's field metadata is that of an
  inferred load: the given field metadata is not carried (owner, 2026-11-27; research R15,
  [evidence/nullability.md](evidence/nullability.md)).
- **FR-009**: Projection MUST be the same on every input path. JSON, XML and stored Parquet or Delta
  holding the same resources, loaded with the same schema, MUST give equal data. A decimal is
  equal in value, not necessarily in text: XML stores the text it carries, and JSON the text Spark
  makes of the number (owner, 2026-10-22 and 2026-11-26; research R3).
- **FR-010**: A source MUST project each resource type its schema set names and infer every other
  type as today.
- **FR-011**: Removed. Sinks take no schema set: a source given the set already produces data with
  its schema, and a sink writes what it is given, as today.

Streaming:

- **FR-012**: `encode` and `encodeBundle` MUST accept a streaming dataset when given a schema, and
  return a streaming dataset with that schema.
- **FR-013**: Without a schema, a streaming encode MUST stay refused, with the exception type it
  has today and a message that tells the user to supply a schema or to encode each batch within
  `foreachBatch`.
- **FR-014**: Removed. A stream is written through a Pathling sink inside `foreachBatch` (FR-024),
  so reading back the output of a raw `writeStream` is neither promised nor tested.

Destination check:

- **FR-015**: Removed. A stream is written through a Pathling sink inside `foreachBatch`, which
  makes every check the sink makes, so no separate destination check is provided (see Out of
  Scope).
- **FR-016**: Removed, with FR-015.

Schemas from data:

- **FR-017**: Every data source MUST return its schema set on request, with one entry for each
  resource type it holds, in Java, Python and R.
- **FR-018**: For a Parquet source whose files differ, each schema returned MUST be the union the
  reader merges them into, in the field order Spark reports. That order follows the file Spark
  reads first, so it MAY differ between runs, though the schemas returned are always equivalent.
- **FR-019**: A schema set returned by any source, written to a schema set file and read back, MUST
  be accepted by every source unchanged.
- **FR-027**: Pathling MUST provide, in Java, Python and R, a function that canonicalises a schema
  set: it takes and returns a set in the form of FR-004, with every schema's fields in canonical
  field order at every depth, and the names and types of the fields it keeps unchanged, without
  reading any data. Its field order is that of the definition set in use, so its result is the
  order an inferred load of FHIR JSON or XML produces. Fields the definitions do not describe are
  dropped, until #2925, "Support fields the definitions do not describe, and place them in the
  conformance levels", decides their place in canonical field order; for a schema with no such
  field the result is equivalent to the argument. A field whose type or cardinality contradicts
  the definitions is refused with an error naming the resource type and path. Annotation fields
  are kept, in their canonical places. A key that is not a resource type code is refused with an
  error naming it.
- **FR-028**: Pathling MUST provide, in Java, Python and R, functions that write a schema set as a
  schema set file and read one back: `SchemaSets.toJson` and `SchemaSets.fromJson` (which convert
  to and from the file's content) in Java, `write_schemas` and `read_schemas` in Python, and
  `pathling_write_schemas(sc, schemas, path)` and `pathling_read_schemas(sc, path)` in R, which
  take a Spark connection and delegate to `SchemaSets`. A file written in one binding MUST be
  read by the others. Reading MUST refuse a malformed file, or malformed content in Java, with an
  error naming the file where there is one, and a value that is not a struct type with an error
  naming its key.

Compatibility:

- **FR-020**: Every existing call without a schema MUST behave exactly as it does today.
- **FR-021**: Query results (FHIRPath, SQL on FHIR, search) MUST depend on the data alone, not on
  which subset of the uber-schema the schema carries: an absent element MUST evaluate as a present
  element that is empty everywhere, at every kind of position (ADR-0007).
- **FR-021a**: Each way of loading or writing data MUST be shown to produce exactly the schema and
  data it should for a given input and defined schema. A decimal from a defined JSON load is held
  to the inferred load's value, not its text (research R3).
- **FR-021b**: In the regular build, both YAML FHIRPath suites (the fhirpath.js reference suite and
  Pathling's own suite) MUST load every case with a defined schema in place of an inferred one:
    - a case whose subject is not a FHIR resource, with the schema derived from the definition the
      case's YAML gives, alone;
    - a case whose subject is a FHIR resource, from an input file or inline, with the schema
      inferred from all of its suite's input resources of that type, merged by name with the case's
      own inferred schema, so that it is never narrower than the data.

    A case whose result changes is an engine or reader defect to fix or, if it is a genuine
    conformance gap, is recorded in the exclusion baselines. These schemas are only ever wider than
    the data, so narrowing (FR-006) is covered by the load tests of FR-021a.

Documentation:

- **FR-022**: The documentation MUST describe defined schemas in every binding: how to get, save
  and pass a schema set; that content outside the schema is lost with no error, and that a wide
  schema avoids it; that annotations follow the configuration and primitive metadata follows the
  schema; the narrowing effect of a Delta merge; that a schema that is not a PoF schema is refused;
  that NDJSON, bundle, XML and streaming reads with a schema drop content the schema has no field
  for silently, as a read without a schema drops content the definitions do not describe, while
  stored reads check the stored schema either way; that the output keeps the given schema's
  field order, and how to canonicalise a schema set to get canonical order; that a read without a
  schema keeps the order the data is stored in; and that a Parquet source's schema set may come
  back in a different order on another run, which canonicalising it removes.
- **FR-022a**: The release notes MUST state that a Parquet read with a defined schema merges the
  footer of every file, as a read without a schema does, so it no longer gets the saving that the
  Parquet source's former schema option gave by binding the read schema (research R6).
- **FR-023**: The documentation MUST describe how to bootstrap a schema set from a representative
  sample with inference, and that elements absent from the sample are dropped from later loads.
- **FR-024**: The streaming documentation MUST show a streaming encode with a schema written to
  Delta and to Parquet through a Pathling sink inside `foreachBatch`, extending the 10.x
  `foreachBatch` idiom, in each binding whose Spark API offers `foreachBatch` (Python and Java;
  sparklyr has none), and MUST state that a write with Spark's own streaming writer skips the
  checks a Pathling sink makes.

Follow-up:

- **FR-025**: The work MUST leave GitHub issues for the work this feature does not do: the schema
  generator, including the 10.x shaping options as shortcuts that generate and apply a schema;
  and Delta idempotent writes for Pathling's sinks. Checking a schema against the uber-schema is
  #2884's work, as is applying it to defined and stored schemas (FR-006b, FR-006c).
- **FR-026**: The 001 specification's dense-mode tickets (18 and 19) and the parts of it this
  feature replaces MUST point to this specification or the generator follow-up: FR-009's dense
  schema, FR-010, FR-016's exception 4, FR-017, FR-043's streaming clause, FR-044, FR-047's schema
  modes, User Story 4's scenario 7, the dense subset of SC-002, and SC-010.

### Key Entities

- **Schema**: a Spark struct type for one resource type; in R, a string holding its JSON form. Its
  base schema selects elements and primitive metadata groups. Its annotation fields carry no
  meaning on input.
- **Schema set**: resource type code → schema. Produced by every source, accepted by every source.
  Users keep and share it, as a schema set file (FR-028); Pathling does not store it. Its field
  order is the user's: Pathling keeps it, and canonicalises it only on request (FR-027).

## Success Criteria _(mandatory)_

### Measurable Outcomes

- **SC-001**: A streaming encode with a schema succeeds in Java, Python and R and returns a
  streaming dataset with the schema.
- **SC-002**: A Delta table appended to only with its own schema set, with at least three batches of
  differing content, has the same schema after every append. Here, and wherever these documents
  say a schema "equals" or is "exactly" another, two schemas are the same when their base schemas
  are equal field for field, in order, ignoring nullability (of fields, array elements and map
  values) and field metadata, with field order significant at every depth: the output of a load
  with a defined schema is in that schema's order, so a test compares it with the given schema as
  it was given. This criterion applies to a table written under the same annotation configuration
  as the loads that append to it.
- **SC-003**: For every input path (NDJSON, bundles, JSON and XML encode, Parquet, Delta, catalog
  tables, bulk, datasets), output loaded with a schema set of PoF schemas, and that output written by
  every sink, has exactly the given base schema (in the sense of SC-002) plus the annotations the
  configuration enables, including for batches that lack elements of the schema or carry elements
  it does not.
- **SC-004**: The same resources loaded from JSON, XML and stored Parquet with the same schema set
  give equal data, a decimal equal in value (FR-009).
- **SC-005**: Absence is tested at every kind of position (singular and repeating primitive,
  singular and repeating complex element, choice type, primitive metadata group, annotation, nested,
  and on one or both sides of a combination), each giving the result of the present-but-empty
  element; and both YAML FHIRPath suites, with every case loaded with a defined schema, give the
  results of the inferred load, apart from conformance gaps recorded in the exclusion baselines.
  The regular build time grows by no more than the new tests and the derivation of each YAML
  suite's schemas.
- **SC-006**: Every existing test that passes no schema passes unchanged.
- **SC-007**: A schema set taken from each source and round-tripped through a schema set file, with
  the write and read functions of FR-028, is accepted by every source in every binding.
- **SC-008**: The streaming documentation example runs.
- **SC-009**: A schema set with fields out of canonical order, at the top level and inside structs,
  arrays of structs and primitive metadata groups, loads to output equal to it; canonicalised,
  it loads to output in canonical field order, equal to the schema an inferred load of FHIR JSON gives for data that
  populates every field it names.

## Assumptions

- #2884 provides the check of a schema against the uber-schema, and applies it
  to defined schemas (FR-006b) and to stored schemas under a read with a defined schema
  (FR-006c). That work moved from this feature to #2884 by owner decision on 2026-11-30, because
  this feature is released only together with #2884. Until #2884 lands, a defined schema is not
  checked against the definitions.
- This feature's projection never casts values. A stored type that clashes with the definitions
  fails the read, with or without a defined schema (#2884 FR-007). The tests of a stored clash
  (T024, T025 and the clash case of T019) belong to #2884.
- Schema sets are stored and versioned by the user, not by Pathling.
- The layout column (001 tickets 29 and 30) is not implemented yet. When it is, it is treated as
  part of the base schema that ingest always writes.
- Content the definitions do not describe is dropped silently from a read of NDJSON, bundles, XML
  or a stream, with or without a defined schema (FR-006, #2884 FR-006). A stored schema or a defined
  schema holding a field for it fails the check #2884 adds. #2925 may change that for every path at
  once.
- A stream written with Spark's own streaming writer gets no Pathling projection at write time. It
  does not need one, because `encode` has already projected it.

## Out of Scope

- Generating schemas from the FHIR definitions: #3035 (FR-025), still targeted at 11.x.
- Checking a schema against a target table, beyond the checks a Pathling sink makes.
- Exposing Delta's idempotent-write options on Pathling's sinks: #3036 (FR-025).
- The 10.x shaping options as shortcuts: part of #3035.
- A Pathling streaming sink.
- A destination check for raw `writeStream`: `foreachBatch` with a Pathling sink keeps every check
  the sink makes, so a stream written that way needs no separate check.
- A schema option on sinks: the source's schema set already decides what a sink writes.
- Inferring a schema from a stream.
- Reading a type that the schema set names but the data lacks as an empty table: #2997.
- Changing the default from inferred.
- Migrating a source from one defined schema to another, beyond reading with one set and writing
  with another.

## Open Items

- **Absent resource types.** Resolved: a type the schema set names but the data lacks keeps today's
  behaviour (not listed, read is an error, nothing written). Reading it as an empty dataset and
  writing an empty table is #2997, "Read a type that a schema set names but the data lacks as an
  empty table".
