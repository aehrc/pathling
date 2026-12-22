# Feature Specification: Parquet on FHIR

**Feature**: `001-parquet-on-fhir`
**Created**: 2026-09-14
**Revised**: 2026-10-14, to state the end state only
**Status**: In progress

Replaces Pathling's Catalyst-encoder-based FHIR encoding with a schema-driven
encoding conforming to the [Parquet on FHIR](https://github.com/aehrc/parquet-on-fhir)
specification, and migrates the FHIRPath execution engine to read it.

Tracks GitHub issue [#2367](https://github.com/aehrc/pathling/issues/2367).

This document states what holds when the programme is complete. It carries no
history: how each requirement was reached is in
[evidence/decisions.md](evidence/decisions.md) and [research.md](research.md),
durable design decisions are in [`docs/adr/`](../../docs/adr/), vocabulary is in
[`CONTEXT.md`](../../CONTEXT.md), and the work that remains is tracked as tickets
in [`issues/`](issues/). [tasks.md](tasks.md) is the record of
milestones M1 to M4. This work, #2367, is complete when ticket 28, the completion
checklist, closes. It is not by itself a release: what the release needs beyond
it is raised as follow-up issues by ticket 26. Tickets that #2367 does not wait
for are named on ticket 28.

## Scope of #2367

#2367 delivers a core library that matches the functionality of the legacy
line, with primitive ids and extensions (US6) as its one extension, and a
layout reconciled with the Parquet on FHIR specification: the amendments
Pathling proposes are agreed upstream, and the layout matches the agreed text
before #2367 closes. The requirements below are part of the end state but are
deferred to GitHub issues after #2367, and are marked _Deferred_ where they
appear:

- the dense schema mode and streaming encode: FR-009's dense schema, FR-010,
  FR-016's exception 4, FR-017, FR-043's streaming clause and FR-044, User Story
  4's scenario 7, the dense subset of SC-002, and SC-010. These are superseded
  by [2881, defined schemas](../2881-defined-schemas/spec.md) (its FR-026): a schema is given up front
  rather than chosen as a mode, a stream is encoded with one, and generating a
  wide schema from the definitions is the schema generator follow-up named
  under its Out of Scope;
- deciding the annotation step's _fill_ per row. Until then, _fill_ keeps a
  stored annotation that is null beside its value, as in a table merged from
  annotated and unannotated sources, and _recompute_ repairs it.

## Why

1. **Performance** of encoding, decoding and FHIRPath execution through reduced
   schema width. A hypothesis, measured but not gated on (SC-007).
2. **Lossless representation of FHIR**, permitting a `JSON → storage → JSON`
   round trip.
3. **Attribute-level extensions and ids**, and recursive types whose depth the
   data decides.
4. **Automatic merging** of Parquet and Delta files written with differing
   fitted schemas.
5. **No internal Spark Catalyst API in the encoding path**, which breaks on Spark
   upgrades. This is why the encoder is replaced rather than modified
   ([ADR-0004](../../docs/adr/0004-no-per-row-hapi-no-catalyst-in-encoding.md)).

## User Scenarios & Testing _(mandatory)_

### User Story 1 - Data is stored in the PoF layout (Priority: P1)

A user loads FHIR JSON or XML, as resources or bundles, and the data is written in
the PoF layout: decimals as text with a numeric annotation, primitive ids and
extensions in metadata groups, extensions inline, dates with range annotations,
and quantities with the exact canonical annotations.

**Independent Test**: Load a corpus; inspect the stored schema and values against
the specification, without FHIRPath evaluation.

**Acceptance Scenarios**:

1. **Given** a resource carrying a decimal, **When** it is stored and read back,
   **Then** the stored value is text numerically equal to the source, as a
   double holds it until OQ-1 is answered, and a numeric annotation accompanies
   it.
2. **Given** a resource carrying an extension on a primitive element, **When** it
   is stored, **Then** the extension appears in the primitive metadata group
   beside that element.
3. **Given** a resource carrying an extension on a complex element, **When** it is
   stored, **Then** the extension appears inline on that element, and no
   root-level extension map or field-id column is emitted.
4. **Given** a quantity, **When** it is stored, **Then** its canonical code and
   exact canonical value accompany it, flat inside its structure, and the
   specification's fixed-scale canonical annotation is not emitted.
5. **Given** a resource carrying content the layout does not store, such as a
   contained resource, **When** it is loaded, **Then** the load succeeds and the
   content is dropped silently.
6. **Given** the same resources as JSON, as XML and inside bundles of either
   format, **When** each is loaded, **Then** the stored data are the same.

---

### User Story 2 - FHIR round-trips without loss (Priority: P1)

A user loads conformant FHIR and exports it again, and receives semantically
equal resources: object key order ignored, array order significant, numbers
compared numerically, subject to FR-016's exceptions.

**Independent Test**: Round-trip a corpus of FHIR R4 specification examples plus
a Synthea dataset, asserting semantic equality resource by resource.

**Acceptance Scenarios**:

1. **Given** a conformant resource, **When** it is loaded and exported, in JSON
   or XML, **Then** the exported resource is semantically equal to the source.
2. **Given** a resource with an element absent, **When** it is exported,
   **Then** that element is absent from the output, and no empty object or
   null-only array appears where the source had nothing (FR-019).
3. **Given** a fitted schema, **When** conformant input is round-tripped,
   **Then** the guarantee holds without reference to the dense bounds.

---

### User Story 3 - The FHIRPath engine evaluates over the PoF layout (Priority: P1)

A user runs FHIRPath expressions, ViewDefinitions and searches over data in the
PoF layout and gets correct answers.

**Independent Test**: Run the FHIRPath suite, both conformance baselines and the
SQL-on-FHIR compliance suite over data in the PoF layout.

**Acceptance Scenarios**:

1. **Given** a decimal stored as text, **When** an expression compares or
   computes on it, **Then** it is compared and computed numerically.
2. **Given** a file carrying no annotations at all, **When** any expression is
   evaluated, **Then** the result is the same as over an annotated file.
3. **Given** a Coding column narrower than the canonical structure, **When** a
   terminology operation is applied, **Then** it reads the fields by name and
   the absent ones are null.
4. **Given** a reference, **When** its `getReferenceKey()` is joined to the
   `getResourceKey()` of the resources it points to, **Then** the referenced
   resources are joined without a stored versioned-key column, and `resolve()`
   reports the target's type for `is` and `ofType()`.
5. **Given** a quantity with no canonical annotation, **When** it is compared
   across units, **Then** the canonical value is computed and the comparison
   succeeds.

---

### User Story 4 - Queries work over a fitted schema (Priority: P1)

A user queries a dataset whose stored schema carries only the elements the data
populates, and expressions naming elements absent from that schema evaluate to
empty rather than failing.

**Independent Test**: Run the suite over fitted schemas; assert that an
expression over an absent element yields empty.

**Acceptance Scenarios**:

1. **Given** an element defined by FHIR but absent from the stored schema,
   **When** an expression traverses to it, **Then** the result is empty.
2. **Given** an element FHIR does not define, **When** an expression traverses
   to it, **Then** the result is empty (FR-025).
3. **Given** a choice element where only one variant was ever populated,
   **When** an expression selects an unpopulated variant by type, **Then** the
   result is empty.
4. **Given** a ViewDefinition column declaring a FHIR type over an absent
   element, **When** the view runs, **Then** the output column carries the
   declared type.
5. **Given** a ViewDefinition column with no declared type over an absent
   primitive element, **When** the view runs, **Then** the output column carries
   the type the definitions give the element.
6. **Given** an expression combining an absent element with a populated one,
   **When** it is evaluated, **Then** it succeeds.
7. **Given** one column expression, **When** it is applied to a fitted dataset
   and to a dense dataset holding the same resources, **Then** the results are
   equal. _Superseded by [2881](../2881-defined-schemas/spec.md): there is no dense mode, and its FR-021
   and FR-021b make results depend on the data alone, whichever schema it is
   stored with._
8. **Given** two collections of the same FHIR type reached by different paths,
   whose fitted schemas differ, **When** they are combined, **Then** the result
   holds every element of both and can be traversed.

---

### User Story 5 - Files written at different times read as one dataset (Priority: P2)

A user loads a second batch containing elements the first did not carry, and
queries the dataset as a whole without losing data from either.

**Independent Test**: Write two batches with divergent schemas; query across
both and assert every resource appears with correct cardinality.

**Acceptance Scenarios**:

1. **Given** two batches whose schemas differ, **When** they are read as one
   dataset, **Then** the union of elements is available and no resource is
   missing.
2. **Given** such a dataset, **When** a view unnests a repeating element and
   projects a single leaf that only one batch populated, **Then** resources from
   both batches appear, with the unpopulated leaf null.
3. **Given** an append whose schema differs from the table's, **When** it is
   written to a Delta table, **Then** the write succeeds and the table schema
   widens.

---

### User Story 6 - Primitive ids and extensions are reachable from FHIRPath (Priority: P2)

A user navigates to the id or extensions of a primitive element
([#437](https://github.com/aehrc/pathling/issues/437)).

**Independent Test**: Evaluate expressions reaching a primitive's id and
extensions over fixtures carrying them.

**Acceptance Scenarios**:

1. **Given** a primitive element carrying an extension, **When** an expression
   navigates to its extensions, **Then** the extensions are returned.
2. **Given** a primitive element carrying an id, **When** an expression navigates
   to its id, **Then** the id is returned.
3. **Given** a primitive element carrying neither, **When** either is navigated
   to, **Then** the result is empty.

---

### User Story 7 - Legacy-layout data is refused with an actionable message (Priority: P2)

A user points the library at data in the legacy layout and gets an actionable
error rather than a confusing failure or wrong answers
([ADR-0001](../../docs/adr/0001-engine-refuses-the-legacy-layout.md)).

**Independent Test**: Read and write legacy-layout data through each file-based
source and sink, and assert the error.

**Acceptance Scenarios**:

1. **Given** data in the legacy layout, **When** it is read, **Then** an error at
   read time names the resource type, the detected layout, the expected layout
   and the remedy: the legacy export, or re-import from source.
2. **Given** a table in the legacy layout, **When** new data is appended or
   merged into it, **Then** the write is refused before anything is written.
3. **Given** data that carries no layout column, a layout column of an
   unsupported version, more than one layout column, or a layout column
   together with the legacy layout's root `id_versioned`, **When** it is read
   through any source of stored data, **Then** it is refused. Data in the PoF
   layout that is merely narrow reads, because it carries the layout column.
4. _Amended by spec 2922, 2026-12-17_: **Given** any source of stored data,
   **When** it is created, **Then** it offers no way to disable layout
   detection.
5. _Withdrawn by decision 132._ Legacy-layout data that bypasses detection is
   unsupported, and the engine makes no further check.
6. **Given** a dataset written by this release, **When** it is read back,
   **Then** its layout column identifies it as the PoF layout.
7. **Given** a dataset whose layout column names a higher version than this
   release supports, **When** it is read, **Then** an error at read time names
   the version found and the version supported.

---

### User Story 8 - Encoding no longer depends on internal Spark API (Priority: P3)

A maintainer upgrades Spark without the encoding path breaking on internal
Catalyst API.

**Independent Test**: The build enforces the boundary.

**Acceptance Scenarios**:

1. **Given** a dependency on internal Catalyst API added to the definition and
   schema module, **When** the build runs, **Then** it fails.
2. **Given** an import of internal Catalyst API added to the encoding code,
   **When** the build runs, **Then** it fails.
3. **Given** the encoding path, **When** it is inspected, **Then** it contains no
   expression encoder, no hand-authored serializer or deserializer expression
   tree, and no FHIR object, HAPI or otherwise, in a per-row plan.

---

### User Story 9 - A legacy warehouse can be moved to the PoF layout (Priority: P2)

A user holding a warehouse in the legacy layout, with or without the source it
was loaded from, moves it to the PoF layout.

**Independent Test**: Export a legacy-layout Parquet and Delta table written by
the legacy encoder, re-import the result, and compare it with the source data.

**Acceptance Scenarios**:

1. **Given** a legacy-layout table, **When** the legacy export runs over it,
   **Then** it produces FHIR NDJSON, one resource per line, for every row.
2. **Given** that NDJSON, **When** it is read with the NDJSON source and written
   with any sink, **Then** the result is in the PoF layout.
3. **Given** a decimal the legacy layout stored at its fixed scale, **When** it is
   exported, **Then** it carries the stored value, and the documentation states
   that precision beyond that scale is not recoverable.

---

### Edge Cases

- A decimal exceeding a double's precision: computed at the documented cap
  (FR-035). How it is stored is OQ-1.
- A FHIR element whose JSON type contradicts the definitions: not conformant
  input, so the schema check fails its resource type where the value decides
  the type inferred for the batch; in a batch where it is hidden by the type
  the other rows give the field, it is read as that type (FR-063; spec 2884,
  FR-022).
- A resource carrying `contained` resources: dropped silently, never
  represented (FR-006).
- A structure whose every field is null, or an array whose every element is
  null, in a given row: not written as `{}` or `[null]` (FR-019).
- An array of arrays where a repeating element is declared, such as
  `"given":[["a","b"]]`: not conformant input, handled as FR-063 says, and
  nothing is reported.
- A source key named like one of the layout's annotations, such as `__start`
  in `_birthDate`: it is not read from the source, so the key is undescribed
  content, and is not reported (FR-063).
- A source key named like the layout column, `__pof_v1`: it is not read from
  the source and does not supply the column, which stays null. The key is
  undescribed content, and is reported as any other undescribed key is (spec
  2922).
- A Bundle: accepted as a transport carrier and exploded to one table per
  resource type, never stored as a resource type. References between its
  entries are resolved to relative references.
- A custom resource type, such as `ViewDefinition`: read and written in every
  format through the definition set.
- An expression whose result is a complex value of a FHIR type reaching a caller
  as a column: its shape is the fitted shape of the data it came from (FR-059).
- Two collections of the same FHIR type reached by different paths, whose fitted
  schemas differ: combined by projecting both into the merged type, never by a
  cast ([ADR-0002](../../docs/adr/0002-reconcile-shapes-by-name.md)).
- Two structures carrying the same fields in a different order: reconciled by
  name, because struct equality compares positionally and ignores names.

## Requirements _(mandatory)_

Identifiers are stable. FR-015, FR-018 and FR-020 are retired and not reused.

### Storage layout

- **FR-001**: The system MUST store FHIR data in a layout conforming to the
  Parquet on FHIR specification, with the deviations in FR-002 to FR-005, and
  with `unsignedInt` and `positiveInt` stored as signed `INT32` rather than the
  specification's `INT(32, false)`, which Spark cannot write (decision 155).
- **FR-002**: Decimals MUST be stored as text, accompanied by a numeric
  annotation. The stored text MUST be numerically equal to the source, as a
  double holds it until OQ-1 is answered; whether it preserves the source's
  lexical form, and its precision beyond a double, is OQ-1. The annotation MUST
  be the specification's `DECIMAL(38,8)`, holding the text rounded to eight
  fractional digits with a halfway value rounded away from zero, and MUST be
  null where the text is not a decimal or the rounded value has more than 30
  integer digits (#2893). The specification rounds a halfway value the same
  way, since aehrc/parquet-on-fhir#18. Every conversion of a decimal's text to
  the engine's System.Decimal MUST give the annotation's value, rounded once, which is a System.Decimal
  unchanged (FR-035), so that annotated and unannotated data agree. An
  annotation stored at another decimal type is still read, by casting it to
  System.Decimal, but results over such data are not supported.
- **FR-003**: Primitive element ids and extensions MUST be stored in the
  primitive metadata group beside the element, when the ingest option that
  stores them is on; it is off by default, and they are then dropped silently
  (FR-016's exception 3; ticket 17). Extensions on complex elements MUST be
  stored inline. No root-level extension map and no per-composite field
  id is emitted.
- **FR-004**: Dates MUST carry the specification's range annotations.
- **FR-005**: Quantities MUST carry their canonical form as two flat
  annotations inside the quantity's structure: `__canonical_code`, the
  canonicalised UCUM code, and `__canonical_value_exact`, the canonicalised
  value at a precision that preserves magnitude. The specification's
  fixed-scale canonical value is not emitted, since annotations are optional
  ([ADR-0003](../../docs/adr/0003-annotations-are-optional.md); decision 149,
  owner note of 2026-11-06, superseding the grouped `__canonical_exact` of
  decision 137). The layout itself remains the specification owner's call
  (ticket 46).
- **FR-006**: `contained` resources MUST NOT be represented. They are dropped
  silently.
- **FR-007**: `Bundle` MUST NOT be stored as a resource type.

### Schema derivation

- **FR-008**: The stored schema MUST be derived from the definition set for the
  content it describes, and the definition set alone determines the types and
  cardinality of those elements
  ([ADR-0005](../../docs/adr/0005-types-from-definitions-only.md)). Content it
  does not describe is typed only as FR-012 allows.
- **FR-009**: The system MUST support a fitted schema and a dense schema. The
  fitted schema is the default. _The dense schema is superseded by
  [2881](../2881-defined-schemas/spec.md): a schema defined up front takes its place, and generating one
  from the definitions is the schema generator follow-up._
  A dense schema carries a primitive's metadata group only when the ingest
  option that stores primitive ids and extensions is on, and then beside every
  primitive, populated where the source has an id or extensions and null
  otherwise (owner, 2026-11-12; ticket 17). Which further options limit the
  full dense schema was ticket 18's to decide, and is now the generator's.
- **FR-010**: The dense schema MUST be produced by the same traversal as the
  fitted one, differing only in the strategy that decides which children it
  descends into and where it stops, so the two cannot diverge in type,
  cardinality or field order. _Superseded by [2881](../2881-defined-schemas/spec.md): a defined schema is
  read by the same transform as an inferred one, so there is no second
  traversal._
- **FR-011**: A complex element MUST appear in a fitted schema only where some
  descendant leaf is populated. A primitive the source carried only as its id
  and extensions counts as populated.
- **FR-012**: The type and cardinality of an element the definition set
  describes MUST NOT be determined from the shape of the data. Types MAY be
  inferred from the data only for content the definition set does not describe,
  only when the user opts in, and every such column MUST be marked as not FHIR,
  so that FHIRPath and egress can tell it apart. That mode is a follow-up to
  this specification (D2 in
  [ingress-strictness](evidence/ingress-strictness/README.md)).
- **FR-013**: The definition abstraction MUST expose child enumeration in
  declaration order, with a choice element appearing once as a choice.
- **FR-014**: The definition abstraction MUST expose cardinality sufficient to
  determine whether an element repeats. It reports types as values of the R4
  enumeration.

### Ingest and egress

- **FR-045**: JSON and XML MUST be accepted and produced, as single resources
  and, on ingest, as bundles.
- **FR-060**: Every ingest format MUST store the same data for the same
  conformant resources. XML and bundles MUST NOT behave differently from JSON in
  what they keep, coerce or fail on.
  _Note (owner, 2026-10-22)_: during the interim (decision 134), XML keeps a
  decimal's lexical form while JSON still passes it through a double, so the
  two store a decimal's text differently and its value alike.
- **FR-061**: No ingest or egress route MAY parse into or build a FHIR object per
  row, HAPI included. The mechanism is chosen by a spike against SC-011
  ([ADR-0004](../../docs/adr/0004-no-per-row-hapi-no-catalyst-in-encoding.md)).
  The spike reported without a choice; until the choice is made, JSON is read
  with Spark's reader and XML with `from_xml`, both through a transform
  generated from the definitions (decision 134).
- **FR-062**: References between the entries of a bundle MUST be resolved to the
  relative reference of the target entry, keeping its version where the
  reference carries one.

### Losslessness

- **FR-016**: For input conforming to the definition set, a
  `JSON → storage → JSON` round trip MUST produce a semantically equal resource,
  with object key order ignored, array order significant and numbers compared
  numerically, subject to these exceptions, each dropped silently:
    1. `contained` resources (FR-006) and `Bundle` (FR-007);
    2. an inline resource held by an element declared as the abstract
       `Resource`, such as `Parameters.parameter.resource`;
    3. primitive ids and extensions, when the ingest option that stores them (ticket 17)
       is off, as it is by default;
    4. on a dense schema, content beyond the configured nesting, extension and
       open-type bounds (FR-017). Superseded by [2881](../2881-defined-schemas/spec.md): content outside a
       defined schema is dropped as its FR-006 and FR-006a describe, and the
       bounds belong to the schema generator follow-up;
    5. `base64Binary` whitespace, which decoding and re-encoding canonicalises.

    OQ-1 lists further exceptions that hold until ticket 16 decides
    otherwise. Content the definition set does not describe, or whose JSON type
    contradicts it, is not conformant input, so it is outside the guarantee
    rather than an exception to it (FR-063). The round trip through XML is held
    to the same guarantee.
    Evidence: [null-and-empty-handling.md](evidence/null-and-empty-handling.md).

- **FR-017**: On a dense schema the guarantee in FR-016 MUST hold within the
  configured nesting, extension and open-type bounds. What those bounds drop is
  an exception to the guarantee (FR-016), and is not reported. _Superseded by
  [2881](../2881-defined-schemas/spec.md) and the schema generator follow-up, as FR-016's exception 4 is._
- **FR-019**: Export MUST omit an absent element, a structure whose every field
  is null, and an array holding only nulls, except a repeating primitive's
  positional nulls, which align with its metadata group. A value array that
  holds only nulls beside a metadata group is omitted all the same, as the
  source of a primitive carried only as `_x` had no `x` (ticket 17).
  _(Subject to OQ-1.)_
- **FR-063**: Ingest and the engine have one behaviour on non-conformant
  content, with no modes, as
  [spec 2884](../2884-schema-check-invalid-as-empty/spec.md) specifies
  (rewritten from `trust`, decision 133's addendum of 2026-10-22). Conformant
  data at levels 1 to 4 gives correct results apart from FR-016's exceptions.
  Before any row of a resource type is stored or queried, the schema it is read
  with, inferred, defined or stored, is checked against the definitions, and a
  schema that does not comply fails that resource type with an error naming the
  resource type, the path and the types expected and found. A batch read with a
  defined schema checks its input as a read without one does. Malformed JSON or
  XML fails the read. No value fails ingest, and no value ever fails the engine
  (amended 2026-12-10 by spec 2884's FR-008 and FR-009; formerly a read with a
  defined schema failed fast, and JSON `""` beside numeric or boolean content
  failed a read while it ran, R36): an invalid value of a
  parsed-text type is an element that is empty wherever it is converted to a
  System type, and a native value its Spark type cannot hold is absent. Nothing
  is reported and nothing is validated. FR-016's exception 3 stays: the ingest
  option that stores primitive metadata decides whether ids and extensions are
  kept, and with them whether a null value they back is an item, so it can
  change positions in an array (spec 2884, FR-013, FR-020). Until OQ-1 is
  answered, the losses its interim answer lists are an exception
  (decision 134).

### Annotations

- **FR-021**: The decimal, date and quantity annotations MUST be emitted by
  default, each kind individually disableable. A kind carried in more than one
  field is governed by one switch.
- **FR-022**: The engine MUST compute correctly when any or all annotations are
  absent, using an annotation only as a fast path.
- **FR-023**: Whether an annotation is used MUST be decided from the schema,
  never per row.

### Query engine

- **FR-024**: Traversal to an element the definitions describe but the schema
  does not carry MUST yield an empty collection.
- **FR-025**: Traversal to an element the definitions do not describe MUST yield
  an empty collection.
- **FR-026**: Selecting a choice variant absent from the schema MUST yield an
  empty collection.
- **FR-027**: Combining an absent element with a populated one MUST succeed
  rather than fail on a type mismatch.
- **FR-028**: A view column declaring a FHIR type MUST have that type applied to
  the output column.
- **FR-029**: Deriving the output type of a column carrying no type information
  MUST fail with a message naming the column, its path and the remedy. An
  absent element is not such a column (FR-055).
- **FR-030**: A column produced for an absent primitive element MUST carry the
  type the definitions give that element.
- **FR-031**: Coding-valued columns MUST be decoded by field name, resolved once
  per schema, with absent fields decoding as null and a structure carrying no
  recognisable field rejected with an error naming the expected and actual
  fields.
- **FR-032**: Terminology operations MUST operate correctly on a Coding column
  narrower than the canonical structure.
- **FR-033**: Reference resolution MUST NOT depend on a stored versioned-key
  column. A precomputed key, if a join benchmark shows one is needed, MUST be an
  annotation the engine works without. Evidence:
  [t136-benchmark.md](evidence/t136-benchmark.md).
- **FR-034**: The engine MUST be able to navigate to a primitive element's id
  and extensions.
- **FR-035**: Query-time decimal precision MUST be the engine's System.Decimal,
  `DECIMAL(38,8)`, the type of the `numeric` annotation (FR-002), and the cap
  MUST be documented
  ([ADR-0009](../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md),
  "System.Decimal holds eight fractional digits; arithmetic follows Spark",
  #2893). It was `DECIMAL(32,6)` before ticket 41 and `DECIMAL(38,6)` before
  #2893. It holds 30 integer digits: a decimal literal or quantity literal
  beyond that is an error when the expression is built, and any other value of
  10^30 or more, stored, decoded or computed, is empty. FHIRPath requires a
  Decimal to provide at least the range (-10^28+1)/10^8 to (10^28-1)/10^8 with a
  step of 10^-8, which is `DECIMAL(28,8)`, and `DECIMAL(38,8)` covers it.
  **Known deviation.** Arithmetic uses Spark's decimal operators, and their
  results are cast back to System.Decimal. Spark keeps at least six fractional
  digits where a result would need more than 38 digits, so at `DECIMAL(38,8)`
  `+` and `-` keep seven fractional digits and `*` and `/` six, rounded half
  away from zero, where FHIRPath requires eight; `mod` and the division of two
  integers keep eight. An integer operand of decimal arithmetic is converted to
  System.Decimal first. The precision of each operator is documented in the
  engine-semantics contract and pinned by tests, and the FHIRPath conformance
  cases that need eight-place arithmetic are excluded, until
  [#3050](https://github.com/aehrc/pathling/issues/3050), "Make FHIRPath
  decimal arithmetic exact at eight fractional digits".
- **FR-036**: Unnesting MUST NOT reduce a read to a single leaf of a repeated
  element, because that drops rows from files lacking that leaf.
- **FR-054**: A column expression MUST be valid over every schema conforming to
  the definitions, deciding presence from the resolved input schema rather than
  when the expression is built (decision 136). Evidence:
  [t009a-analyzer-gate.md](evidence/t009a-analyzer-gate.md),
  [join-condition-limit.md](evidence/join-condition-limit.md).
- **FR-055**: An absent element MUST be a null typed by the definitions where
  unambiguous and by the bottom type where a concrete shape would over-constrain
  combination: a singular primitive takes its type, a repeating primitive an
  array of it, a singular complex element the bottom type, and a repeating
  complex element an array of the bottom type. Evidence:
  [spark-type-findings.md](evidence/spark-type-findings.md).
- **FR-056**: Two collections of the same FHIR type that must share a SQL type
  MUST be reconciled by projecting each by name into the merged type, never by
  a cast ([ADR-0002](../../docs/adr/0002-reconcile-shapes-by-name.md)).
- **FR-057**: Every struct type Pathling produces MUST be in canonical field
  order, except the output of a read with a defined schema, which follows that
  schema's order (FR-008 of `specs/2881-defined-schemas/`, ADR-0008). A schema
  obtained from storage may carry any order; FR-056 reconciles it by name.
  Operands that already share a type are left unprojected.
- **FR-058**: The merged type MUST be the recursive field-wise union of the
  inputs, and one implementation MUST serve both FR-056 and FR-041.
- **FR-059**: A complex value of a FHIR type MUST leave the engine in the fitted
  shape of the data it came from, and this MUST be documented. A complex value
  of a System type MUST have one fixed, complete set of content fields, the
  fields its literal can set, whatever produced it (decision 150). The
  engine-built `System.Quantity` and `System.Coding` MUST NOT carry the legacy
  layout's shape, including its `_fid` field. `System.Quantity` is
  `{value, unit, code, system}`, with `value` a `DECIMAL(38,8)` and no `_value`
  group. Its annotations, `__canonical_code` and `__canonical_value_exact`, are
  flat fields beside its content (decision 152), present where they are
  available without computing, and otherwise computed where an operation reads
  them. A canonical form is converted from the quantity's value at eight
  fractional digits, the value of the numeric annotation (FR-002), for a stored
  quantity, a literal, a quantity parsed from text by `toQuantity()` and a
  quantity search value alike. That value is the quantity's System.Decimal
  value, so a System quantity converted from a stored one, by `toQuantity()`, a
  union or `distinct()`, carries the stored canonical form where its schema has
  it, and the carried and the computed forms agree (#2893, ADR-0009). A
  quantity literal with more than 30 integer digits is an error. Its annotations do not leave the engine: a `System.Quantity` returned
  to a caller as a column has its content fields only (owner, 2026-11-10, for
  review in ticket 40). `System.Coding` is
  `{system, code, version, display, userSelected}`. Distinguishing
  `System.Coding` from `FHIR.Coding` in the type system is
  [#2804](https://github.com/aehrc/pathling/issues/2804).

### Reading and writing

- **FR-037**: File-based sources MUST determine the layout of the data they read
  and refuse the legacy layout, and every table FR-039 and FR-066 refuse, at read
  time, naming the resource type, the detected layout, the expected layout and the
  remedy. _Amended by spec 2922, 2026-12-18_: `datasets()` given a schema set
  MUST classify each dataset of a type the set names before projecting it onto
  the set's schema, and refuse every layout but the PoF layout and no layout
  column, since the projection adds the supported layout column where the
  dataset lacks it. Without a
  schema set, or for a type the set does not name, it classifies nothing.
- **FR-037a**: File-based sinks MUST determine the layout of the target they
  append or merge into and refuse what FR-037 refuses before any schema merge, with
  the same message. An overwrite is not refused.
- **FR-038**: Detection MUST be structural and MUST NOT require file access
  beyond the schema metadata the read already obtains.
- **FR-039**: A fitted but conforming schema that carries a supported layout
  column MUST be accepted, whatever other fields it has. A schema without a
  layout column MUST be refused, naming the resource type, `__pof_v1` and the
  remedy, re-import from source, and saying that a migration for tables written
  by pre-release builds is to come
  ([#3161](https://github.com/aehrc/pathling/issues/3161)).
- **FR-040**: Detection MUST NOT be disableable. Every source of stored data
  (Parquet, Delta and catalog) MUST make every layout check of FR-037, FR-039
  and FR-066, and offers no option to skip them; a source given a schema set
  makes them before it projects the data. Sinks have no such switch either.
  _Amended by spec 2922, 2026-12-17_: this requirement made detection
  disableable per source; the owner removed that opt-out.
- **FR-065**: Every dataset ingest produces from FHIR JSON or XML MUST carry a
  layout column at its root, named `__pof_v<n>` for layout version `<n>` (1 in
  this release, so `__pof_v1`), of a nullable boolean type, with every value null
  ([ADR-0006](../../docs/adr/0006-layout-identified-by-a-versioned-column.md)).
  It MUST be added whatever the schema mode and the annotation switches, MUST NOT
  be pruned by the fitted schema, and MUST NOT be emitted as FHIR content on
  egress. Everywhere else it is an ordinary column: sinks write it and sources
  read it unchanged. Its name and version rule are those of the Parquet on FHIR
  specification.
- **FR-066**: Detection MUST identify the layout by its layout column, by name
  and type alone: a root field named `__pof_v<n>` of boolean type. A version this
  release supports is the PoF layout. A higher version MUST be refused at read
  time and before an append or merge, as FR-037 and FR-037a refuse the legacy
  layout, naming the version found and the versions supported. More than one
  layout column MUST be refused, and so MUST a schema carrying both a layout
  column and the legacy layout's root marker, as mixed. A schema without a layout
  column is refused under FR-039, and is the legacy layout where it carries that
  marker. Structural markers of the PoF layout MUST NOT classify anything. Every
  refusal is an `UnsupportedLayoutException`.
- **FR-067**: A sink that stores the layout (Parquet, Delta and catalog tables)
  MUST refuse a batch whose schema has no supported layout column, or has an
  unsupported version, more than one layout column, or a layout column with the
  legacy marker, in every save mode and before anything is written, with an
  `UnsupportedLayoutException`. Sinks have no switch that turns this off. A sink
  that writes FHIR, such as NDJSON, leaves the column out (FR-065) and makes no
  such check. The check on the target (FR-037a) applies to an append or a merge and
  not to an overwrite, so an overwrite is the way to upgrade a table that lacks
  the column.
- **FR-041**: Reading a dataset whose files carry differing schemas MUST return
  the union of their elements, with no resource lost and cardinality preserved.
  Evidence: [merge-cost.md](evidence/merge-cost.md).
- **FR-042**: Appending a batch whose schema differs from the table's MUST
  succeed and widen the table schema, through every sink and save mode that
  writes into an existing table. A non-Delta catalog table MUST instead refuse a
  batch whose schema differs, before anything is written, naming the remedy.
  Evidence: [catalog-append-schema.md](evidence/catalog-append-schema.md).

### Legacy layout

- **FR-046**: The engine MUST read only the PoF layout. Legacy-layout data MUST
  NOT be readable as though it were the PoF layout.
- **FR-053**: _Withdrawn by decision 132._ The engine makes no check for the
  legacy layout beyond detection (FR-037 to FR-040). _Amended by spec 2884_:
  data that bypasses detection is refused by the stored schema check, which
  names a field the definitions do not describe (spec 2884, FR-007, R30).
- **FR-064**: A legacy export MUST convert a legacy-layout Parquet or Delta table
  to FHIR NDJSON, as a reusable component and as a command-line tool, outside
  `library-runtime` and the language bindings. Its losses MUST be documented.

### Compatibility

- **FR-043**: `encode`, `encodeBundle` and `decode` MUST be preserved in Java,
  Python and R, in the forms taking a resource name. Encoding a streaming
  dataset MUST work in the dense schema mode. _The streaming clause is
  superseded by [2881](../2881-defined-schemas/spec.md): its FR-012 encodes a stream given a schema, and
  its FR-013 keeps one without a schema refused._
- **FR-044**: The nesting, extension and open-type options MUST bound the dense
  schema and MUST NOT apply to the fitted one. Evidence:
  [encoder-scope.md](evidence/encoder-scope.md). _Superseded by
  [2881](../2881-defined-schemas/spec.md): the options become shortcuts of the schema generator
  follow-up._
- **FR-047**: The published documentation MUST describe the PoF layout, its
  schema modes and annotations, the refusal of the legacy layout, the legacy
  export, and the caveat for direct SQL consumers. The schema modes are
  superseded by [2881](../2881-defined-schemas/spec.md): its FR-022 documents defined schemas in their
  place.

### Module boundary

- **FR-048**: Definition and schema-derivation code MUST NOT depend on internal
  Spark Catalyst API, enforced by a dependency prohibition in the build.
- **FR-049**: Encoding code MUST NOT reference internal Spark Catalyst API,
  enforced by the build at the level of imports.
- **FR-050**: The encoding path MUST contain no expression encoder, no
  hand-authored serializer or deserializer expression tree, and no FHIR object
  in a per-row plan.
- **FR-051**: The legacy `encoders` module MUST remain at its Maven coordinates,
  unmodified in its encoding behaviour, because the legacy export depends on it.
  The one exception is that it canonicalises quantities with the same exact UCUM
  arithmetic as `fhir-schema`, because the UCUM library holds one arithmetic for
  the whole JVM. The legacy export only decodes, so this does not affect it.
- **FR-052**: The query-time expression toolkit MAY use and extend internal
  Catalyst API; FR-048 and FR-049 do not reach it.

### Key Entities

See [`CONTEXT.md`](../../CONTEXT.md): resource table, layout (PoF and legacy),
schema mode (fitted and dense), definition set, annotation, primitive metadata
group, canonical field order, finding, absent element, FHIR type, System type,
reconciliation, legacy export, layout column.

## Success Criteria _(mandatory)_

- **SC-001**: A round trip over the FHIR R4 specification examples and a Synthea
  dataset produces semantically equal resources for 100% of conformant input,
  through JSON and through XML, with numbers compared numerically, judged
  subject to FR-016's exceptions.
- **SC-002**: The FHIRPath test suite, both conformance baselines and the
  SQL-on-FHIR compliance suite pass over the PoF layout with fitted schemas, and
  a curated subset passes with dense schemas. _The dense subset is superseded
  by [2881](../2881-defined-schemas/spec.md): its FR-021b runs both YAML suites with defined schemas in
  the regular build._
- **SC-003**: The conformance exclusion baselines gain no new entries, and every
  obsolete entry is removed.
- **SC-004**: The full engine test suite passes over files written with every
  annotation disabled.
- **SC-005**: A dataset whose files carry differing schemas returns every
  resource with correct cardinality, on raw files and on a Delta table.
- **SC-006**: Reading legacy-layout data fails at read time with a message naming
  the resource type, the detected layout and the remedy, for every file-based
  source; appending or merging into it fails the same way, for every file-based
  sink.
- **SC-007**: Encode, decode, planning and execution are each measured against
  the baseline captured before any change. No outcome is required. Evidence:
  [baseline.md](evidence/baseline.md),
  [t136-benchmark.md](evidence/t136-benchmark.md).
- **SC-008**: No public API of the library changes incompatibly in Java, Python
  or R, except the removal of the Java `encode` overloads taking a HAPI class and
  returning a dataset of it, which only the legacy encoder could produce.
- **SC-009**: The build fails if internal Catalyst API is introduced into the
  definition and schema module or the encoding code.
- **SC-010**: One column expression, built without reference to any dataset,
  applied to a fitted and to a dense dataset holding the same resources, yields
  equal results for every expression in the engine's expression-level test set.
  _Superseded by [2881](../2881-defined-schemas/spec.md): its FR-021, FR-021b and SC-005 show that results
  do not depend on the stored schema._
- **SC-011**: Encode and decode are no slower than at the PoF switch, measured on
  the same benchmark, within the measured drift of about 10%
  ([t136-benchmark.md](evidence/t136-benchmark.md)).
- **SC-012**: A legacy-layout table written by the legacy encoder, exported and
  re-imported, holds every resource of the source, equal to it except for the
  losses FR-064 documents.

## Assumptions

- The FHIR version is R4. The definition abstraction reports R4 types, and HAPI
  remains the source of the structural definitions
  ([#2818](https://github.com/aehrc/pathling/issues/2818)).
- Profiles are out of scope.
- The server is pinned to the last release before the PoF layout. It moves to
  the PoF layout separately, using the legacy export to migrate its warehouse,
  and maps the library's refusal to its own errors. That work is outside this
  specification.
- Removing internal Catalyst API from the query-time toolkit is out of scope.
- Distinguishing `System.Coding` from `FHIR.Coding` in the type system is
  [#2804](https://github.com/aehrc/pathling/issues/2804), outside this
  specification, except for the shape of the engine-built `System.Quantity`
  and the absence of `_fid` from the engine-built `System.Coding` (FR-059).

## Open questions

- **OQ-1: Which representation losses does the ingest and egress rework
  remove?** Ticket 16 chooses between transforming the schema Spark's reader
  infers and a parser of our own driven by the definitions, for JSON and XML,
  in both directions, under FR-049, FR-050 and SC-011, on the evidence of the
  ingest spike (ticket 08). Its outcome decides the following, each stated here
  as the target with today's behaviour as the fallback if the rework does not
  remove it:
    - the decimal's lexical form (FR-002). Today a number passes through a double,
      so trailing zeros, exponent notation and precision beyond a double are not
      preserved;
    - the granularity of a contradicting value (FR-063). Today a primitive
      column that Spark widens for a contradicting value is cast to the declared
      type one value at a time, so the conformant values in it survive, and the
      contradicting value may become null, fail the read or be stored wrong;
    - empty structures and null-only arrays on export (FR-019). Today what is
      stored for a structure emptied by non-conformant content is undefined
      (FR-063), and it may be written as `{}`;
    - a value a converter cannot store, such as an integer beyond the range of an
      int, which today becomes null.

    _Interim answer (decision 134)_: the spike measured four candidates and
    reported without a choice, which is deferred to ticket 16. Until then every
    loss above is kept, as today's behaviour, on JSON and on XML alike, except
    that XML keeps a decimal's lexical form (decision 134's note of 2026-10-22). In
    addition, empty values are handled as Spark's reader handles them. `{}` is
    dropped silently, and so are `null` and `[]`. In
    a batch, `[]` can instead be stored as an empty array and `{}` as a present
    structure holding nothing. `""` is stored. Malformed base64 becomes null. On JSON only, a malformed document is accepted silently:
    text after the object is ignored, a top-level array becomes several
    resources, and a duplicate key keeps its last value. XML fails the read on
    its malformed cases, so the two formats differ here until ticket 16. The
    per-value scope of decision 133 does not apply.

- **OQ-2: Are column expressions bound to a schema?** Today a column expression
  is built without a dataset and resolves presence against whatever schema it
  meets (FR-054), which lets callers combine FHIRPath and search columns with
  other SQL filters, but rests on a fragile root reference that needed special
  handling in join conditions. The alternatives are binding at evaluation time,
  and an unbound expression bound to a schema when the dataset is known. The
  answer decides FR-054, SC-010 and the fitted-versus-dense parity tests. Any
  change is weighed against SC-008.

    _Answer (decision 136, owner, 2026-10-23)_: no. A column expression stays
    unbound, as FR-054 states. The question is revisited with the support of
    extra fields, whose implementation may need a schema the definitions do not
    give.
