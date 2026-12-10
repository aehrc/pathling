# Implementation Plan: Check schemas early, and read invalid values as empty

**Feature**: `2884-schema-check-invalid-as-empty` | **Date**: 2026-12-02, revised 2026-12-03 | **Spec**: [spec.md](spec.md)

## Summary

There is one behaviour and no modes. Before any row of a resource type is stored or queried, the schema
it is read with is compared with the schema the definitions derive, from the schema alone, so no Spark
job runs beyond the inference the read already makes. There are three rules, in one new `io` class,
`SchemaCheck`:

- **Inferred from JSON**: each field's type must be one that correctly encoded FHIR gives it (the
  accepted types in [data-model.md](data-model.md)), and an array must appear exactly where the
  definitions give one. Inference sets `dropFieldIfAllNull`, so a field that holds only `null`, `[]` or
  `{}` has no column. An undescribed field is dropped with one warning for the read, naming its path,
  a name that matches an element's only when case is ignored included; `contained` and an inline
  resource beneath an abstract `Resource` are dropped without a warning (FR-006, R40). The schema is
  inferred with case-sensitive names, so that Spark does not merge such a field into the element, and
  read with the schema the check keeps; XML documents are first rid of case variants of its names.
- **Inferred from XML**: structure only. A repeating element seen once passes, and a singular element
  seen more than once, or text where the definitions give a structure, fails (R33).
- **Layout** (stored Parquet, Delta, catalog tables and datasets, and every defined schema): each
  primitive must have exactly the Spark type the layout stores, with the layout's cardinality, as
  `SchemaCanonicalisation` already checks. Undescribed fields fail. In a stored schema a known
  annotation of the wrong type fails and an unknown `__` field is ignored. A defined schema's
  annotations are ignored.

A failure names the resource type, the path, the type expected and the type found, and stops that
resource type only. A batch read with a defined schema infers and checks its input as a read without
one does, and every parse of the data is permissive, so a value that does not fit is absent (FR-008,
amended 2026-12-10; formerly the defined-schema read kept Spark's fail-fast parse).

In the engine, an invalid value of a parsed-text type (`date`, `dateTime`, `instant`, `time`,
`decimal`) is an element. It is counted and keeps its position, and it is empty wherever it is converted
to a System type. To get there, `DateRangeKind` and the time boundary functions give null in place of
throwing, and `DefaultRepresentation` stops removing decimals that do not decode, which also makes a
decimal beyond `DECIMAL(38,8)` an element (R29). Conversions, comparison keys and SQL on FHIR output
treat such a value as described in FR-015 to FR-017a. A column gives NULL for an invalid value, or leaves
it out of a `collection: true` column, as it does for any item with no System value, a valid decimal
beyond `DECIMAL(38,8)` included (R29). A decimal column gives the stored text of every other valid
stored decimal, and a computed one, such as a constant, gives the number (R28). Writing to JSON gives a
stored decimal as a JSON number, as stored where its text is already one and otherwise as the number
the safe cast reads, and leaves out a decimal the cast does not read while writing its id and
extensions, for whole resources and elements alike (FR-010a, R39).

A null position of an array is dropped on traversal, primitive or complex, at every level (R31). Today
the engine drops it at the top level and under a singular parent. Read without primitive metadata, it
keeps one under a repeating parent as a null item that `count()` counts: every field that
`DefaultRepresentation.traverse` reaches at `:162`, complex or primitive, because it and
`ColumnRepresentation.traverseExtension` remove nulls only from the per-parent arrays before they
flatten; and decimals and dates, which `:152-153` send to `traverseStored`, through its `keepAbsent`
path, the only place `keepAbsent` is true. Read with primitive metadata, primitives are filtered by
`isElement`. Those traversals, the top-level `ResourceRepresentation.traverseStored`, and
`traverseChoice`, which can leave a null it computes in its result, are made to drop nulls
consistently. A primitive whose value is null but whose stored metadata holds an id
or extensions stays an item with no value, as it does today (decision 141); without stored metadata it
is dropped. With primitive metadata stored, ingest pairs a primitive array with its metadata over the
longer of the two (FR-014).

Tracking: #2884 is rescoped to this specification and #2921 is folded into it (R6). The work is on
`issue/2884`, with one PR per story or small group into `release/11.0.0`, in this order: US1, split
into the check itself and its use by the readers, US5, US3 with US4, then US2. #2881 is released together with this feature, and slice 07 of its tasks (the
refusal of a non-PoF defined schema and the check of stored schemas, its T024, T025 and the
stored-clash case of T019) is delivered by US1 here.

## Technical Context

**Language/Version**: Java 21. Python and R only through the existing suites.
**Primary Dependencies**: Apache Spark 4 SQL (Column API only in `fhir-schema` and `io`), Delta Lake.
**Storage**: Parquet and Delta in the Parquet on FHIR layout.
**Testing**: JUnit 5 in `fhir-schema`, `io`, `fhirpath` and `library-api`; the FHIRPath DSL tests; the
YAML conformance suites; the SQL on FHIR compliance suite. Every suite runs under both
`spark.sql.ansi.enabled` settings (`-Dpathling.test.ansiEnabled=false` for the second).
**Target Platform**: Spark on the JVM: local, cluster and Databricks.
**Project Type**: library.
**Performance Goals**: SC-006. The check reads schemas only. `dropFieldIfAllNull` changes inference,
not the number of passes. The engine loses one decode in traversal (`StoredDecimal.decodable`). A
SQL on FHIR date column over data without range annotations now parses each date it outputs, to find
the invalid ones (`SystemDateTime.valid` in `getOutputColumn`). A parse that fails is cached as one that
succeeds is (`DateRangeKind`'s `PARSES`), so an invalid date is parsed no more often than a valid one.
This is measured with the rest.
**Constraints**: no internal Catalyst API in `fhir-schema` or `io`; no findings, warnings or logs about
non-conformant content (FR-018); annotations stay a fast path decided from the schema.
**Scale/Scope**: every resource type; JSON, XML and bundles at ingest, inferred and defined; Parquet,
Delta, catalog tables and datasets at read.

## Constitution Check

Checked against the global and project `CLAUDE.md` files and `CONTRIBUTING.md`.

- **Simplicity**: no modes, options or reporting. The layout rule grows out of
  `SchemaCanonicalisation`'s existing walk, and the safe parses already existed (`startOrNull`,
  `try_cast` in `DecimalNumericKind` and `PrimitiveConverter.casting`); `startOrNull` has since been
  merged into `DateRangeKind.start`, which gives null where a text does not parse. Pass.
- **Test-driven development**: each story starts with failing tests over the shared corpus. Pass.
- **Java conventions**: Google style through spotless, `final`, Jakarta nullability annotations, one
  top-level class per file, `Optional` and `Stream` composition, logic outside function providers.
  Pass.
- **Module boundaries**: the check lives in `io`, which `library-api` already depends on. The stored
  type of each annotation field is added to `fhir-schema`, where the annotation kinds live. Pass.
- **Only strictly necessary code**: the throwing date bounds are merged into the non-throwing `start` and
  `end`, and `StoredDecimal.decodable` is removed, neither kept beside the new behaviour. Pass.
- **Test-expectation approval**: changing YAML, FHIRPath-layer and SQL on FHIR expectations needs owner
  approval. The tasks that do so are marked. Pass.

No violations.

## Project Structure

### Documentation (this feature)

```text
specs/2884-schema-check-invalid-as-empty/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── checklists/requirements.md
├── design/null-positions.md   # Options for keeping null positions; not adopted (R31).
├── evidence/          # The Spark probe; the benchmark comparison (T049).
└── tasks.md
```

### Source code (repository root)

```text
fhir-schema/src/main/java/au/csiro/pathling/schema/annotation/
├── AnnotationKind.java                # The stored type of each annotation field.
├── kinds/                             # Each kind's stored type (T010).
├── kinds/DateRangeKind.java           # Bounds null on text that does not parse.
└── kinds/DecimalNumericKind.java      # read() widens only a legacy DECIMAL(38,6) annotation (T054, R35).

io/src/main/java/au/csiro/pathling/io/
├── SchemaCheck.java                   # New, public: the inferred-JSON, inferred-XML and layout rules.
├── SchemaCanonicalisation.java        # Shares the layout walk; errors name the expected type.
├── FhirJsonReader.java                # dropFieldIfAllNull; inferred schemas checked before toLayout.
├── FhirXmlReader.java, XmlIngestShape.java  # Structural check of the inferred XML schema.
├── DefinedSchemaLogic.java            # Defined schemas checked by the layout rule.
├── Annotator.java                     # repeatingGroup pairs over the longer array.
├── PrimitiveConverters.java, ResourceTransformer.java  # Safe casts; one JSON rule for decimals (T040).
└── FhirJsonWriter.java, FhirXmlWriter.java, XmlEgressShape.java  # Writing stored invalid values (T040).

fhirpath/src/main/java/au/csiro/pathling/
├── fhirpath/column/DefaultRepresentation.java, StoredDecimal.java  # Nulls dropped at every level; invalid decimals kept.
├── fhirpath/column/StoredPrimitive.java  # paired: an empty group paired as a null (T043).
├── fhirpath/column/ResourceRepresentation.java  # traverseStored drops the nulls isElement filtered.
├── fhirpath/column/ColumnRepresentation.java  # traverseExtension and traverseChoice drop their nulls.
├── fhirpath/column/SystemDateTime.java  # tryFromText moves to the merged bounds (T026).
├── fhirpath/comparison/TemporalComparator.java, StoredDecimalComparator.java  # Deduplication by equality (R26).
├── fhirpath/function/provider/ConversionLogic.java, ValidationLogic.java
├── fhirpath/collection/DecimalCollection.java    # toString and SQL on FHIR output.
├── fhirpath/collection/DateCollection.java, DateTimeCollection.java, TimeCollection.java  # toString of an invalid value.
└── sql/misc/LowBoundaryForTime.java, HighBoundaryForTime.java

library-api/src/main/java/au/csiro/pathling/library/io/source/
├── FileSource.java                    # Stored check in load(), where a subclass opts in.
├── ParquetSource.java, DeltaSource.java  # Opt in to the stored check.
├── CatalogSource.java, DatasetSource.java  # Stored check where each type's dataset is built.

io/src/test/resources/nonconformant/   # The shared corpus (R5).
io/src/test/java/au/csiro/pathling/io/NonConformantParquetFixtures.java
fhirpath/src/test/java/au/csiro/pathling/test/yaml/YamlSupport.java  # Layout types for subjects (T052).
fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/DecimalCollectionTest.java  # One test removed (T054).
fhirpath/src/test/java/au/csiro/pathling/test/yaml/SuiteInputs.java, resolver/SuiteSchemas.java  # Fixture exclusion (T053).
site/docs/libraries/io/schema.md       # "Conformance" section.
```

**Structure Decision**: the corpus and the Parquet fixtures live in `io`'s test sources. `io` gains the
`test-jar` goal, and `fhirpath` and `library-api` a test-scope dependency on it. The root POM already manages the `io`
test-jar. No new module.

## Phase 0: Research

Recorded in [research.md](research.md), R0 to R40 (R3 dropped, R27 superseded by R31, R21 reversed and
R26, R28 and R29 amended by the owner on 2026-12-03, R33 confirmed by the owner, R34 and R35 added by
the owner, R36 to R40 added by the owner from 2026-12-04 to 2026-12-09, R39 superseding R34),
with the Spark facts in
`evidence/spark-json-probe.md`. Nothing is left to measure before building, apart from the benchmark of
SC-006, which runs last.

## Phase 1: Design & Contracts

- [data-model.md](data-model.md): the schema check and its three rules, with the stored and accepted
  inferred type of each primitive; invalid values; null positions; exceptions.
- **Contracts**: no new public API in `library-api`. `SchemaCheck` is public in `io` only so that the
  `library-api` sources can call it; its API is fixed in T011. `NonConformantSchemaException`, public in
  `io` and extending `IllegalArgumentException`, is what a failed check throws to every caller. The behaviour contract is the documentation (FR-021, FR-022).
- [quickstart.md](quickstart.md).

## Phases of delivery

| Phase | PR  | Content                                                               |
| ----- | --- | --------------------------------------------------------------------- |
| 1-2   | 1a  | Setup and foundation: the corpus, the Parquet fixtures, the test-jar. |
| 3     | 1a  | US1: the annotation types and `SchemaCheck`, tested from schemas.     |
| 3     | 1b  | US1: the check in every reader and source. Unblocks #2881's release.  |
| 4     | 2   | US5: invalid values are elements; no throwing, no dropped decimals.   |
| 5     | 3   | US3 and US4: values the check cannot see, and null positions dropped. |
| 6     | 4   | US2: documentation, FR-022 divergences, spec 001's FR-063.            |
| 7     | 4   | Final: benchmark (SC-006) and every suite under both ANSI settings.   |

## Risks and open points

The owner settled the first review's points on 2026-12-02: every array position is an item whatever the
metadata option (R27, superseded on 2026-12-03 by R31), US5 scenario 9 uses `ofType` (removed on
2026-12-03 with FR-016a, R21), decimal columns give the stored text of every stored value (R28, amended on
2026-12-03 to leave invalid values out), decimals beyond `DECIMAL(38,8)` are elements (R29), legacy-layout recognition with layout
detection off is #2922's (R30), and partial sink output, canonicalisation and defined-schema decimals
are documented as edge cases. The points below were left open; the first two are now resolved.

1. **Null positions reach the evaluation core.** Resolved by R31 (owner, 2026-12-03): null positions
   are dropped on traversal, so a null in an engine column keeps meaning "no item", and no new
   representation is needed. `design/null-positions.md` is kept as the record of the options that were
   not adopted.
2. **`hasValue()` is not implemented.** Resolved: the scenarios use `exists()` and a comparison, and a
   null value backed by metadata is the only item without a value, as it is today.
3. **Expectations that change.** Dropping null positions consistently changes `count()` and indexing
   for complex arrays under a repeating parent (such as `contact.telecom`) and for extensions under a
   repeating parent, wherever existing tests or conformance suites hold nulls there; and R28 changes
   every decimal column's text. Both need owner approval (T024, T031, T036, T042), as do the DSL and
   YAML results that change when decimal subjects become text (T052). The changes expected
   are listed for the owner before they are made, starting with
   `PrimitiveMetadataTest.aRepeatingDateTimeOrDecimalWithoutAValue` (`:372`).
4. **Consumers outside the readers.** The check's error text reaches `PathlingContext.canonicalSchemas`
   (`PathlingContext.java:831`), and the stored check in `DatasetSource.dataset` reaches the server's
   `SnapshotDeltaSource` and `DynamicDeltaSource`. The server builds against library 10.0.0, so it is not
   built against this change (T048).
5. **Primitives with no value and cardinality.** A primitive with no value but with metadata is an item,
   yet some operators and conversions do not count it towards cardinality. This is open, tracked in #3100.
