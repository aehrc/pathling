# Tasks: Check schemas early, and read invalid values as empty

**Input**: Design documents in `specs/2884-schema-check-invalid-as-empty/`
**Prerequisites**: plan.md, spec.md, research.md, data-model.md, quickstart.md.

**Tests**: Test-driven development is mandatory. Every behaviour is covered by a test task that precedes
its implementation task, and those tests must be written to fail first. Every test runs under both
`spark.sql.ansi.enabled` settings. Changes to YAML conformance, FHIRPath-layer and SQL on FHIR
expectations need owner approval before they are committed; those tasks say "owner approval".

**Organisation**: Tasks are grouped by user story, in the owner's order of delivery.

## Delivery

| PR  | Content                                                 | Tasks                           | Blocked by |
| --- | ------------------------------------------------------- | ------------------------------- | ---------- |
| —   | GitHub tracking, not part of a PR                       | T001                            | —          |
| 1a  | Setup, foundation, and US1's `SchemaCheck` from schemas | T002–T006, T010, T011, T051     | —          |
| 1b  | US1: the check in every reader and source               | T007–T009, T012–T016, T052–T055 | PR 1a      |
| 2   | US5 (invalid values are elements)                       | T017–T024, T026–T031, T033      | PR 1b      |
| 3   | US3 and US4 (values and null positions)                 | T034–T038, T040–T043, T056      | PR 2       |
| 4   | US2 (documentation) and the final phase                 | T044–T050                       | PR 3       |

Each PR targets `release/11.0.0` from a branch off `issue/2884`. A PR is split if it would change more
than about 800 lines. US1 delivers slice 07 of `specs/2881-defined-schemas/tasks.md`: the refusal cases
of its T007, T008, T015, T019 and T029, the stored-clash case of its T019, the checks before projection
of its T024 and T025, and its moved lines of T049.

## Format: `[ID] [P?] [Story?] Description`

- **[P]**: can run in parallel (different files, no dependency on incomplete tasks).
- **[Story]**: the user story a task belongs to; omitted for Setup, Foundational and Final.
- Paths are relative to the repository root. `io/…/io/` is `io/src/{main,test}/java/au/csiro/pathling/io/`,
  `fhirpath/…/` is `fhirpath/src/{main,test}/java/au/csiro/pathling/`, and `library-api/…/source/` is
  `library-api/src/{main,test}/java/au/csiro/pathling/library/io/source/`.

---

## Phase 1: Setup

- [x] T001 Rescope #2884's body to point at `specs/2884-schema-check-invalid-as-empty/spec.md`, and close
      #2921 as folded into #2884 (R6). The owner approves the text first. This is GitHub work, not part
      of a PR.
- [x] T002 Make `io`'s test resources and classes visible to `fhirpath` and `library-api` tests: add the
      `test-jar` goal of `maven-jar-plugin` to `io/pom.xml`, and a test-scope `test-jar` dependency on
      `io` to `fhirpath/pom.xml` and `library-api/pom.xml`, the second because T009 reads T004's
      fixtures. The root `pom.xml` already manages the `io` test-jar (R5).
- [x] T051 Make the test sessions of `io` (`TransformFixtures.spark`, `TransformFixtures.java:53-67`),
      `fhir-schema` and `library-api` honour `pathling.test.ansiEnabled`, as `fhirpath`'s do
      (`UnitTestDependencies`), so that every test runs under both ANSI settings and no conversion depends
      on the setting (FR-010, R1).
      Deviation: with ANSI off, `io`'s `Projection` failed to rebuild a nullable struct whose leaf type
      differs from the target's (`DefinedSchemaLogicTest.layoutSchemaEqualsBaseSchema`), because its null
      branch took the target's type. The owner had it fixed here: the null branch now keeps the
      dataset's type, as `Projection`'s Javadoc says. `fhir-schema`'s tests build no Spark session, so
      it needed no change.

---

## Phase 2: Foundational (the shared corpus)

**Purpose**: one set of non-conformant fixtures that `io` and `fhirpath` tests both read (FR-019).

- [x] T003 [P] Create the JSON and XML corpus in `io/src/test/resources/nonconformant/`, with one file per
      case of [data-model.md](data-model.md):
    - `schema/`: batches whose inferred schema fails, one per row of the failing cases of US1, and
      `mixed-patient-observation.ndjson` for US1 scenario 13;
    - `passing/`: batches whose inferred schema passes, the repeating element seen once of US1 scenario
      7 and the undescribed element of scenario 8;
    - `empty/`: the empty-content cases of US1 scenarios 4 to 6;
    - `values/`: compliant schemas with bad values (US3), and the array cases (US4);
    - `parity/`: the same conformant content in JSON and XML (SC-005).
- [x] T004 [P] Add a test-side writer of directly written Parquet in
      `io/src/test/java/au/csiro/pathling/io/NonConformantParquetFixtures.java`, taking the caller's
      `SparkSession`: stored schemas that fail (US1 scenarios 10 and 12), a subset of the layout
      (scenario 11), and PoF data holding invalid dates, dateTimes, instants, times and decimals with and
      without annotations, the annotations of an invalid date written as explicit null literals because
      `DateRangeKind` throws on it until T026; a primitive array `["Ann", null, "Peter"]` with and
      without metadata; `given: [null, "Bob"]` with a `_given` group holding exactly one extension at the
      null (US4 scenario 3), and the same without the group; `given: [null, "Bob"]` with
      `_given: [{"id": "g0", "extension": [...]}, {"id": "g1"}]` (T037); `given: [null, "Bob"]` with
      `_given: [{"extension": []}, null]` (T043); a date array whose nulls are backed by metadata (T022);
      complex arrays with a null item at the top level (`name`), under a singular parent
      (`maritalStatus.coding`) and under a repeating parent (`contact.telecom`); extensions with a null
      item; one string and one boolean extension (T036); and null or disagreeing annotations (FR-013,
      FR-016).

**Checkpoint**: `mvn install -pl io -am` publishes the corpus in the `io` test-jar.

---

## Phase 3: User Story 1 - A schema that does not comply fails early (P1) 🎯 MVP

**Goal**: FR-003 to FR-007, SC-002. **PRs 1a and 1b.**

### Tests ⚠️ write first, confirm failing

- [x] T005 [P] [US1] Test the layout rule in `io/…/io/SchemaCheckTest.java`, from schemas alone with no
      Spark job: each primitive passes only with its stored type of data-model.md (`long` for
      `multipleBirthInteger`, or a Parquet decimal for a decimal, fails); cardinality both ways; metadata
      groups; an undescribed field fails at the top level and nested, `_rescued_data` and `contained`
      included; a subset passes; in a stored schema a known annotation of the wrong type (`__numeric` as
      `string`) fails and `__foo` is ignored; a defined schema's annotations are ignored; nullability and
      field metadata are ignored. Each error names the resource type, path, expected type and found
      type (FR-003, FR-006, FR-007).
- [x] T006 [US1] Test the inferred-JSON rule in `io/…/io/SchemaCheckTest.java`: every accepted type of
      data-model.md passes; `string` for an integer, `bigint` for a string, `double` and a decimal type
      for an integer, `string` for a decimal, and an array or a structure in the wrong place fail;
      undescribed fields pass. The failure of US1 scenario 1 asserts its exact text,
      `expected integer (inferred as bigint), found string` (FR-004, FR-006).
- [x] T007 [P] [US1] Test inferred reads over `nonconformant/schema/`, `nonconformant/empty/` and
      `nonconformant/passing/` in
      `io/…/io/SchemaCheckReadTest.java`, for JSON files, documents and bundles: US1 scenarios 1 to 6
      and 8, each failure raised before any row is stored, with a `SparkListener` showing no job beyond
      inference, and scenario 1's error holding the exact text
      `expected integer (inferred as bigint), found string`. Add the XML cases of scenario 7, read as
      documents and as bundles, text where a structure is expected included (FR-003 to FR-006, R33).
- [x] T008 [P] [US1] Test defined schemas in `io/…/io/DefinedSchemaReadTest.java` and
      `io/…/io/DefinedSchemaLogicTest.java`: a schema with an undescribed field, or with
      `multipleBirthInteger` as `long`, fails every JSON and XML read with no Spark job, and its
      annotation fields are not refused (US1 scenario 9; #2881's T007, T008 and T015 refusal cases).
      Add the same for `encodeWithSchema` and `encodeBundleWithSchema` in
      `library-api/src/test/java/au/csiro/pathling/library/StreamingEncodeTest.java` (#2881's T029).
- [x] T009 [P] [US1] Test stored reads in `library-api/…/source/StoredSchemaCheckTest.java` over T004's
      tables, for parquet, delta, tables and datasets, with and without a schema set, writing each kind
      with `SchemaSetSources.write(kind, …)` and `LayoutFixtures` rather than a new writer: US1 scenarios
      10 to 12, and a stored type that clashes failing before projection (#2881's T019 stored-clash
      case). Test scenario 13 for ndjson and bundles, which are not checked as stored data. Test that
      `DeltaSink`, `ParquetSink` and `CatalogSink` (`CatalogSink.java:247`) add no check beyond
      `LayoutDetector.check` (FR-003, FR-006, FR-007).

### Implementation

- [x] T010 [US1] Give each annotation field its stored type (`__numeric` as `SystemDecimal.TYPE`,
      `__start` and `__end` as timestamps, `__canonical_code` as text, `__canonical_value_exact` as
      `ExactDecimal.TYPE`) in
      `fhir-schema/src/main/java/au/csiro/pathling/schema/annotation/AnnotationKind.java` and its kinds
      (FR-007).
- [x] T011 [US1] Implement `SchemaCheck` with the layout, inferred-JSON and inferred-XML rules in
      `io/src/main/java/au/csiro/pathling/io/SchemaCheck.java`, sharing the walk of
      `io/src/main/java/au/csiro/pathling/io/SchemaCanonicalisation.java`. Both places where that walk
      reads annotations take T010's types: the annotation branch of `ordered` (`:117-121`) and
      `requireGroupFields` (`:200-214`), which today checks only `id` and `extension`. Canonicalisation
      keeps dropping undescribed fields (#2881's FR-027) and adopts the error naming the expected type,
      which `PathlingContext.canonicalSchemas` (`PathlingContext.java:831`) passes on to its callers.
      The API (owner, 2026-12-03):

    ```java
    public final class SchemaCheck {
      public static void layout(ResourceDefinition resource, StructType schema, boolean checkAnnotations);
      public static void inferredJson(ResourceDefinition resource, StructType inferred);
      public static void inferredXml(ResourceDefinition resource, StructType inferred);
    }
    ```

    - `layout` applies the layout rule to stored schemas (`checkAnnotations` true: a known annotation of
      the wrong type fails and an unknown `__` field is ignored) and to defined schemas (false: every
      annotation is ignored). Each call site says in a comment what the flag means.
    - The methods take the `ResourceDefinition`, not a definition context and a name. A caller resolves
      it once with `DefinitionContext.findResourceDefinition`, which refuses a name that is not a
      resource type, and `Bundle` stays refused where a type name comes in (the readers and
      `canonicalSchemas`, through `StorableResourceType.require`). `SchemaCanonicalisation.canonicalSchema`
      takes a `ResourceDefinition` too. Messages name the type with `getResourceCode()`.
    - A failure throws a new public `NonConformantSchemaException` in `io`, extending
      `IllegalArgumentException`, so existing catches keep working and the language libraries can tell
      it apart.
    - One walk over the definitions, extracted from `SchemaCanonicalisation`, serves both classes:
      canonicalisation orders and drops fields with it, and `SchemaCheck` checks each field with it, so
      both raise the same messages.
    - Every message names the resource type, the path, what was expected and what was found:
        - inferred JSON: `Patient: multipleBirthInteger: expected integer (inferred as bigint), found string`;
        - several accepted inferred types:
          `Observation: valueQuantity.value: expected decimal (inferred as double, bigint or decimal), found string`;
        - cardinality: `Patient: name.given: expected an array of string, found string`;
        - layout: `Observation: valueQuantity.value: expected decimal (stored as string), found double`;
        - XML structure: `Patient: name: expected HumanName, found text`.

    T006 and T007 assert these texts (FR-003 to FR-007).

- [x] T053 [US1] Leave `quantity-example.json` out of the schema the fhirpath-js suite infers, in
      `SuiteInputs` and `SuiteSchemas` (`fhirpath/src/test/java/au/csiro/pathling/test/yaml/`), as
      `AnnotationFreeSuiteTest.NON_CONFORMANT_FIXTURES` does. `SuiteSchemas.schemaFor`
      (`SuiteSchemas.java:78-86`) infers one QuestionnaireResponse schema across the suite's fixtures, so
      once T012 checks it, that one fixture fails inference for all of them (FR-019).
- [x] T012 [US1] Set `dropFieldIfAllNull` in `FhirJsonReader.json`, and check the inferred schema before
      `toLayout` in the inferred `read(path)`, `read(documents)` and `readBundles`, in
      `io/src/main/java/au/csiro/pathling/io/FhirJsonReader.java` (FR-004).
- [x] T013 [US1] Check the schema Spark infers from XML for structure before it is shaped, in
      `XmlIngestShape.of` (`io/src/main/java/au/csiro/pathling/io/XmlIngestShape.java`), as
      `FhirXmlReader`'s inferred layout calls it. Text where the definitions give a structure fails, like
      any other structural mismatch (FR-005, R33).
- [x] T052 [US1] Make `YamlSupport.definitionToStruct` give the layout's types, so that the DSL and YAML
      subjects pass T014's check. `ArbitraryObjectResolverFactory` (`:74-86`) reads each subject with the
      schema it gives, and its `FHIR_TO_SQL` (`YamlSupport.java:192-205`) maps a decimal to
      `DecimalCollection.getDecimalType()`, a Quantity to `QuantityEncoding.dataType()`, a Coding to
      `CodingSchema.codingStructType()` and NULL to `NullType`, none of which the layout rule accepts.
      A field of `FHIRDefinedType.NULL`, which a subject gives for a value that is only null, is left out
      of the generated schema, and so is absent. A decimal subject changes from `DECIMAL(38,8)` to text,
      which can change DSL and YAML results; list every expectation that changes for the owner before
      changing it (FR-007; owner approval).
- [x] T014 [US1] Check every defined schema by the layout rule in `DefinedSchemaLogic.observedShape`
      (`io/src/main/java/au/csiro/pathling/io/DefinedSchemaLogic.java`), which every defined read and
      `DefinedSchemaReads.layoutSchema` reach (FR-007; #2881's FR-006b and T015).
- [x] T015 [US1] Check every stored schema where its type's dataset is built, after `LayoutDetector.check`
      where layout detection is on and whatever a schema set says, before any projection: in
      `FileSource.load` (`FileSource.java:374-382`) only where `ParquetSource` and `DeltaSource` opt in,
      through a hook or a flag, because `load` also serves `NdjsonSource` and `BundlesSource`, whose
      columns are raw text; in `CatalogSource.read`; and in `DatasetSource.dataset`
      (`library-api/…/source/`), which the server's `SnapshotDeltaSource` and `DynamicDeltaSource` also
      reach. Not in `DatasetSource.read`, which NDJSON reads inherit (FR-003, FR-007; #2881's T024 and
      T025). With layout detection off, legacy-layout data fails with the generic message (R30).
- [x] T054 [US1] Remove the decoding from other stored types in `DecimalNumericKind.read`
      (`fhir-schema/…/schema/annotation/kinds/DecimalNumericKind.java:76`), which the stored check makes
      dead once a `__numeric` of another type is refused, and remove the test that pins it,
      `DecimalCollectionTest.anAnnotationStoredAtAnotherTypeIsDecodedToSystemDecimal`
      (`fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/DecimalCollectionTest.java:277`)
      (FR-007, R35; the removal of the test is approved by the owner).
- [x] T055 [US1] Make every `SchemaCheck` call that T012 to T015 add take a `ResourceDefinition` obtained
      through `StorableResourceType.require`, because `SchemaCheck` itself accepts any definition,
      `Bundle` included. Test that each reader and source refuses `Bundle` with the check wired in (PR
      #3069 review).
- [x] T016 [US1] Run every suite, and confirm that no conformant schema fails (SC-001). Change the reason
      of the rule "Non-conformant input fixture: answer is not an array" to the schema check in
      `fhirpath/src/test/resources/fhirpath-js/config.yaml`, and the comments on
      `NON_CONFORMANT_FIXTURES` in `fhirpath/…/test/AnnotationFreeSuiteTest.java` and on `RESOURCE_FILES`
      in `library-api/src/test/java/au/csiro/pathling/library/FhirPathToColumnTest.java` (FR-019; owner
      approval).

**Checkpoint**: US1 complete; #2881 can be released with it.

---

## Phase 4: User Story 5 - Invalid values are elements that convert to empty (P1)

**Goal**: FR-011, FR-012, FR-015 to FR-017, SC-004. **PR 2.**

### Tests ⚠️ write first, confirm failing

- [x] T017 [P] [US5] Test that `compute`, `start` and `end` give null for `2020-02-30`, `garbage`, `""`
      and `2020-01-01T25:00`, and never throw, in
      `fhir-schema/src/test/java/au/csiro/pathling/schema/annotation/kinds/DateRangeKindTest.java`
      (FR-011).
- [x] T018 [P] [US5] Test that both time boundary functions give null for `25:61:00` and `abc` in
      `fhirpath/…/sql/misc/TimeBoundaryTest.java` (FR-011).
- [x] T019 [P] [US5] Test that a quantity with an invalid value, or a unit UCUM does not know, gets null
      annotations and does not throw, in
      `fhir-schema/src/test/java/au/csiro/pathling/schema/annotation/kinds/QuantityCanonicalKindTest.java`
      (FR-015.4). This is a pinning test, expected to pass when first run: `UcumUnits.canonicalize`
      already catches `RuntimeException` (`UcumUnits.java:83`), so no implementation task follows it.
- [x] T020 [P] [US5] Test that ingest stores an invalid date or decimal as received with null annotations,
      in `io/…/io/NonConformantIngestTest.java` (US3 scenario 3, FR-016).
- [x] T021 [P] [US5] Test US5 scenarios 1 to 5 and 8, and a valid decimal beyond `DECIMAL(38,8)` that
      exists and is empty on conversion (R29), over T004's tables, each with and without
      annotations giving identical answers, in `fhirpath/…/test/NonConformantQueryTest.java`. Cover every
      conversion over an invalid value, not only the identity one: `toDateTime()` and
      `convertsToDateTime()` of an invalid date, `toInteger()` and `toQuantity()` of an invalid decimal,
      and the rest of the `toX()` family. Assert also the answer a stored annotation that is null beside a
      valid date, or that disagrees with it, implies (FR-012, FR-015, FR-016, SC-004; owner approval).
- [x] T022 [US5] _(Its deduplication expectations change in T056.)_ Test `distinct()`, `isDistinct()` and `union` (invalid values keyed by stored text, and
      null values backed by metadata by one key: `distinct().count()` of the stored values
      `2020-13-45`, `2020-13-45`, `abc`, null, null and `2020-01-01` is 4 where both nulls carry
      extensions and metadata is stored, and 3 without the metadata), `intersect` and `exclude` (an
      invalid value or a null value backed by metadata matches nothing), `in` and `contains` by side (on
      the item side the result is empty, `birthDate.toString() in ('a' | 'b')`; on the collection side it
      matches nothing, so `'2020-02-30' in birthDate.toString()` is false), `~` (an invalid value is
      equivalent to `{}`), over invalid dates, timed
      and untimed, and invalid decimals, and `is`, `as` and `ofType`, in
      `fhirpath/…/test/NonConformantQueryTest.java` (FR-015.2, FR-015.3; owner approval).
      Done without `intersect`, `exclude` and `~`, which Pathling does not implement; their rule applies
      when they are implemented, and is not pinned until then.
- [x] T023 [P] [US5] Test that a `birthdate` search over an invalid value does not match and succeeds, in
      `fhirpath/…/search/NonConformantSearchTest.java` (US5 scenario 7). The test searches a valid value,
      `birthdate=2020`, over stored invalid ones, because an invalid search value is rejected when the
      query is built.
- [x] T024 [P] [US5] Test US5 scenario 6 for dates, times and decimals, with no `sqlType`, with a `DATE`
      or numeric `sqlType`, and selecting `toString()`, in `fhirpath/…/projection/ProjectedColumnTest.java`.
      An invalid value gives NULL in a singular column and is left out of a `collection: true` one, so the
      decimals `1.5` and `abc` give `["1.5"]`, and the dates `["2020-01-01", "2020-02-30"]` give
      `["2020-01-01"]`, not `["2020-01-01", null]`. A valid decimal beyond `DECIMAL(38,8)` is treated as an
      invalid one: NULL in a singular column, and left out of a `collection: true` one (R29). A valid
      stored decimal the System decimal holds gives its stored text, so a directly written `1.50` gives
      `1.50` while `toString()` gives `1.5`, and a constant `123.450` still gives `123.45`. A valid date
      gives the same text from the column and from `toString()` (FR-017, FR-017a, R28, R29; owner approval
      for every changed expectation, SQL on FHIR compliance included).
- T025 (removed). FR-016a is dropped (R21, owner, 2026-12-03): two choice columns side by side are read as
  today and documented as a divergence (FR-022).

### Implementation

- [x] T026 [US5] Make `compute`, `start` and `end` give null on text that does not parse, and remove the
      `…OrNull` variants, moving their callers (`SystemDateTime.tryFromText`, `ValidationLogic`) to the
      merged methods, in
      `fhir-schema/src/main/java/au/csiro/pathling/schema/annotation/kinds/DateRangeKind.java` (FR-011).
- [x] T027 [P] [US5] Return null on invalid input in
      `fhirpath/src/main/java/au/csiro/pathling/sql/misc/LowBoundaryForTime.java` and
      `HighBoundaryForTime.java` (FR-011). A leap second, such as `23:59:60`, is valid input, taken as the
      second before it in `fhirpath/…/fhirpath/FhirPathTime.java` (R37; owner approval for the changed
      `FhirPathTimeTest` expectation).
- [x] T028 [US5] Stop removing decimals that do not decode: drop `StoredDecimal.decodable` and its uses in
      `DefaultRepresentation.storedValues` and `traverseStored`, in
      `fhirpath/src/main/java/au/csiro/pathling/fhirpath/column/DefaultRepresentation.java` and
      `StoredDecimal.java`. Remove with it the code that only served the removal: the decimal-only branch
      of `traverseStored` (`DefaultRepresentation.java:214-230`), the null-item filter in
      `DecimalCollection.toEngineForm` (`:221-240`), and the passage of `StoredDecimal`'s class comment
      that describes it. A decimal beyond `DECIMAL(38,8)` becomes an element too (FR-012, R29).
- [x] T029 [US5] Give empty for `toString()` of an invalid date, dateTime, time or decimal, the rendered
      number for a valid stored decimal, `1.50` giving `1.5` (`DecimalCollection.asStringPath`, R25), and
      empty for every `toX()` of an invalid value, with `convertsToX()` false. This covers the
      conversions to other types as well as the identity one: `ConversionLogic.isStoredNumber`
      (`ConversionLogic.java:240-243`) short-circuits stored decimals and stored Quantities to their text,
      and `ValidationLogic`'s "DATE: Always convertible" to a dateTime (`ValidationLogic.java:290`) becomes
      a validity check. The date output shares `asStringPath` and `getOutputColumn`
      (`DateTimeCollection.java:163-184`, `DateCollection.java:130-149`), so the column of an invalid date
      becomes empty with `toString()`, which R28 intends. Their `getOutputColumn`,
      `withoutPrimitiveMetadata().getColumn().transform(SystemDateTime::text)` (`DateCollection.java:140`,
      `DateTimeCollection.java:174`), leaves out only items with no value that metadata backs, and
      `ProjectedColumn.java:79` passes array output on unfiltered, so an invalid item would reach a
      `collection: true` column as a null. Filter invalid dates, dateTimes and times out of array output,
      as T031 does for decimals (FR-017a). `TimeCollection` has no output of its own and gives its stored
      text today, so it gains one. Files:
      `fhirpath/src/main/java/au/csiro/pathling/fhirpath/function/provider/ConversionLogic.java`,
      `ValidationLogic.java`, and `DecimalCollection.java`, `DateCollection.java`,
      `DateTimeCollection.java` and `TimeCollection.java` in `fhirpath/…/fhirpath/collection/`
      (FR-015.1).
- [x] T030 [US5] _(Superseded by T056.)_ Key an invalid value by its stored text in deduplication (R26): a timed date whose bounds
      are null falls back to its text in `TemporalComparator.dateKey` (an untimed date is keyed by text
      already), and a decimal whose number is null falls back to its text in
      `StoredDecimalComparator.deduplicationKey`, each kept apart from a valid value's key, in
      `fhirpath/…/fhirpath/comparison/TemporalComparator.java` and
      `fhirpath/…/fhirpath/comparison/StoredDecimalComparator.java` (FR-015.3).
- [x] T031 [US5] Output the stored text of every valid stored decimal the System decimal holds, and
      leave out an invalid one or one beyond `DECIMAL(38,8)`, which has no System value, singular and in
      array output, in `DecimalCollection.toExternalValue` (`DecimalCollection.java:312`), the SQL on FHIR
      output (FR-017, FR-017a, R28, R29). Only `toExternalValue` changes. `getOutputColumn`
      (`DecimalCollection.java:327`) keeps the number, because search (`SearchColumnBuilder.java:232`) and
      `evaluateFhirPath` and Python's `evaluate_fhirpath` (`SingleInstanceEvaluator.java:321`) read it, and
      `toString()` keeps the rendered number (R25). The output reaches `CollectionAssert.toExternalResult`,
      so every DSL test over a stored decimal. List the expectations this changes for the owner before
      changing them.
- T032 (removed). FR-016a is dropped (R21, owner, 2026-12-03), so there is no guard on choice elements.
- [x] T033 [US5] Run every suite and update the expectations that pinned the stored text of `toString()`
      or the removal of invalid and out-of-range decimals, or SQL on FHIR decimal output. List the
      expected changes for the owner first, starting with
      `PrimitiveMetadataTest.aRepeatingDateTimeOrDecimalWithoutAValue`
      (`fhirpath/src/test/java/au/csiro/pathling/fhirpath/collection/PrimitiveMetadataTest.java:372`)
      (owner approval).

**Checkpoint**: no parse in the engine throws on stored text, and SC-004 holds.

---

## Phase 5: User Stories 3 and 4 - Values, and null positions (P1)

**Goal**: FR-008 to FR-010a, FR-013, FR-014, FR-018, SC-003, SC-005. **PR 3.** Every test of US4 runs with
primitive metadata stored and not stored (R31).

### Tests ⚠️ write first, confirm failing

- [x] T034 [US3] Test US3 scenarios 1, 2 and 4 to 8 over `nonconformant/values/` and
      `nonconformant/parity/` in `io/…/io/NonConformantIngestTest.java`, including XML integers `" 2"`
      and `"+2"`, decimals `" 1.5"`, `"+1"` and `"1."`, and `{}` stored as a structure, with a Logback
      `ListAppender` showing that nothing is logged about the content. Write the stored corpus back to
      JSON and XML under both ANSI settings, and test that no write fails. Test US3 scenario 9: stored
      decimals with the text `1.50`, `1e400`, `+1`, ` 1.5`, `1.`, `007`, `+.5`, `+-1`, `1d` and `abc` are
      written to JSON, as whole resources and as elements, as `1.50`, `1e400`, `1`, `1.5`, `1`, `7` and
      `0.5`, the last three left out with their ids and extensions kept (FR-008 to FR-010a, FR-018,
      SC-005, R39).
- [x] T035 [US3] Test that a fixed set of expressions (existence, counting, comparison, arithmetic,
      conversion, search and a view) succeeds over every stored corpus table, in
      `fhirpath/…/test/NonConformantQueryTest.java` (FR-009, SC-003).
- [x] T036 [US4] Test US4 scenarios 1 to 4 and 6 over ingested and directly written data, in
      `fhirpath/…/test/NonConformantQueryTest.java`, each with primitive metadata stored and not stored.
      Ingested data is built with `PofDatasets.fromJson`
      (`fhirpath/src/test/java/au/csiro/pathling/test/layout/PofDatasets.java`), which ingests with
      `storePrimitiveMetadata` on today and needs a variant with it off. The engine needs no switch: it
      always reads primitive metadata where the stored data carries it
      (`SingleResourceEvaluatorBuilder.build`, decision 154). Directly written data comes from
      T004's writer, with and without the `_given` columns:
      for `given: ["Ann", null, "Peter"]`, `given.count()` is 2 and `given[1]` is `"Peter"` either way;
      for `given: [null, "Bob"]` beside `_given: [{"extension": [...]}, null]`, `given.count()` is 2,
      `given[1]` is `"Bob"`, `given[0].exists()` is true, `given[0].extension.count()` is 1 and
      `given[0] = 'x'` is empty with metadata stored, and `given.count()` is 1 and `given[0]` is `"Bob"`
      without it. Cover primitive and complex arrays at the top level, under a singular parent and under a
      repeating parent (`name`, `maritalStatus.coding`, `contact.telecom`, `name.given`, `meta.profile`),
      extensions with a null item, and a choice over a repeating parent where one parent holds none of the
      selected types (`extension.value.ofType(System.String).count()` over one string and one boolean
      extension is 1) (FR-013; owner approval).
- [x] T037 [P] [US4] Test US4 scenario 7, and `forEachOrNull` and `repeat` over the same arrays, in
      `fhirpath/…/projection/NullPositionViewTest.java`: a dropped null gives no row, and a null value
      backed by stored metadata gives a row with a null value column and its id: `forEach: "name.given"`
      with columns `id`, `$this` and `%rowIndex` over `given: [null, "Bob"]` and
      `_given: [{"id": "g0", "extension": [...]}, {"id": "g1"}]` gives `("g0", NULL, 0)` and
      `("g1", "Bob", 1)`, while a `collection: true` column over `name.given` gives `["Bob"]` and a column
      over `name.given.count()` gives 2, all as today. With metadata not stored, the same `forEach` gives
      one row, `(NULL, "Bob", 0)`. The data is built as in T036 (FR-013, FR-017a; owner approval).
- [x] T038 [US4] Test that ingest stores null positions of primitive and complex arrays as received,
      for the engine to drop, US4 scenario 5, and US1 scenario 6 (an item with no value and its extension
      with metadata stored, absent without), in `io/…/io/NonConformantIngestTest.java` and
      `io/…/io/AnnotatorTest.java` (FR-013, FR-014).

### Design

- T039 (removed). The design is settled by R31. `design/null-positions.md` is kept only as the record of the
  options that were not adopted.

### Implementation

- [x] T040 [US3] Replace any plain cast that T034 or T035 shows can fail with its safe form, at ingest and
      when writing, in `io/…/io/PrimitiveConverters.java` (the decimal's egress `cast(DataTypes.DoubleType)`
      at `:54` among them), `XmlIngestShape.java`, `ResourceTransformer.java`, `FhirJsonWriter.java`,
      `FhirXmlWriter.java` and `XmlEgressShape.java` (FR-010). Write a stored decimal to JSON by the rule
      of FR-010a, for whole resources and elements alike (R34, amended by R39): a JSON number exactly as
      stored is written as stored (`1.50`); other text the safe decimal cast reads is written as the
      number it reads without trailing zeros (`+1` as `1`, ` 1.5` as `1.5`); any other text is left out,
      with its id and extensions kept. Today a whole resource is written through the converter's egress
      (`ResourceTransformer.java:822-825`, `forElement` false at `:356`), a plain
      `cast(DataTypes.DoubleType)`, and only element writing marks the text; the `MARKED_DECIMAL` pattern
      (`ResourceTransformer.java:100`), `-?[0-9][0-9.eE+-]*`, misses `+1`, ` 1.5` and `abc`, leaving the
      `{"$decimal$": "…"}` marker in the output.
- [x] T041 [US4] Pair over the longer of the values and the groups in `Annotator.repeatingGroup`
      (`io/…/io/Annotator.java`) (FR-014). Ingest does not pad the stored value array beside longer
      groups: the engine already pairs over the longer of the two, `arrays_zip` padding the values with
      nulls (`encoders/src/main/scala/au/csiro/pathling/sql/ResolveOrNone.scala:41` and `:88`).
- [x] T042 [US4] Make dropping consistent at every level (R31). In `DefaultRepresentation.traverse`
      (`fhirpath/…/fhirpath/column/DefaultRepresentation.java:162`) and
      `ColumnRepresentation.traverseExtension` (`ColumnRepresentation.java:261`), remove the null
      items of a repeating child after flattening as well as the null per-parent arrays before it, so
      that a complex null position under a repeating parent (`contact.telecom`) is dropped as it is under
      a singular parent and at the top level (`ResourceRepresentation.java:227` and `:292`, unchanged).
      This covers primitives read without their metadata as well as complex fields, since every field but
      a decimal or a date reaches `:162`. Remove the `keepAbsent` path of
      `DefaultRepresentation.traverseStored` and `storedValues` (`DefaultRepresentation.java:212`), the
      only place `keepAbsent` is true, which keeps decimals and dates read without their metadata as null
      items under a repeating parent (`:152-153` send them there). `ResourceRepresentation.traverseStored`
      (`ResourceRepresentation.java:241-255`) calls `storedValues` with `keepAbsent` false and relies on
      its `isElement` filter, so make it drop the nulls itself before T043 removes the filter. List the
      expectations that counted null items under a repeating parent for the owner, then update them
      (FR-013; owner approval).
- [x] T043 [US4] Remove the null that `ColumnRepresentation.traverseChoice`
      (`ColumnRepresentation.java:852-864`) gives for a parent holding none of the selected types, so
      that it is not counted as an item, confirmed first by T036's choice case. Keep a primitive whose
      value is null and whose stored metadata holds an id or extensions as an item with no value, at every
      level. The pairing is `StoredPrimitive.paired` (`fhirpath/…/fhirpath/column/StoredPrimitive.java`),
      which calls `ColumnFunctions.resolveOrNone` (`encoders/…/encoders/ColumnFunctions.java`, the
      expression `ResolveOrNone.scala`); it feeds the repeating branch of
      `DefaultRepresentation.storedValues` and its singular `isElement` branch
      (`DefaultRepresentation.java:328-329`) alike. There, pair a position with a null value, a null id
      and a null or empty extension array as a null, so that the rule T042 makes consistent drops it, and
      remove the `isElement` filter that does this today, in both branches and at every caller of
      `storedValues`, `ResourceRepresentation.traverseStored` included, so that top-level repeating dates
      and decimals do not regain their null positions. Test
      that `_given: [{"extension": []}, null]` with `given: [null, "Bob"]` gives `count()` 1, and an
      extension-backed null gives 2 (FR-013, R31). `UnnestingSelection` and `RepeatSelection` need no
      change.

- [x] T056 [US5] Deduplicate by equality (R26, FR-015.3; owner, 2026-12-08): remove the stored-text
      fallback from `TemporalComparator.dateKey` and `StoredDecimalComparator.deduplicationKey`, and the
      shared key of null values backed by metadata, so that a deduplication key is used only where it
      agrees with `=`, and an item that compares as empty is never a duplicate. Change the expectations
      T022 set: `distinct().count()` of the stored values `2020-13-45`, `2020-13-45`, `abc`, null, null and
      `2020-01-01` is 6 with metadata stored and 4 without, and `[abc, abc]` gives `distinct().count()` 2
      and `isDistinct()` true, over unannotated and annotated data (owner approval given). Supersedes T030.
      Closes #3087 as intended behaviour.

**Checkpoint**: US3 and US4 complete. Null positions are dropped at every level, and a null value backed
by metadata is an item exactly where the metadata is stored.

---

## Phase 6: User Story 2 - Conformant data, and the behaviour documented (P1)

**Goal**: FR-001, FR-002, FR-020 to FR-022. **PR 4.**

- [x] T044 [US2] Test that a `dateTime` and an `instant` with a time but no timezone are stored
      unchanged and compared as today, in `fhirpath/…/test/NonConformantQueryTest.java` (US2 scenario 1,
      FR-001).
- [x] T045 [US2] Rewrite the "Conformance" section of `site/docs/libraries/io/schema.md`: the rule; the
      closed exceptions, with primitive metadata when it is not stored (FR-002); the schema check, with
      one example per case of data-model.md; selecting the FHIR columns of a table written by another
      tool (FR-006); a defined schema that is not a PoF schema refused, contrasted with the silent drop of
      content a defined schema has no field for (#2881's moved T049 lines); canonicalising to remove
      undescribed fields; decimals under a defined schema; invalid values and decimals beyond
      `DECIMAL(38,8)`, including that they count towards cardinality before a single item converts
      (FR-012), are left out where combined with a computed value (R38), and are never duplicates
      (FR-015.3); null positions, by the three rules of FR-013 with the worked examples FR-021
      lists, including that positions depend on whether the stored data carries the metadata; SQL on
      FHIR columns, which leave out invalid values and decimals beyond `DECIMAL(38,8)` (R29) and give any
      other valid stored decimal as its stored text, including the text JSON ingest stores through a
      double on every route `library-api` uses (`1.50` as `1.5`, `1e-7` as `1.0E-7`, R28); how a stored
      decimal is written to JSON, `abc` left out with its id and extensions and `+1` as `1` (FR-010a,
      R39);
      stored annotations trusted; partial output from sinks, when a read fails while it runs, a failure
      of the check writing nothing (R23); legacy-layout data with detection off; the divergences of FR-022; level 1
      failing the read; no validation (FR-021, FR-022). Update with it the pages and docstrings that
      describe the same behaviour: `site/docs/libraries/running-queries.md`, the FHIRPath documentation
      under `site/docs/fhirpath/`, the Python and R docstrings for decimal columns and `toString()`, and
      the canonicalisation entry of `CONTEXT.md` (`:118-121`), beside which the schema check is defined.
      Correct the docstring at `lib/python/pathling/context.py:897` too: a refused read raises
      `pyspark.errors.IllegalArgumentException`, not a `Py4JJavaError` wrapping one (#3075 review).
- [x] T046 [US2] Rewrite FR-063 in `specs/001-parquet-on-fhir/spec.md`, keeping FR-016's exception 3 and
      noting that the option decides whether a null value backed by metadata is an item (FR-020);
      mark `specs/001-parquet-on-fhir/issues/31-engine-trust-mode.md` as superseded by this
      specification; note the supersession of modes in
      `specs/001-parquet-on-fhir/evidence/ingress-strictness/README.md` (FR-020).
- [x] T047 [US2] Rewrite the class comments that describe ingest in `trust` or FR-063, in
      `ResourceTransformer`, `PrimitiveConverter`, `XmlIngestShape`, `FhirJsonReader`, `FhirXmlReader`,
      `ResourceScan` and `XmlDocuments` (`io/…/io/`), and in `PrimitiveMetadataTransformTest`.

---

## Phase 7: Final

- [ ] T048 Run every core suite, the YAML conformance suites and the SQL on FHIR compliance suite under
      both ANSI settings (`-Dpathling.test.ansiEnabled=false` for the second), with primitive metadata
      stored and not stored where a suite takes the option, and the Python and R suites through
      `scripts/mvn-isolated.sh` (SC-001, R1). The server is not built against this change: it depends on
      library 10.0.0, so its uses of `DatasetSource.dataset` are checked when it moves to this release.
- [ ] T049 Run the Benchmark workflow on this build and on the build before it, and record the comparison
      against SC-006 in `specs/2884-schema-check-invalid-as-empty/evidence/benchmark.md`.
- [x] T050 Run the scenarios of `specs/2884-schema-check-invalid-as-empty/quickstart.md`.

---

## Dependencies & Execution Order

- **Setup and Foundational (T001–T004, T051)**: T001 is GitHub work, outside the PRs. T002 before any
  `fhirpath` or `library-api` test that reads the corpus. T051 before the tests of PR 1a.
- **US1 (T005–T016, T052–T055)**: tests first. PR 1a holds T005, T006, T010 and T011, with T002–T004
  and T051 of the setup and foundation; PR 1b the rest of US1, after PR 1a. T010 before T011; T011
  before T012–T015. T053 with T012, T052 before T014, T054 and T055 after T015. T016 last.
- **US5 (T017–T033)**: after US1, whose corpus and fixtures it uses. T026 before T029 and T030. T028
  before T031. T033 last. T025 and T032 are removed.
- **US3 and US4 (T034–T043)**: after US5, because ingest of invalid dates throws until T026. T042
  before T043.
- **US2 (T044–T047)**: after the behaviour it documents.
- **Final (T048–T050)**: last.

Tasks on the same file run in sequence, and only the first of each group is marked [P]:
`SchemaCheckTest` (T005, T006), `NonConformantIngestTest` (T020, T034, T038), `NonConformantQueryTest`
(T021, T022, T035, T036, T044), `DefaultRepresentation` (T028, T042, T043), `ColumnRepresentation`
(T042, T043) and `ResourceRepresentation` (T042, T043).

## Requirement traceability

| Requirement | Tasks                                   |
| ----------- | --------------------------------------- |
| FR-001      | T016, T044, T048                        |
| FR-002      | T045                                    |
| FR-003      | T005, T007, T009, T011–T015             |
| FR-004      | T006, T007, T011, T012                  |
| FR-005      | T007, T011, T013                        |
| FR-006      | T005–T009, T011, T045                   |
| FR-007      | T005, T008–T011, T014, T015, T052, T054 |
| FR-008      | T034, T045                              |
| FR-009      | T034, T035                              |
| FR-010      | T034, T040, T051                        |
| FR-010a     | T034, T040, T045                        |
| FR-011      | T017, T018, T026, T027                  |
| FR-012      | T020, T021, T028                        |
| FR-013      | T036–T038, T042, T043                   |
| FR-014      | T038, T041                              |
| FR-015      | T019, T021–T023, T026, T029, T030       |
| FR-016      | T004, T020, T021                        |
| FR-017      | T024, T031, T033, T045                  |
| FR-017a     | T024, T029, T031, T037                  |
| FR-018      | T034                                    |
| FR-019      | T003, T004, T016, T053                  |
| FR-020      | T046                                    |
| FR-021      | T045                                    |
| FR-022      | T045                                    |

## Implementation Strategy

The MVP is PR 1, in two parts: PR 1a, the corpus and `SchemaCheck` tested from schemas alone, and PR 1b,
the check in every reader and source, which #2881's release needs. PR 2 removes the two
behaviours that most mislead today, the error on an invalid date and the silent loss of an invalid
decimal. PR 3 pins values and makes null positions dropped by one rule at every level, and PR 4 documents
the result and measures it.
