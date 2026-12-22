---
name: sql-on-fhir
description: Implement SQL on FHIR (STU 3; 3.0.0-ballot and the 3.1.0-draft CI build) to create portable tabular projections of FHIR data. Use when authoring ViewDefinitions, flattening or unnesting FHIR into tables, writing FHIRPath columns, filtering with where, unioning with unionAll, recursing with repeat, joining via getResourceKey/getReferenceKey, packaging shareable SQL with SQLQuery/SQLView Libraries, testing value set membership or translating codes with ConceptMaps in SQL, or executing via the HTTP API with $sql-run or $sql-export. Trigger keywords include ViewDefinition, SQL on FHIR, flatten FHIR, tabular FHIR, FHIR analytics, FHIRPath columns, unnest FHIR, SQLQuery, SQLView, $sql-run, $sql-export, subjectCanonical, rowIndex, ansi/type, value set in SQL, ConceptMap in SQL, terminology in SQL.
---

# SQL on FHIR

SQL on FHIR defines portable, tabular projections of FHIR resources using a FHIRPath subset. It turns hierarchical FHIR data into flat tables that work with standard SQL and analytic tools (Spark, Athena, DuckDB, data warehouses).

Published version: **3.0.0-ballot (STU 3 ballot)**, by HL7 under canonical base `http://hl7.org/fhir/uv/sql-on-fhir` with package id `hl7.fhir.uv.sql-on-fhir`. The CI build (`https://build.fhir.org/ig/HL7/sql-on-fhir/en/`) is **3.1.0-draft**; its one substantive addition over the ballot is [Terminology in SQL](references/terminology.md) (ValueSet and ConceptMap dependencies). Version 2.0.0 remains published at `https://sql-on-fhir.org/ig/2.0.0` under the old canonical base and package id (`org.sql-on-fhir.ig`); the two install side by side. Migration notes: [references/view-definition-structure.md](references/view-definition-structure.md#migrating-from-200).

The specification has three complementary components:

1. **ViewDefinition** - a portable format that projects one FHIR resource type into a table using FHIRPath. This is the core of the spec and the focus of most work.
2. **SQLQuery / SQLView** - FHIR `Library` profiles that package shareable, parameterised SQL over the tables produced by ViewDefinitions. Use these to join and aggregate across views, and (3.1.0-draft) to test value set membership or translate codes through ValueSet and ConceptMap dependencies exposed as relations. See [references/sql-query.md](references/sql-query.md) and [references/terminology.md](references/terminology.md).
3. **HTTP API** - two system-level FHIR operations, `$sql-run` (synchronous) and `$sql-export` (asynchronous bulk), each taking any of the three artifact kinds as its subject. See [references/operations.md](references/operations.md).

> Naming note: the ballot defines exactly two operations, `$sql-run` and `$sql-export`. The four operation names that appeared in earlier continuous builds (`$viewdefinition-run`, `$viewdefinition-export`, `$sqlquery-run`, `$sqlquery-export`) were consolidated before ballot and never published - do not use them.

## Core concepts

A **ViewDefinition** projects exactly one FHIR resource type into rows and columns. In 3.0.0 it is a FHIR R6 **additional resource** (canonical `http://hl7.org/fhir/StructureDefinition/ViewDefinition`), so instances use the plain token `"resourceType": "ViewDefinition"`, carry standard `MetadataResource` metadata, and are searchable on servers via standard parameters (`url`, `name`, `status`, `resource`, `profile`, …). Key elements:

- `resource` (required): the FHIR resource type (Patient, Observation, …).
- `select` (required): column definitions and row-iteration logic.
- `where` (optional): row-level filtering criteria.
- `constant` (optional): reusable values referenced as `%name`.
- `profile` (optional): profiles the input resources are expected to conform to (descriptive only).
- `url`, `name`, `fhirVersion`, `status`, and the other canonical-resource metadata for portability. `identifier` is an array (0..*).

ViewDefinitions intentionally exclude cross-resource joins, sorting, aggregation, and limits. Produce flat tables, then join and aggregate in the SQL/analytics layer (optionally packaged as an SQLQuery).

Basic structure:

```json
{
  "resourceType": "ViewDefinition",
  "resource": "Patient",
  "status": "active",
  "select": [
    {
      "column": [
        { "name": "id", "path": "getResourceKey()", "type": "id" },
        { "name": "gender", "path": "gender", "type": "code" },
        { "name": "birth_date", "path": "birthDate", "type": "date" }
      ]
    }
  ]
}
```

For the complete element reference, constraints, column ordering, type inference, the processing algorithm, and 2.0.0 migration, see [references/view-definition-structure.md](references/view-definition-structure.md).

## Columns

Each `column` has:

- `name` (required): output column name. MUST match `^[A-Za-z][A-Za-z0-9_]*$` (constraint `sql-name`).
- `path` (required): a FHIRPath expression yielding the value. May reference constants as `%name`.
- `type` (optional): FHIR type as a StructureDefinition URI (relative URIs imply `http://hl7.org/fhir/StructureDefinition/`).
- `collection` (optional, default false): set true if the column may hold multiple values.
- `description` (optional): markdown explanation.
- `tag` (optional): implementation metadata; `ansi/type` overrides the default SQL type.

**Always set `type` explicitly on every column for shared views.** Type inference is optional and some runners do not implement it; absent a type, runners may treat the column as a string. A non-`collection` path that returns more than one value is an error ("Multiple values found but not expected for column"), so reduce with `first()`, `where(...)`, or `ofType(...)`.

## Row iteration

Without iteration, a `select` produces one row per resource. To unroll a collection into multiple rows, use one of `forEach`, `forEachOrNull`, or `repeat` - **at most one per `select`** (constraint `sql-expressions`; tightened in 3.0.0 so that any two of the three is an error even with identical expressions).

- `forEach`: one row per element; like an `INNER JOIN`. No rows when the collection is empty.
- `forEachOrNull`: like a `LEFT OUTER JOIN`; emits one row with null columns when the collection is empty.
- `repeat`: recursively traverses an array of paths to any depth, unioning results from every level. Essential for arbitrarily nested structures like `QuestionnaireResponse.item`.

Iteration applies to the `select`'s own columns and any nested `select`s. Parent/child selects repeat parent values for each child row; sibling selects are cross-joined.

```json
{
  "resource": "Patient",
  "select": [
    { "column": [{ "name": "id", "path": "getResourceKey()", "type": "id" }] },
    {
      "forEach": "name",
      "column": [
        { "name": "family", "path": "family", "type": "string" },
        { "name": "given", "path": "given.first()", "type": "string" }
      ]
    }
  ]
}
```

`repeat` example:

```json
{
  "resource": "QuestionnaireResponse",
  "select": [
    {
      "column": [
        { "name": "response_id", "path": "getResourceKey()", "type": "id" }
      ]
    },
    {
      "repeat": ["item", "answer.item"],
      "column": [
        { "name": "link_id", "path": "linkId", "type": "string" },
        { "name": "text", "path": "text", "type": "string" }
      ]
    }
  ]
}
```

## Combining with unionAll

`unionAll` concatenates the rows of several `select`s (like SQL `UNION ALL`, no de-duplication, no guaranteed ordering). Every branch MUST produce the same columns - same names, order, and types - or validation fails ("Union Branches Inconsistent"). A `select` may contain only one `unionAll`; nest selects when more are needed.

```json
{
  "select": [
    {
      "column": [
        { "name": "patient_id", "path": "getResourceKey()", "type": "id" }
      ]
    },
    {
      "unionAll": [
        {
          "forEach": "telecom",
          "column": [
            { "name": "system", "path": "system", "type": "code" },
            { "name": "value", "path": "value", "type": "string" }
          ]
        },
        {
          "forEach": "contact.telecom",
          "column": [
            { "name": "system", "path": "system", "type": "code" },
            { "name": "value", "path": "value", "type": "string" }
          ]
        }
      ]
    }
  ]
}
```

## Filtering with where

Each `where.path` is a FHIRPath expression that must evaluate to true for the resource to be included. Multiple `where` entries are ANDed.

```json
{
  "resource": "Observation",
  "constant": [{ "name": "bp_code", "valueCode": "85354-9" }],
  "where": [
    {
      "path": "code.coding.exists(system = 'http://loinc.org' and code = %bp_code)"
    }
  ],
  "select": [
    { "column": [{ "name": "id", "path": "getResourceKey()", "type": "id" }] }
  ]
}
```

## Joins: getResourceKey and getReferenceKey

ViewDefinitions do not join across resources; instead, emit keys so the analytics layer can join. These two functions are **required** of all runners.

- `getResourceKey()`: called at the resource root, returns an opaque primary key for the row (often the `id`).
- `getReferenceKey([Type])`: called on a `Reference`, returns the matching foreign key. Pass an expected type to get null when the reference points elsewhere - e.g. `subject.getReferenceKey(Patient)`.

Keys returned by the two functions match for the same logical resource, so `observation.patient_id` joins to `patient.id`. The key mechanism (resource `id`, primary `identifier`, or a cross-link table) is implementation-defined.

## Constants and %rowIndex

Define reusable values with `constant` (name + a `value[x]`) and reference them as `%name`. Names follow the `sql-name` pattern. See [references/view-definition-structure.md](references/view-definition-structure.md) for the full `value[x]` list.

`%rowIndex` is a built-in environment variable: the 0-based position of the current element in the iterated collection (0 at the top level). Each nesting level has its own independent index; capture a parent index in a column before entering a child iteration. `unionAll` does not create a new scope - a branch inherits `%rowIndex` from its enclosing context unless it contains its own iteration expression, which starts an independent sequence at 0. Use it to preserve FHIR ordering, disambiguate repeats, or build surrogate keys. Type `integer`.

## Column types and SQL type hints

A column's FHIR type comes from its explicit `type` or, optionally, inference from the path. How that maps to a physical SQL type follows the default FHIR-to-SQL and FHIRPath-to-SQL mappings (e.g. `integer`→`INT`, `instant`→`TIMESTAMP WITH TIME ZONE`, most others→`CHARACTER VARYING`). Override per column with a `tag` named `ansi/type` carrying an ISO/IEC 9075 SQL type:

```json
{
  "name": "birth_date",
  "path": "birthDate",
  "type": "date",
  "tag": [{ "name": "ansi/type", "value": "DATE" }]
}
```

The full mapping tables are in [references/fhirpath-subset.md](references/fhirpath-subset.md).

## FHIRPath subset

ViewDefinitions use a minimal FHIRPath subset. Runners MUST implement `getResourceKey` and `getReferenceKey`; runners targeting shared views SHOULD implement the ShareableViewDefinition subset (literals, `where`, `exists`, `empty`, `extension`, `ofType`, `first`, boolean/math/comparison operators, indexers). `join`, `lowBoundary`, and `highBoundary` are experimental. Full reference and extension-handling patterns: [references/fhirpath-subset.md](references/fhirpath-subset.md).

## Profiles for portability

- **ShareableViewDefinition** (`http://hl7.org/fhir/uv/sql-on-fhir/StructureDefinition/ShareableViewDefinition`): for distributable views. Requires `url`, `name`, `fhirVersion`, explicit column `type`s, and the FHIRPath subset above.
- **TabularViewDefinition** (`.../TabularViewDefinition`): for scalar CSV-style output. Forbids `collection: true` and non-primitive types.

## Terminology in SQL (3.1.0-draft)

A SQLQuery or SQLView can declare a `ValueSet` or `ConceptMap` as a `depends-on` `relatedArtifact`, exactly like a view. The runner resolves it once per job, before any SQL runs, and exposes it under its `label` as a relation:

- Value set: `system`, `version`, `code`, `display`, `inactive` - one row per member, unique on (`system`, `version`, `code`).
- Concept map: `source_system`, `source_version`, `source_code`, `source_display`, `target_system`, `target_version`, `target_code`, `target_display`, `relationship` - one row per mapping, plus one per `noMap` element with null `target_code`.

The SQL never names a canonical URL or terminology server. Test membership with a semi-join on `system` and `code` (`WHERE EXISTS (SELECT 1 FROM cvd_codes WHERE cvd_codes.system = c.system AND cvd_codes.code = c.code)`) rather than a `JOIN`, which duplicates rows when a code appears under two code system versions. Translate with a `LEFT JOIN` that excludes `relationship = 'not-related-to'` in the `ON` clause while admitting null. Pin dependency versions (`|2026`). An unresolvable value set or map fails the request (`404`/`422`); it never yields an empty relation. Full rules, null semantics and examples: [references/terminology.md](references/terminology.md).

## Validation

Validate generated ViewDefinitions and SQLQuery/SQLView Libraries with the `mcp__fhir-tools__validate` tool against the SQL on FHIR profiles before declaring the work complete. The 3.x package targets FHIR R6 (`6.0.0-snapshot1` in the CI build), so validation tooling must be R6-aware; 2.0.0 artifacts validate against the old package. The IG's published ViewDefinition examples carry a top-level `resourceDefinition` property (e.g. `"http://hl7.org/fhir/StructureDefinition/ViewDefinition|3.0.0-ballot"`), the R6 mechanism identifying an additional resource's definition; it is not an element of the ViewDefinition StructureDefinition, so a validator built only from that definition reports it as unknown. Key invariants to self-check first: `sql-name` on every `name`/`constant.name`/`column.name` and every Library dependency `label`; at most one of `forEach`/`forEachOrNull`/`repeat` per select; unique column names across a view; consistent columns across `unionAll` branches; `identifier` as an array.

## References

- [references/view-definition-structure.md](references/view-definition-structure.md) - complete element reference, constraints, `%rowIndex` behaviour, column ordering, type inference, contained resources, joins, the processing algorithm, search parameters, and 2.0.0 migration.
- [references/fhirpath-subset.md](references/fhirpath-subset.md) - the FHIRPath subset, required/experimental functions, extension patterns, and FHIR/FHIRPath-to-SQL type mappings.
- [references/operations.md](references/operations.md) - `$sql-run` and `$sql-export`: subject naming, parameters, the `context` mechanism for client-only dependencies, output formats, content negotiation, the async export flow and manifest, and error handling.
- [references/sql-query.md](references/sql-query.md) - SQLQuery and SQLView Library profiles, dependencies and labels, parameters, dialect variants, query composition, and SQL annotations.
- [references/terminology.md](references/terminology.md) - ValueSet and ConceptMap dependencies (3.1.0-draft): relation columns and invariants, membership and translation query patterns, one resolution per job, inline supply via `context`, and errors.
- [references/examples.md](references/examples.md) - worked ViewDefinition and SQLQuery examples for common resource types and patterns.
