# Terminology in SQL

How a SQLQuery or SQLView depends on a `ValueSet` or `ConceptMap`, and how a runner exposes it to the SQL as a relation (a table with fixed columns) joined like any other table. Source: [Terminology in SQL](https://build.fhir.org/ig/HL7/sql-on-fhir/en/terminology-in-sql.html) (CI build 3.1.0-draft; not in the published 3.0.0-ballot).

Out of scope: how membership is computed or where a map comes from (terminology server, local store, cached expansion, package), `ValueSet.compose` evaluation, ECL/VCL, post-coordination. The ViewDefinition FHIRPath subset is unchanged; this is the SQL layer only.

## Contents

- [Declaring a dependency](#declaring-a-dependency)
- [Value set relation](#value-set-relation)
- [Membership queries](#membership-queries)
- [Concept map relation](#concept-map-relation)
- [Translation queries](#translation-queries)
- [One resolution per job](#one-resolution-per-job)
- [Supplying an artifact inline](#supplying-an-artifact-inline)
- [Errors](#errors)

## Declaring a dependency

Same mechanism as a view dependency: a `relatedArtifact` with `type = "depends-on"`, the artifact's canonical URL in `resource`, the SQL identifier in `label` (same `sql-name` rules as any label). The SQL SHALL refer to it by `label` only - never a canonical URL or a terminology server address. `@relatedDependency` annotations declare terminology dependencies the same way.

```json
"relatedArtifact": [
  { "type": "depends-on", "resource": "https://example.org/ViewDefinition/conditions", "label": "conditions" },
  { "type": "depends-on", "resource": "http://example.org/ValueSet/cardiovascular-disease|2026", "label": "cvd_codes" },
  { "type": "depends-on", "resource": "http://example.org/ConceptMap/sct-to-icd10|2026", "label": "sct_to_icd10" }
]
```

Authors SHOULD pin the version (`|version`): an unpinned value set's membership or map's mappings change on republication, so two runs of the same query can differ for unrecorded reasons.

## Value set relation

Named by `label`; one row per member:

| Column     | SQL type            | Nullable | Content                                                                           |
| ---------- | ------------------- | -------- | --------------------------------------------------------------------------------- |
| `system`   | `CHARACTER VARYING` | No       | Code system canonical URL                                                         |
| `version`  | `CHARACTER VARYING` | Yes      | Code system version used to determine membership                                 |
| `code`     | `CHARACTER VARYING` | No       | Member code                                                                       |
| `display`  | `CHARACTER VARYING` | Yes      | Informative only                                                                  |
| `inactive` | `BOOLEAN`           | Yes      | `true` if inactive in that code system version; **null (not false) for active codes** |

Rules:

- At least these five columns; runners MAY add more, authors SHOULD NOT rely on others.
- Unique on (`system`, `version`, `code`), two null versions counting as equal. The same code can therefore appear under two versions of one code system.
- Empty value set → empty relation, not an error.
- From a `ValueSet.expansion`: one row per distinct (`system`, `version`, `code`) among `contains` entries **at any depth** whose `abstract` is not `true`. Abstract entries are navigational and contribute no row; a code listed under two parents is one member.
- Inactive codes in the expansion are members. To exclude them, admit null: `inactive IS NULL OR inactive = FALSE`.
- The value set's own version (`|2026`) is independent of the code system versions in `version`.

## Membership queries

Assume a `conditions` view with `patient_id`, `system`, `version`, `code`.

Semi-join (preferred - SHOULD be used when only testing membership; never multiplies rows):

```sql
SELECT conditions.patient_id, conditions.code
FROM conditions
WHERE EXISTS (
  SELECT 1 FROM cvd_codes
  WHERE cvd_codes.system = conditions.system
    AND cvd_codes.code = conditions.code
)
```

Exclusion: the same with `NOT EXISTS`.

A plain `JOIN` on (`system`, `code`) returns a source row twice when the relation lists the code under two code system versions, and `DISTINCT` does not fix an already-inflated `COUNT(*)`. Join on all three columns only when the source data is versioned throughout - a null `version` on either side drops the row. `Coding.version` is rarely populated, so most views are unversioned.

A `JOIN` is needed to carry `display` into the output; it is subject to the same multiplication.

Source rows with null `system` or `code` match nothing - no special handling needed. The relation can also be inspected (`SELECT system, COUNT(*) FROM cvd_codes GROUP BY system`), intersected or subtracted with ordinary joins.

## Concept map relation

Named by `label`; one row per mapping assertion:

| Column           | Nullable | Content                                                                 |
| ---------------- | -------- | ----------------------------------------------------------------------- |
| `source_system`  | No       | `group.source`, without any `\|version` suffix                          |
| `source_version` | Yes      | The `\|version` suffix of `group.source`                                |
| `source_code`    | No       | `element.code`                                                          |
| `source_display` | Yes      | `element.display`                                                       |
| `target_system`  | Yes      | `group.target`, without suffix                                          |
| `target_version` | Yes      | The `\|version` suffix of `group.target`                                 |
| `target_code`    | Yes      | `target.code`; null on a `noMap` row                                    |
| `target_display` | Yes      | `target.display`; null on a `noMap` row                                 |
| `relationship`   | Yes      | [ConceptMapRelationship](https://hl7.org/fhir/valueset-concept-map-relationship.html) code; null on a `noMap` row |

All columns SHOULD be `CHARACTER VARYING`. At least these nine; extra columns (e.g. `comment`) MAY be added but SHOULD NOT be relied on.

Rules:

- One row per `group.element.target`, plus one row per `group.element` with `noMap = true`. A `noMap` row keeps `target_system` (the assertion is scoped to that system), so test it with `target_code IS NULL`, not `target_system IS NULL`.
- No duplicate rows across all seven identifying columns (nulls equal). A source code may still have several rows (several targets, several target systems, several source versions).
- Empty map → empty relation, not an error.
- `group.unmapped` SHALL NOT produce rows; the relation holds explicit mappings only (unlike `$translate`). Write pass-through yourself: `COALESCE(sct_to_icd10.target_code, conditions.code)`.
- The runner SHALL fail the request before running any SQL if the map has content no flat row can represent: a `group` without `source`; `valueSet` on an `element` or `target`; a `target` with `dependsOn` or `product`.

## Translation queries

`LEFT JOIN` keeps untranslated source rows:

```sql
SELECT conditions.patient_id,
       conditions.code,
       sct_to_icd10.target_code,
       sct_to_icd10.relationship
FROM conditions
LEFT JOIN sct_to_icd10
  ON sct_to_icd10.source_system = conditions.system
 AND sct_to_icd10.source_code = conditions.code
 AND (sct_to_icd10.relationship IS NULL
      OR sct_to_icd10.relationship <> 'not-related-to')
```

- Authors SHOULD exclude `not-related-to` rows: they carry a target code that is explicitly **not** a translation.
- Put that exclusion in `ON`, not `WHERE` (which would drop the rows the `LEFT JOIN` keeps), and admit null so `noMap` rows survive.

Reading the result:

| Case                       | `target_code` | `sct_to_icd10.source_code` |
| -------------------------- | ------------- | -------------------------- |
| Translated                 | populated     | populated                  |
| Map says no mapping (`noMap`) | null       | populated                  |
| Map is silent about the code | null        | null                       |

Narrowing multiple matches: `target_system = ...` selects a group's target system; `relationship = 'equivalent'` keeps only exact translations. Otherwise accept one output row per mapping. `source_version` joins like the value set `version`, with the same null caveat.

Reverse translation: join on `target_system`/`target_code` and select `source_code` - no second map needed, but it multiplies rows more readily (many-to-one maps).

Translate then test membership:

```sql
SELECT conditions.patient_id, sct_to_icd10.target_code
FROM conditions
JOIN sct_to_icd10
  ON sct_to_icd10.source_system = conditions.system
 AND sct_to_icd10.source_code = conditions.code
 AND sct_to_icd10.relationship = 'equivalent'
WHERE EXISTS (
  SELECT 1 FROM cvd_codes
  WHERE cvd_codes.system = sct_to_icd10.target_system
    AND cvd_codes.code = sct_to_icd10.target_code
)
```

## One resolution per job

A job is one `$sql-run` call or one `$sql-export` job across all subjects. Every value set and concept map dependency SHALL be resolved to a single content (membership or mappings) **before any SQL executes**, and every reference within the job SHALL see that same content - the terminology counterpart of the data snapshot. The context matching algorithm already resolves each canonical URL once per job (see [operations.md](operations.md#shared-supporting-artifacts-context)).

If it cannot resolve (unknown URL, ambiguous version, membership not determinable, unrepresentable map content), the runner SHALL fail the request rather than run with partial or empty content - an unresolved value set fails the request, it does not return zero patients.

For reproducibility a runner SHOULD record, per value set dependency: the ValueSet URL and version, code system and nested value set versions, expansion parameters affecting membership, the terminology source, and an expansion identifier if any (`expansion.identifier`, `expansion.timestamp`, `expansion.parameter` carry this). Per concept map dependency: URL, version and source. How this is exposed is implementation-defined.

## Supplying an artifact inline

The `context` parameter of `$sql-run` and `$sql-export` accepts a `ValueSet` or `ConceptMap` alongside ViewDefinitions and SQLViews, matched by `url` (and `version` where pinned). Both are leaves of the dependency graph.

- A supplied ValueSet with an `expansion`: the runner SHALL use that expansion rather than expanding itself.
- An incomplete expansion (has `offset`, or `total` exceeds the `contains` entries at all depths) SHALL be rejected as undeterminable membership.
- A supplied ValueSet with only `compose` is expanded by the runner if it can; otherwise the request fails.
- A supplied ConceptMap is used as is; the unrepresentable-content rule applies.

Example `context` entry (abstract grouping entry contributes no row; two members):

```json
{
  "name": "context",
  "resource": {
    "resourceType": "ValueSet",
    "url": "http://example.org/ValueSet/cardiovascular-disease",
    "version": "2026",
    "status": "active",
    "expansion": {
      "identifier": "urn:uuid:635ad7e4-4f98-48ef-a3c2-1e3af6cc03ec",
      "timestamp": "2026-09-16T00:00:00Z",
      "total": 3,
      "contains": [
        {
          "abstract": true,
          "display": "Ischaemic heart disease",
          "contains": [
            { "system": "http://snomed.info/sct", "code": "22298006", "display": "Myocardial infarction" },
            { "system": "http://hl7.org/fhir/sid/icd-10", "version": "2019", "code": "I21", "display": "Acute myocardial infarction" }
          ]
        }
      ]
    }
  }
}
```

## Errors

| Status | Condition                                                                                                   |
| ------ | ----------------------------------------------------------------------------------------------------------- |
| 404    | Value set or concept map canonical URL resolves to nothing, or not to a single version                     |
| 422    | ValueSet resolves but membership cannot be determined (unexpandable `compose`, incomplete expansion)        |
| 422    | ConceptMap resolves but has content the relation cannot represent (`dependsOn`, `product`, `valueSet`, sourceless group) |
| 400    | A `context` ValueSet/ConceptMap matching no dependency (same as any unmatched entry)                       |

On `$sql-export` all of these are kick-off rejections, made before the job is accepted.

IG examples: [Cardiovascular Disease Patients](https://build.fhir.org/ig/HL7/sql-on-fhir/en/Library-CardiovascularDiseasePatientsQuery.html) (value set semi-join) and [Conditions Translated to ICD-10](https://build.fhir.org/ig/HL7/sql-on-fhir/en/Library-ConditionsToIcd10Query.html) (concept map `LEFT JOIN`).
