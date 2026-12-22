# SQL on FHIR HTTP operations

The FHIR operations for running and exporting ViewDefinitions, SQLQuery Libraries and SQLView Libraries (v3.0.0-ballot, with 3.1.0-draft CI build additions marked), plus the behaviour shared between them.

## Contents

- [Operation overview](#operation-overview)
- [Discovery](#discovery)
- [Naming the subject](#naming-the-subject)
- [$sql-run](#sql-run)
- [$sql-export](#sql-export)
- [Shared: output formats](#shared-output-formats)
- [Shared: filtering](#shared-filtering)
- [Shared: supporting artifacts (context)](#shared-supporting-artifacts-context)
- [Run only: content negotiation and streaming](#run-only-content-negotiation-and-streaming)
- [SQL to FHIR type mapping (_format=fhir)](#sql-to-fhir-type-mapping-_formatfhir)
- [Error handling](#error-handling)

> Naming: the STU 3 ballot defines exactly two operations, `$sql-run` and `$sql-export`. Four operations that appeared in the continuous build during this cycle (`$viewdefinition-run`, `$viewdefinition-export`, `$sqlquery-run`, `$sqlquery-export`) were consolidated into these two before ballot and were never published. Version 2.0.0 defined no operations at all.

## Operation overview

Both operations are invoked at the **system level only** and act on a **subject**: a ViewDefinition, a SQLQuery Library or a SQLView Library. The subject is named by a parameter, not by the request path, so one operation serves all three artifact kinds.

| Operation     | Sync/async | Endpoint                    | Purpose                                                                                             |
| ------------- | ---------- | --------------------------- | ---------------------------------------------------------------------------------------------------- |
| `$sql-run`    | sync       | `GET/POST [base]/$sql-run`  | Evaluate one subject; streamed results. Authoring, debugging, ad-hoc queries, real-time processing. |
| `$sql-export` | async      | `POST [base]/$sql-export`   | Export one or more subjects (any mixture) as one job to files (CSV/NDJSON/Parquet) via a manifest.  |

Parameter asymmetries: `_limit` and `resource` exist on `$sql-run` only; `clientTrackingId` exists on `$sql-export` only; `_format=fhir` is run-only. `$sql-run` names one subject with flat parameters; `$sql-export` names one or more via the repeating complex `subject` parameter.

## Discovery

Servers SHALL expose a `CapabilityStatement` at `/metadata` declaring supported operations, output formats, and (via the partial-support mechanism) any parameters they do not support. Unsupported parameters and formats are rejected with `400 Bad Request` + `OperationOutcome` (`not-supported`).

## Naming the subject

Exactly one of three forms per subject; all three admit any of the three artifact kinds:

| Parameter          | Type      | Meaning                                                                                                             |
| ------------------ | --------- | -------------------------------------------------------------------------------------------------------------------- |
| `subjectCanonical` | canonical | Canonical URL, optionally `\|version` pinned (percent-encode `\|` as `%7C` on GET). Unpinned → FHIR canonical resolution. |
| `subjectReference` | Reference | Literal location: relative (`ViewDefinition/123`, `Library/bp-query`) or absolute URL. Not a canonical URL.         |
| `subjectResource`  | resource  | The artifact itself, inline (POST only). Declared as `CanonicalResource` with `targetProfile` naming the three kinds. |

Supplying none or more than one → `400`. Unresolvable canonical/reference → `404`. Resolved artifact conforming to none of ViewDefinition/SQLQuery/SQLView → `422`.

## $sql-run

Synchronous evaluation of a single subject. A ViewDefinition is evaluated directly (over server data or inline `resource` values); a SQLQuery/SQLView has its dependency graph resolved first, then the SQL executes against the resulting tables.

`GET` is available whenever every supplied parameter is primitive. `subjectResource`, `parameters`, `context` and `resource` each carry a resource and require `POST`; supplying one over GET → `400`.

### Parameters

| Name               | Type                         | Card. | Notes                                                                                                          |
| ------------------ | ---------------------------- | ----- | ---------------------------------------------------------------------------------------------------------------- |
| `subjectCanonical` | canonical                    | 0..1¹ | See [Naming the subject](#naming-the-subject).                                                                 |
| `subjectReference` | Reference                    | 0..1¹ | ″                                                                                                              |
| `subjectResource`  | ViewDefinition\|SQLQuery\|SQLView | 0..1¹ | ″ POST only.                                                                                                   |
| `parameters`       | Parameters                   | 0..1  | Values bound by name to `Library.parameter`. SQL subjects only; with a ViewDefinition subject → `400`.         |
| `context`          | ViewDefinition\|SQLView\|ValueSet\|ConceptMap | 0..\* | Inline supporting artifact, matched to a dependency by canonical URL. ValueSet/ConceptMap: 3.1.0-draft. See [context](#shared-supporting-artifacts-context). |
| `resource`         | Resource                     | 0..\* | Inline FHIR resources to transform instead of server data. ViewDefinition subjects only; with a SQL subject → `400`. |
| `_format`          | code                         | 0..1  | `json`, `ndjson`, `csv`, `parquet`, `fhir`. Default `ndjson`. Binds `OutputFormatCodes`.                       |
| `header`           | boolean                      | 0..1  | Include CSV header row (default true); `csv` only.                                                             |
| `patient`          | Reference                    | 0..\* | Restrict to the patients' compartments.                                                                        |
| `group`            | Reference                    | 0..\* | Restrict to Group members.                                                                                     |
| `_since`           | instant                      | 0..1  | Only resources whose state changed after this instant.                                                         |
| `source`           | string                       | 0..1  | External data source (URI, bucket name). Default: server data.                                                 |
| `_limit`           | integer                      | 0..1  | Max rows returned; applied after evaluation, may be capped by the server; fewer rows is not an error.          |
| `return` (out)     | Binary                       | 1..1  | Raw stream in the format's native media type (a `Parameters` resource when `_format=fhir`).                    |

¹ Exactly one of the three.

A `resource` value that is a `Bundle` is **unwrapped one level**: the view runs against each `Bundle.entry[*].resource`; entries whose type does not match the view's `resource` are ignored. Discrete resources and bundles may be mixed.

### Examples

```http
GET /$sql-run?subjectCanonical=http%3A%2F%2Fexample.org%2FViewDefinition%2Fpatient_demographics%7C2.0.0&patient=Patient/123&_limit=10&_format=csv HTTP/1.1
```

```http
HTTP/1.1 200 OK
Content-Type: text/csv
Transfer-Encoding: chunked

id,birthDate,family,given
pt-1,1990-01-15,Smith,John
```

SQLQuery with bound parameters over POST:

```json
{
  "resourceType": "Parameters",
  "parameter": [
    { "name": "subjectCanonical", "valueCanonical": "http://example.org/Library/patient-bp-query|1.0.0" },
    { "name": "parameters", "resource": {
      "resourceType": "Parameters",
      "parameter": [{ "name": "from_date", "valueDate": "2026-01-01" }]
    }},
    { "name": "_format", "valueCode": "ndjson" }
  ]
}
```

Fully ad-hoc, nothing stored on the server: pass the query as `subjectResource` and every dependency ViewDefinition/SQLView as `context` entries (matched by `url` and bound to the SQL table named by each dependency's `label`).

## $sql-export

Asynchronous bulk export of one or more subjects as **one job**: one snapshot of the data, one set of filters, one supplied `context`, one manifest. `POST` only with `Prefer: respond-async`; `GET` → `400`.

Job guarantees:

- **One snapshot** - every subject is computed against a single consistent view of the data, so outputs can be joined without a skew window.
- **No ordering** - manifest entry order and computation order are not guaranteed; correlate by `output.name`, never position.
- **One resolution per canonical URL** - a dependency shared by several subjects is resolved once for the job.
- **One `output` per `subject`** - `context` entries never produce outputs.

### Parameters

Each repetition of `subject` (1..\*) has parts:

| Part               | Type       | Card. | Notes                                                                                    |
| ------------------ | ---------- | ----- | ----------------------------------------------------------------------------------------- |
| `name`             | string     | 0..1  | Names this subject's manifest entry. Output names SHALL be unique across the job (collision → `400`). Fallback: the subject's own `name`, else server-generated. |
| `subjectCanonical` | canonical  | 0..1¹ | See [Naming the subject](#naming-the-subject).                                            |
| `subjectReference` | Reference  | 0..1¹ | ″                                                                                        |
| `subjectResource`  | resource   | 0..1¹ | ″                                                                                        |
| `parameters`       | Parameters | 0..1  | Per-subject parameter values; SQL subjects only.                                          |

¹ Exactly one of the three per repetition.

Job-level parameters: `context` (0..\*, whole-job supporting artifacts), `clientTrackingId` (0..1, echoed in the manifest), `_format` (`csv`/`ndjson`/`parquet`/`json`; **no `fhir`**; default `ndjson` irrespective of `Accept`), `header`, `patient`/`group`/`_since` (stated once, applied to every subject), `source`. `resource` and `_limit` are not offered.

### Async flow

Follows the FHIR Asynchronous Interaction Request Pattern:

1. **Kick-off**: `POST` with `Prefer: respond-async` → `202 Accepted` + `Content-Location` status URL (informative `Parameters` body MAY be included). Invalid requests are rejected synchronously at kick-off - never deferred to the status URL.
2. **Poll** status URL → `202 Accepted` while processing, with recommended `Retry-After`, optional `X-Progress`, optional interim body (`exportId`, `estimatedTimeRemaining`). Excessive polling MAY get `429`; back off exponentially.
3. **Finished** (success or failure) → the poll returns `303 See Other` with the result URL in `Location` and an **empty body**. The status endpoint never communicates the outcome.
4. **Fetch result URL**: success → `200 OK` with the **manifest** `Parameters`; failure → the error status (e.g. `500`) with an `OperationOutcome`. Repeated fetches return the same outcome.
5. **Download** files from `output.location` URLs (plain HTTP responses).

Cancellation (recommended): `DELETE` on the status URL → `202 Accepted`; subsequent polls → `404`. Result and download URLs SHALL stay valid ≥ 24 hours; servers SHOULD allow multiple retrievals and MAY send `Expires`. Status/result/download URLs are opaque and SHALL be access-controlled (same authorisation context, or non-guessable URLs).

### Manifest

The manifest `Parameters` carries: `exportId` (1..1), `clientTrackingId` (echoed), `_format`, `exportStartTime`, `exportEndTime`, `exportDuration` (seconds), and repeating `output` entries:

| Part              | Card. | Notes                                                                            |
| ----------------- | ----- | ---------------------------------------------------------------------------------- |
| `output.name`     | 1..1  | Correlates the entry with its `subject`; the only correlation mechanism.          |
| `output.location` | 1..\* | Download URL(s). MAY repeat when the server partitions a large output into parts (e.g. `x.part1.parquet`); clients download all parts. |

## Shared: output formats

| `_format` | Native media type                | Shape                                                                                  |
| --------- | -------------------------------- | ---------------------------------------------------------------------------------------- |
| `csv`     | `text/csv`                       | Header row (unless `header=false`), then one row per result row.                       |
| `json`    | `application/json`               | A single JSON array of row objects.                                                    |
| `ndjson`  | `application/x-ndjson`           | One JSON object per line.                                                              |
| `parquet` | `application/vnd.apache.parquet` | Apache Parquet file.                                                                   |
| `fhir`    | `application/fhir+json`          | `Parameters` with one repeating `row` per result row. **Run only**; on export → `400`. |

- RECOMMENDED: `json`, `ndjson`, `csv`. `parquet` optional; `fhir` optional and run-only. Declare supported formats in the CapabilityStatement; reject unsupported ones with `400`.
- Run: `_format` > `Accept`; neither → `ndjson`. Export: `_format` omitted → `ndjson` regardless of `Accept` (`Accept` only negotiates the kick-off/status/result response representations, never the exported files).
- Value set bindings: run binds `OutputFormatCodes`; export binds the narrower `ExportOutputFormatCodes` (no `fhir`).

## Shared: filtering

`patient` (0..\*), `group` (0..\*), `_since` (0..1) constrain the FHIR resources **feeding a view before projection**. For a SQLQuery/SQLView subject the filter narrows the dependency views' inputs before the SQL executes; the SQL never expresses the filter itself. On export they are stated once for the whole job.

Unresolvable `patient`/`group` → `400 Bad Request` (a filter merely *scopes* the data), whereas an unresolvable *subject* or *dependency* → `404 Not Found` (the thing the operation is about is missing). Both present → `404`, with the `OperationOutcome` reporting both issues.

## Shared: supporting artifacts (context)

A SQLQuery/SQLView names its table sources via `relatedArtifact` (`type = depends-on`, canonical URL in `resource`, SQL table name in `label`). The graph is transitive; its leaves are ViewDefinitions and (3.1.0-draft) ValueSets and ConceptMaps. When the server cannot resolve a dependency (it exists only on the client), supply it inline with the repeating `context` parameter (ViewDefinition, SQLView, ValueSet or ConceptMap; inline only - there is deliberately no `contextCanonical`). Declared type is `CanonicalResource` with those four as `targetProfile`s.

Matching algorithm (per job): seed a worklist with every subject's `depends-on` entries; resolve each canonical URL once, preferring a `context` entry whose `url` (and `version`, where the dependency pins one) matches, falling back to server resolution, else `404`; a resolved SQLView adds its own dependencies to the worklist (ViewDefinition, ValueSet and ConceptMap are leaves); after traversal, any `context` entry never selected → `400`. Bind each resolved artifact to the `label` of the dependency that reached it: a ViewDefinition or SQLView as a table, a ValueSet or ConceptMap as the relation defined in [terminology.md](terminology.md). A supplied entry **outranks** a server-resolvable artifact with the same URL.

Rejections: `context` entry with no `url`, two entries sharing a `url`, or an entry matching no dependency → `400`; unresolvable dependency → `404`; a ValueSet whose membership cannot be determined (unexpandable `compose`, incomplete expansion) or a ConceptMap with content the relation cannot represent (`dependsOn`, `product`, `valueSet`, group without `source`) → `422`. A ViewDefinition subject has no dependencies, so any `context` entry alongside one is unmatched → `400`. A supplied ValueSet carrying an `expansion` SHALL be used as is rather than re-expanded.

## Run only: content negotiation and streaming

Two independent axes on `$sql-run`:

- **Axis 1 - which format**: `_format` > `Accept`; neither → `ndjson`.
- **Axis 2 - representation** (flat formats only): native media type / `application/octet-stream` / no `Accept` → **raw payload** (default; `return` is `Binary` meaning a binary stream, not an envelope). `Accept: application/fhir+json`/`+xml` → a serialised `Binary` resource with base64 `data`. Servers MAY decline the envelope for `parquet`/`ndjson` with `406` + `OperationOutcome`. When the format is `fhir`, the response is always the `Parameters` resource; Axis 2 does not apply.

`Transfer-Encoding: chunked` is an HTTP framing choice independent of format; any payload MAY be chunked. Incremental production (emitting before the full result materialises) is a separate engine capability: trivial for NDJSON/CSV, bracket bookkeeping for JSON, footer-last for Parquet.

## SQL to FHIR type mapping (_format=fhir)

Each row is a repeating `row` parameter whose columns are `part`s. SQL `NULL` omits the `part`; zero rows → `Parameters` with no `parameter`.

| SQL type (ISO/IEC 9075)                              | value[x]           |
| ---------------------------------------------------- | ------------------ |
| BOOLEAN                                              | valueBoolean       |
| TINYINT, SMALLINT, INT, INTEGER                      | valueInteger       |
| BIGINT                                               | valueInteger64     |
| DECIMAL, NUMERIC, REAL, FLOAT, DOUBLE PRECISION      | valueDecimal       |
| CHARACTER, CHARACTER VARYING, CHARACTER LARGE OBJECT | valueString        |
| BINARY, BINARY VARYING, BINARY LARGE OBJECT          | valueBase64Binary  |
| DATE                                                 | valueDate          |
| TIME, TIME WITH TIME ZONE                            | valueTime          |
| TIMESTAMP                                            | valueDateTime      |
| TIMESTAMP WITH TIME ZONE                             | valueInstant (round to millisecond) |

Unsupported types (INTERVAL, ARRAY, XML, ROW, MULTISET) → `422`; cast within the SQL to work around.

## Error handling

All 4xx/5xx responses SHOULD carry an `OperationOutcome` whose `expression` names the parameter at fault. Key statuses:

| Status | When                                                                                                    |
| ------ | --------------------------------------------------------------------------------------------------------- |
| 200    | Run success; export manifest or file download.                                                          |
| 202    | Export kick-off accepted, still processing, or cancellation accepted.                                   |
| 303    | Export finished (successfully or not); `Location` carries the result URL.                               |
| 400    | Bad/unsupported/malformed parameters: zero or multiple subject forms, `parameters` with a ViewDefinition subject, `resource` with a SQL subject, unknown parameter names or mistyped values, bad `context` entries, unresolvable `patient`/`group`, unsupported `_format`, `fhir`/`_limit` on export, missing `Prefer: respond-async`, GET on export, resource-carrying parameter over GET, colliding `output.name`s. |
| 404    | Unresolvable subject; unresolvable dependency; status URL of a cancelled job.                            |
| 406    | Envelope representation declined for the chosen format (run).                                           |
| 422    | Resolved subject conforms to no profile; conformant subject that cannot be processed (bad FHIRPath/SQL); unmappable SQL type with `_format=fhir`; ValueSet dependency whose membership cannot be determined or ConceptMap dependency with unrepresentable content (3.1.0-draft). |
| 429    | Excessive polling (export); back off per `Retry-After`.                                                 |
| 500    | Unexpected error; on the result URL, the failure outcome of the job.                                    |

Export servers SHOULD validate all subjects up front and report every problem in one `OperationOutcome`.
