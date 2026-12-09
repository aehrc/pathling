# Data model: Check schemas early, and read invalid values as empty

The entities of the specification, and what each kind of content reads as. "Absent" means that ingest
stores no value and the engine reads an empty collection. The conformance levels are those of
[`docs/conformance.md`](../../docs/conformance.md).

## Schema check

The comparison of the schema a resource type is read with against the schema the definitions derive,
made from the two schemas alone when the type's dataset is built (FR-003). A failure stops that resource
type only, with an error naming the resource type, the path, the type expected and the type found.

| Schema                                                           | Rule                    | Undescribed field | Annotation fields                                   |
| ---------------------------------------------------------------- | ----------------------- | ----------------- | --------------------------------------------------- |
| Inferred from JSON                                               | Inferred JSON (FR-004)  | Dropped, warned   | Not expected; dropped                               |
| Inferred from XML                                                | Structure only (FR-005) | Dropped, warned   | Not expected; dropped                               |
| Defined (any read, `encodeWithSchema`, `encodeBundleWithSchema`) | Layout (FR-007)         | Fails             | Ignored                                             |
| Stored (Parquet, Delta, tables, datasets)                        | Layout (FR-007)         | Fails             | Known: checked by type. Unknown `__` field: ignored |

Every rule requires an array exactly where the definitions give one, and a structure where they give a
complex type. The XML rule accepts a single occurrence of a repeating element, because Spark's XML
reader gives an element seen once as a single value, and refuses text where the definitions give a
complex type (R33), including a complex element with content in no row, which Spark infers as text. A
field omitted from any schema is absent.

An undescribed field fails the layout rule (FR-006). An inferred rule drops it and records its path,
and the check logs one warning for the read naming every path recorded (FR-018's single exception,
R40). FHIR names are case-sensitive, so a field whose name matches a defined name only when case is
ignored, such as `Gender` or `name.Family`, is such a field, dropped and named, and the defined element
keeps exactly its own value. Spark infers the schema with case-sensitive names, so both spellings reach
the check, and the data is read with the schema the check keeps; an XML document is first rid of the
case variants of the names that schema keeps, as Spark's XML parse would match them otherwise. Dropped without a record: in an
inferred schema, `contained` and an inline resource held by an element declared as the abstract
`Resource`, being exceptions of FR-002 that the layout does not store; in XML, namespace declarations,
attributes in another namespace, comments and whitespace, which are XML-level content; and under every
rule, a field whose name starts with `__`, taken as an annotation's. A JSON read with a defined schema
drops keys the schema has no field for without a warning, because Spark never sees them (#3099).

### Types of each primitive

The stored type is read from `fhir-schema`'s `PrimitiveTypes`. The accepted inferred types are those
Spark's JSON inference gives correctly encoded FHIR, with `FhirJsonReader`'s options (`FAILFAST`,
`dropFieldIfAllNull`, and `allowSingleQuotes` and `allowNonNumericNumbers` off, so that JSON Spark accepts
only leniently fails as malformed), as `evidence/spark-json-probe.md` records.

| FHIR primitive                                                                        | Stored type (FR-007)                                                               | Accepted inferred JSON type (FR-004)    |
| ------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- | --------------------------------------- |
| `boolean`                                                                             | `boolean`                                                                          | `boolean`                               |
| `integer`, `unsignedInt`, `positiveInt`                                               | `int`                                                                              | `bigint`                                |
| `integer64`                                                                           | `bigint`                                                                           | `string` (FHIR JSON carries it as text) |
| `decimal`                                                                             | `string`                                                                           | `bigint`, `double`, any `decimal(p,s)`  |
| `date`, `dateTime`, `instant`, `time`                                                 | `string`                                                                           | `string`                                |
| `base64Binary`                                                                        | `binary`                                                                           | `string`                                |
| `string`, `code`, `id`, `uri`, `url`, `canonical`, `oid`, `uuid`, `markdown`, `xhtml` | `string`                                                                           | `string`                                |
| `resourceType`                                                                        | `string`                                                                           | `string`                                |
| metadata group `_x`                                                                   | `struct<id: string, extension: array<struct>>`, an array of them where `x` repeats | the same shape, as inferred             |

Every other inferred type fails, including Spark's widening: `string` for an integer (`"5"`), `bigint`
for a string (`123`), `double` for an integer (`1.0`), `decimal(p,0)` for an integer beyond `long`, and
`string` for a decimal (`"abc"`). Where a string is declared, Spark's widening of clashing primitives to
`string` cannot be seen (FR-022).

A stored schema also accepts `bigint` for `unsignedInt` and `positiveInt`, which is how Spark reads the
unsigned logical type `INT(32, false)` that the Parquet on FHIR specification requires a consumer to
accept (FR-007). A defined schema does not.

### Stored types of the annotations

A stored annotation of another type fails the stored check. A defined schema's annotations are ignored.

| Annotation                | Carried by                    | Stored type                                |
| ------------------------- | ----------------------------- | ------------------------------------------ |
| `__numeric`               | `decimal`                     | `decimal(38,8)`                            |
| `__start`, `__end`        | `date`, `dateTime`, `instant` | `timestamp`                                |
| `__canonical_code`        | `Quantity`                    | `string`                                   |
| `__canonical_value_exact` | `Quantity`                    | `struct<value: decimal(38,0), scale: int>` |

## Invalid value

A value of a parsed-text type that does not parse (FR-012). Dates, dateTimes and instants parse with
`FhirDateTime`, times with `FhirPathTime` in the engine, and decimals with `try_cast` to `decimal(38,8)` (FR-011).

| Aspect                                                   | Behaviour                                                                                                    |
| -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| Ingest                                                   | Stored as received; computed annotations null                                                                |
| `exists()`, `count()`, position in an array              | An element                                                                                                   |
| `is`, `as`, `ofType`                                     | A value of its FHIR type                                                                                     |
| Comparison, equality, arithmetic, date functions, search | Empty; a search does not match                                                                               |
| `toString()`, `toX()`                                    | Empty; `convertsToX()` is false                                                                              |
| `intersect`, `exclude`                                   | Matches nothing (not yet implemented in Pathling)                                                            |
| `in`, `contains`                                         | Item side: empty. Collection side: matches nothing, so `'2020-02-30' in birthDate.toString()` is false (R26) |
| `~`                                                      | Empty, so equivalent to `{}` (R26; not yet implemented in Pathling)                                          |
| `distinct()`, `isDistinct()`, `union`                    | Never a duplicate: compares as empty, and items are deduplicated by `=` (R26)                                |
| SQL on FHIR column, no `sqlType`                         | NULL where singular; left out of a `collection: true` column (FR-017a)                                       |
| SQL on FHIR column with an `sqlType`                     | NULL (`try_cast`)                                                                                            |
| Written to JSON                                          | A decimal: left out, with its id and extensions still written (FR-010a, R39)                                 |

A native value that its Spark type holds, such as a `positiveInt` of `0`, is an ordinary value. One its
Spark type cannot hold, such as `99999999999` for an integer, is absent (FR-010). Text-only types are
never checked against their regex. A valid decimal beyond `decimal(38,8)` behaves as an invalid value
(R29), in SQL on FHIR columns too. A SQL on FHIR column gives any other valid stored decimal as its
stored text. For JSON ingest on every route `library-api` uses, with or without a defined schema, that
text is Spark's rendering of the parsed number, such as `1.5` for `1.50`; `io`'s read of a file path
under a defined schema keeps `1.50` (R28). Written to JSON, a valid stored decimal is a JSON number,
`1.50` as `1.50` and `+1` as `1` (FR-010a).

## Null position

A null item of an array (FR-013, R31). It is dropped on traversal, primitive or complex, at the top level
and under a singular or a repeating parent, so the items after it move up and a `forEach` gives it no row.
The one exception is a primitive whose value is null but whose metadata group at that position is stored
and holds an id or extensions, which is valid FHIR. It is kept as an item with no value: it exists, is
counted, carries its id and extensions, and is empty on conversion to a System type; a `forEach` gives it a
row with a null column. Where the metadata is not stored, the same position is dropped like any other
null, so positions in such an array depend on the option, as documented (FR-021). With primitive
metadata stored, pairing runs over the longer of the values and the groups, so a group with an id or
extensions beyond the end of the values is kept as an item with no value (FR-014).

| Content                                               | Metadata stored                                              | Metadata not stored             |
| ----------------------------------------------------- | ------------------------------------------------------------ | ------------------------------- |
| `given: ["Ann", null, "Peter"]`                       | two items; `given[1]` is `"Peter"`                           | the same                        |
| `name: [{"family": "A"}, null]`                       | one item, at every level                                     | the same                        |
| `given: [null, "Bob"]`, `_given: [{extension}, null]` | two items; `given[0]` has no value and carries the extension | one item; `given[0]` is `"Bob"` |
| more `_given` groups than `given` values              | each extra group with an id or extensions an item            | the groups dropped              |
| `[null]` in every row beside `_x` with content        | an item with no value for each group with content            | absent                          |

## Other content

| Content                                                                                                | Reads as                                                                                                                                                                                                                                                                                                                                                                                                                                          | Requirement            |
| ------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- |
| `null`, `[]`, `{}` or `""` in every row of a batch                                                     | absent: inference leaves the field out                                                                                                                                                                                                                                                                                                                                                                                                            | FR-004                 |
| a singular `null`, or `[]`, beside content in other rows                                               | absent                                                                                                                                                                                                                                                                                                                                                                                                                                            | FR-009                 |
| `null` inside an array                                                                                 | dropped, unless stored metadata backs it                                                                                                                                                                                                                                                                                                                                                                                                          | FR-013, FR-022         |
| `{}` beside content in other rows                                                                      | a structure with every field null; it exists                                                                                                                                                                                                                                                                                                                                                                                                      | FR-009, FR-022         |
| `""`                                                                                                   | stored as `""` where the field has string content in other rows; beside numeric or boolean content, the read fails while it runs, with `EMPTY_JSON_FIELD_VALUE`, where the element accepts the inferred type (an integer, decimal or boolean element), and the check fails before any job where it does not, for a text or date element (FR-004, R36); a field holding only `""` across the batch is absent (R36); invalid for a parsed-text type | FR-008, FR-009, FR-012 |
| `["Smith"]` beside `"Smith"` where a string is declared                                                | its JSON text                                                                                                                                                                                                                                                                                                                                                                                                                                     | FR-022                 |
| Under a defined schema, any JSON in a text-stored field                                                | its JSON text                                                                                                                                                                                                                                                                                                                                                                                                                                     | FR-008, FR-022         |
| Under a defined schema, a wrong JSON type for a native field, or `1.5` or `99999999999` for an integer | the read fails while it runs                                                                                                                                                                                                                                                                                                                                                                                                                      | FR-008                 |
| XML integer `" 2"` or `"+2"`; decimal `" 1.5"`, `"+1"`, `"1."`                                         | the number                                                                                                                                                                                                                                                                                                                                                                                                                                        | FR-010, FR-022         |
| XML integer `"abc"`                                                                                    | absent                                                                                                                                                                                                                                                                                                                                                                                                                                            | FR-010                 |
| Two choice columns of one element non-null in a row                                                    | as the engine reads it today                                                                                                                                                                                                                                                                                                                                                                                                                      | FR-022                 |
| A stored annotation that is null or disagrees with its value                                           | the answer the annotation implies                                                                                                                                                                                                                                                                                                                                                                                                                 | FR-016, FR-022         |
| Malformed JSON or XML                                                                                  | the read fails                                                                                                                                                                                                                                                                                                                                                                                                                                    | FR-009                 |

## Exceptions (conformant, not stored)

The closed list of FR-002: `contained` resources and `Bundle`; an inline resource held by an element
declared as the abstract `Resource`; content that a defined schema has no field for; the ids and
extensions of primitives when primitive metadata is not stored; `base64Binary` whitespace; byte
identity (key order, whitespace, escaping and number formatting); the decimal precision losses of spec
001's OQ-1; and a valid decimal beyond `decimal(38,8)`, an element that is empty on conversion (R29).
