# Spark JSON inference and fail-fast parsing probe

- **Spark**: pyspark 4.1.1, local `SparkSession`, no Pathling jars (the project builds against 4.1.0).
- **Date**: 2026-12-02.
- **Run** from the repository root (the optional argument is a directory for the temporary JSON files):

    ```bash
    lib/python/.venv/bin/python specs/2884-schema-check-invalid-as-empty/evidence/spark-json-probe.py [TMP_DIR]
    ```

Every case runs on its own and is forced with `collect()`. Inferred reads use
`spark.read.option("mode", "FAILFAST").json(...)`. Each row also has `"id": <n>`. The field under
test is `f`, placed at the top level (`{"f": v}`), in a struct (`{"s": {"f": v}}`) and in an array of
structs (`{"a": [{"f": v}]}`). Pathling sets none of `dropFieldIfAllNull`, `prefersDecimal` or
`primitivesAsString` (grep of `io`, `fhir-schema`, `library-api`), so the default rows apply to it.

## Probe 1: schema inference (FAILFAST)

The type was the same at all three depths in every case, so one column covers them. "Absent" means
the field is not in the schema.

| Values of `f` across rows | Default                   | `dropFieldIfAllNull` | `prefersDecimal` | Stored (default, top level)            |
| ------------------------- | ------------------------- | -------------------- | ---------------- | -------------------------------------- |
| `null`, `null`            | `string`                  | absent               | n/a              | `null`, `null`                         |
| `[]`, `[]`                | `array<string>`           | absent               | n/a              | `[]`, `[]`                             |
| `{}`, `{}`                | **absent**                | absent               | n/a              | field not in schema                    |
| `null`, `{"x":1}`         | `struct<x:bigint>`        | same                 | n/a              | `null`, `{x:1}`                        |
| `[]`, `[{"x":1}]`         | `array<struct<x:bigint>>` | same                 | n/a              | `[]`, `[{x:1}]`                        |
| `{}`, `{"x":1}`           | `struct<x:bigint>`        | same                 | n/a              | `{x:null}`, `{x:1}`                    |
| `"Smith"`, `["Smith"]`    | `string`                  | same                 | n/a              | `"Smith"`, `"[\"Smith\"]"` (JSON text) |
| `5`, `"5"`                | `string`                  | same                 | `decimal(20,0)`  | `"5"`, `"5"` (decimal: 5, 5)           |
| `5`, `1.5`                | `double`                  | same                 | `decimal(21,1)`  | 5.0, 1.5 (decimal: 5.0, 1.5)           |
| `99999999999`             | `bigint`                  | same                 | `bigint`         | 99999999999                            |
| `1.50`                    | `double`                  | same                 | `decimal(3,2)`   | 1.5 (decimal: 1.50)                    |

`{}` in every row, in detail: the field is dropped, and so is its enclosing struct or array. The
schema of `{"id":n,"s":{"f":{}}}` and of `{"id":n,"a":[{"f":{}}]}` is `struct<id:bigint>`, the same as
for `{"id":n,"f":{}}`. An object whose only fields are empty objects is itself treated as empty.

Single-row batch `{"active": null}`: default gives `struct<active:string>` with `active = null`;
`dropFieldIfAllNull` gives `struct<>` with one empty row.

## Probe 2: parsing with a given schema (FAILFAST)

`spark.read.schema(s).option("mode","FAILFAST").json(path)` and
`from_json(value, s, {"mode": "FAILFAST"})` (text read from a file with `spark.read.text`) gave the
same results in every case except one, marked below. "FAIL" means `collect()` raised. The conditions
seen were:

- **A** (type mismatch): `MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION` caused by
  `CANNOT_PARSE_JSON_FIELD` (`SparkRuntimeException`). The file read wraps it in
  `FAILED_READ_FILE.NO_HINT`.
- **B** (out of range): `MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION` caused by Jackson's
  `InputCoercionException`, with no `CANNOT_PARSE_JSON_FIELD`. Wrapped likewise by the file read.

| Field type                | Input         | Result                                 |
| ------------------------- | ------------- | -------------------------------------- |
| `IntegerType`             | `5`           | 5                                      |
|                           | `"5"`         | FAIL A                                 |
|                           | `1.5`         | FAIL A                                 |
|                           | `99999999999` | FAIL B                                 |
|                           | `true`        | FAIL A                                 |
|                           | `null`        | null                                   |
|                           | `[5]`         | FAIL A                                 |
|                           | `{}`          | FAIL A                                 |
| `BooleanType`             | `true`        | true                                   |
|                           | `"true"`      | FAIL A                                 |
|                           | `1`           | FAIL A                                 |
| `StringType`              | `"x"`         | `"x"`                                  |
|                           | `123`         | `"123"`                                |
|                           | `1.50`        | read: `"1.50"`; **from_json: `"1.5"`** |
|                           | `true`        | `"true"`                               |
|                           | `["A","B"]`   | `"[\"A\",\"B\"]"`                      |
|                           | `{"a":1}`     | `"{\"a\":1}"`                          |
|                           | `""`          | `""`                                   |
| `ArrayType(StringType)`   | `["a"]`       | `["a"]`                                |
|                           | `"a"`         | FAIL A                                 |
|                           | `[]`          | `[]`                                   |
|                           | `{}`          | FAIL A                                 |
| `StructType([a: string])` | `{"a":"x"}`   | `{a:"x"}`                              |
|                           | `{}`          | `{a:null}`                             |
|                           | `[{"a":"x"}]` | FAIL A                                 |
|                           | `"x"`         | FAIL A                                 |

`spark.sql.ansi.enabled` true and false gave identical results for every Probe 2 case, for both
methods. `spark.sql.json.enablePartialResults` defaults to `true`; it only affects `PERMISSIVE` mode,
so it plays no part under `FAILFAST`.

## Consequences for the spec

**FR-004 (empty content gives `string` / `array<string>` / empty struct at every depth; mixed batches
give the real type): holds in part.**

- `null` only gives `string`, and `[]` only gives `array<string>`, at every depth. Confirmed.
- `{}` only does **not** give an empty struct. The field is removed from the schema, at every depth,
  together with any enclosing struct or array that holds nothing else. The schema check never sees it,
  so there is nothing to fail: the element is simply absent, as an undescribed element would be. FR-004
  and R8's "an empty struct from `{}`" should be reworded: `{}`-only content yields no column, not a
  column of the wrong type.
- Mixed batches give the real type for `null`/struct, `[]`/array of structs and `{}`/struct.
  Confirmed. In the last, the `{}` row is stored as a struct with null fields (`{x:null}`), not null,
  which matches FR-009's "`{}` stored as received".
- Surprise: Spark widens conflicting primitives to `string` during inference. `"Smith"` with
  `["Smith"]` gives `string`, storing the array row as its JSON text `["Smith"]`; `5` with `"5"` gives
  `string`. Where the definitions declare a string, such a batch passes the check although some rows
  contradict it, and the bad rows survive as JSON text. FR-004's "no widening" can only be enforced
  where every row of the batch is wrong. A declared array or integer still fails, because `string` is
  wrong for it.
- `5` with `1.5` gives `double`; `99999999999` gives `bigint`; `1.50` gives `double`, losing the
  trailing zero (1.5). Only `prefersDecimal` keeps `1.50` (`decimal(3,2)`), and it also infers a decimal
  from the string `"5"`, so it would hide string-for-number mismatches. Pathling does not set it.
- `dropFieldIfAllNull` (not used by Pathling) would remove `null`-only and `[]`-only fields too.

**FR-008 / R9 (FAILFAST fails on the wrong JSON type or shape for native fields; any JSON in a string
field is kept as its JSON text): holds.**

- Every wrong type or shape for `int`, `boolean`, array and struct fields fails at `collect()`:
  a string, a float, a boolean, an array or an object for `int`; a string or number for `boolean`; a
  scalar or object for an array; an array or scalar for a struct. An out-of-range `99999999999` for
  `int` fails too, with a Jackson `InputCoercionException` rather than `CANNOT_PARSE_JSON_FIELD`.
- `null` for `int` is null; `[]` for an array is an empty array; `{}` for a struct is a struct of
  nulls. None fails.
- A string field keeps any JSON value as its text: numbers, booleans, arrays and objects. One
  divergence: `from_json` re-renders a number (`1.50` becomes `"1.5"`), while `spark.read.json` keeps
  the original text (`"1.50"`). The two defined-schema paths therefore disagree on the stored text of a
  number in a string field.
- Neither result depends on `spark.sql.ansi.enabled`.

## Probe 3: `dropFieldIfAllNull` on null-only arrays and single resources

Run on 2026-12-02 with pyspark 4.1.1 by `spark-json-probe-empty.py`, reading each case from a file with
`FAILFAST`. It settles the open point of research.md R18. The five `""` rows were added and the script
rerun on 2026-12-04, with the same pyspark, for research.md R36; the other rows were unchanged.

| Case                                                   | Default                                     | `dropFieldIfAllNull`                     |
| ------------------------------------------------------ | ------------------------------------------- | ---------------------------------------- |
| `f: [null]` in every row                               | `array<string>`, stored `[null]`            | `f` left out                             |
| `f: [null]` beside `_f: [{"extension": [...]}]`        | `f: array<string>` and `_f`                 | `f` left out, `_f` kept with its content |
| `[null]` nested in a struct and in an array of structs | `array<string>` at each depth               | both parents left out                    |
| `null` in one row, `[]` in another                     | `array<string>`                             | left out                                 |
| `[null]` in one row, `[]` in another                   | `array<string>`                             | left out                                 |
| One Patient, `"active": null`                          | `struct<active:string,resourceType:string>` | `struct<resourceType:string>`, one row   |
| One Patient with only `null`, `[]` and `{}` elements   | `active: string`, `name: array<string>`     | `struct<resourceType:string>`, one row   |
| One document `{}`                                      | `struct<>`, one row                         | `struct<>`, one row                      |
| `f: ""` in every row                                   | `string`, stored `""`                       | `f` left out                             |
| `f: ""` in one row, `"x"` in another                   | `string`, stored `""` and `"x"`             | the same                                 |
| `f: ""` in one row, `5` in another                     | `bigint`; `collect()` fails (see below)     | the same                                 |
| `f: ""` in one row, `1.5` in another                   | `double`; `collect()` fails (see below)     | the same                                 |
| `f: ""` in one row, `true` in another                  | `boolean`; `collect()` fails (see below)    | the same                                 |

Consequences: `dropFieldIfAllNull` leaves out every field holding no content, at every depth, including
arrays of nulls, and keeps a metadata array that holds content, so FR-014's pairing can rebuild positional
nulls. A batch of one resource keeps its row and `resourceType`. FR-004 and R18 hold. A field that is
`""` in every row is treated as a field holding no content: by default it becomes `string`, as a
`null`-only field does, and `dropFieldIfAllNull` leaves it out. Beside content in another row it takes
that content's type. Beside `5` that type is `bigint`, beside `1.5` `double` and beside `true`
`boolean`, not `string`, so inference treats `""` as `NullType`. The `FAILFAST` read of each batch then
fails on the `""` row, with `MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION` caused by
`EMPTY_JSON_FIELD_VALUE` ("Failed to parse an empty string for data type BIGINT", DOUBLE or BOOLEAN),
wrapped in `FAILED_READ_FILE.NO_HINT`, with and without `dropFieldIfAllNull`. `""` is kept as `""` only
where the content beside it is a string. R36 records both cases.
