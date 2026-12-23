---
sidebar_position: 3
description: How Pathling stores FHIR resources in Parquet and Delta, for anyone reading the files directly.
---

# Storage layout

This page describes how Pathling stores FHIR resources when it writes them to
[Parquet](https://parquet.apache.org/) files, [Delta Lake](https://delta.io/)
tables or managed tables. It is written for anyone who reads those files
directly, with their own SQL or with another tool, rather than through the
Pathling [data sources](./index.md#reading-fhir-data).

## Conformance

Files written by Pathling conform to the
[Parquet on FHIR](https://github.com/aehrc/parquet-on-fhir) specification. That
specification requires that `resourceType` and the
[layout column](#the-layout-column) be present, and states that a consuming
application must tolerate the absence of any other field.

Pathling stores [FHIR R4](https://hl7.org/fhir/R4) resources. Every R4 resource
type can be stored except `Bundle`, which is treated as a carrier of other
resources: reading bundles extracts the resources they hold into a table for
each resource type.

### The rule

Data is conformant when it is well-formed JSON or XML, is valid FHIR JSON or
FHIR XML, has the structure that the FHIR definitions give each element, and
holds values that are valid for their data types. Terminology bindings, minimum
cardinality, invariants and profiles are not part of this: data that breaks
only those is conformant.

- **Conformant data gives correct results**, apart from the
  [exceptions](#exceptions) listed below. A `dateTime` or `instant` with a time
  but no timezone is valid: it is stored as received, and taken as UTC wherever
  it is compared.
- **A schema that does not comply fails early.** Before any row of a resource
  type is stored or queried, the schema it is read with is checked against the
  FHIR definitions, as described under [The schema check](#the-schema-check).
  This covers the schema Spark infers from JSON or XML, so a single value whose
  JSON form changes the inferred type fails the whole resource type.
- **A batch read with a defined schema is checked as one without.** Its input
  is inferred and checked before any row is read, and the defined schema then
  gives the shape it is stored in. Only a stream, which cannot be inferred, is
  not checked this way, as described under
  [Streams with a defined schema](#streams-with-a-defined-schema).
- **No value makes a read fail.** A value that does not fit its field is absent,
  and the rest of its resource is kept. Only input that is not well-formed JSON
  or XML fails a read. In JSON, keeping the rest of the resource relies on the
  Spark setting `spark.sql.json.enablePartialResults`, which is on by default.
  With it off, a value that does not fit inside a structure or an array empties
  the whole element that holds it, and the elements after that one in the
  document are lost too. For example, a stream read with a defined schema of
  `"name": [{"family": "Smith", "given": ["Ann"]}, {"family": "Jones", "given": 5}], "gender": "male"`
  loses both names and the gender, where with the setting on it loses only the
  second name's `given`. Pathling neither sets nor checks the setting.
- **No value makes a query fail.** Once data is stored, a query over it
  succeeds, whatever values it holds.
- **Invalid values are elements.** A `date`, `dateTime`, `instant`, `time` or
  `decimal` whose text is not valid for its type exists and is counted, and is
  empty wherever it is converted, as described under
  [Invalid values](#invalid-values).
- **Input that is not well-formed JSON or XML fails the read.** That includes
  JSON that Spark's reader would otherwise accept, such as single-quoted names
  and strings, and the numbers `NaN` and `Infinity`. One exception:
  a document in the plain form that most writers produce is assumed to be
  well-formed rather than checked to be, so a fault such as an attribute given
  twice is passed to Spark's XML reader, which may then fail without naming
  the document.
- **Data is not validated.** Pathling reports nothing about the non-conformant
  content it reads, beyond the failures above: there are no findings, warnings
  or log messages about it. To find out what your data holds, validate it with
  a FHIR validator.

### Exceptions

Conformant content that is not stored, or not stored exactly, is limited to
this list:

- `contained` resources, and `Bundle`;
- a resource held inline by an element whose type is `Resource`, such as
  `Parameters.parameter.resource`;
- content that a [defined schema](#defined-schemas) has no field for;
- the ids and extensions of primitive elements, where they are not
  [stored](#ids-and-extensions-of-primitive-elements);
- whitespace within `base64Binary` values;
- byte identity: key order, whitespace, escaping and number formatting;
- the lexical form and precision of a decimal read from JSON, and a decimal
  beyond the range of a double, as described under [Decimals](#decimals);
- a valid decimal whose value, rounded to eight fractional digits, has more than 30 integer digits, beyond the `DECIMAL(38,8)` that queries compute with, such as
  `999999999999999999999999999999.999999999`. It is an element, but it has no number, so it
  behaves as an [invalid value](#invalid-values) does.

### The schema check

The schema that a resource type is read with is compared with the schema the
FHIR definitions give it, by the rule for its kind:

| Schema                                                                 | Rule                                                                    | A field the definitions do not describe | Annotation fields                                      |
| ---------------------------------------------------------------------- | ----------------------------------------------------------------------- | --------------------------------------- | ------------------------------------------------------ |
| Inferred from JSON                                                     | Each field has a type that correctly encoded FHIR JSON would give it    | Dropped, with a warning                 | Not expected                                           |
| Inferred from XML                                                      | Structure only                                                          | Dropped, with a warning                 | Not expected                                           |
| [Defined](#defined-schemas), for a read or an encode                   | Each primitive has exactly the [type it is stored as](#primitive-types) | Fails                                   | Ignored                                                |
| Stored: Parquet files, Delta tables, catalog tables and Spark datasets | As a defined schema, or `bigint` for an [unsigned integer](#integers)   | Fails                                   | One that cannot be used is left out; any other is kept |

Every rule requires a structure exactly where the definitions give a complex
type, and an array exactly where they give a repeating element, except the rule
for inferred XML, under which a repeating element that occurs once passes. A schema may leave out any
element, which is then absent.

A field that the definitions do not describe is dropped from a schema inferred
from JSON or XML, and the rest is read. One warning is logged for each resource
type in each read, naming every path dropped, so that the loss is visible:

```
Patient: dropped fields not defined by FHIR R4: favouriteColour, name.nickname
```

Pathling is not a FHIR validator: otherwise valid data can be used for its known
fields now, without editing it first.
FHIR names are case-sensitive, so a field whose name matches an element's only
when case is ignored, such as `Gender` or `name.Family`, is such a field: it is
dropped and named in the warning, and the element keeps exactly its own value,
as described below. Conformant content that is not stored is dropped without a
warning: `contained` and a resource held inline by an element whose type is
`Resource`, as listed under [Exceptions](#exceptions). A field whose name begins
with `__` is ignored. A stored or defined schema with a field the definitions do
not describe fails. A batch read with a [defined schema](#defined-schemas)
warns of undescribed content as a read without one does; a stream with a
defined schema drops it without a warning.

The check is made when the dataset of a resource type is built, from the
schema alone, so no Spark job runs before it beyond the inference that a read
without a schema makes anyway. A failure fails that resource type only: the
other resource types of the same data source stay readable. A source of Spark
datasets is the exception: it checks each dataset as it is added, so a dataset
that fails stops the source from being created, and in Python
`pc.read.datasets` raises for the whole call. The error names the
resource type, the path, the type expected and the type found. In Java and
Scala it is a `NonConformantSchemaException`, which is an
`IllegalArgumentException`, and in Python it is raised as a
`pyspark.errors.IllegalArgumentException`.

**Inferred from JSON.** Spark infers an integer as `bigint`, or as a `decimal`
type of scale 0 where it is beyond the range of `bigint`, a decimal as `bigint`,
`double` or a `decimal` type, a boolean as `boolean`, and every other primitive
as `string`. Any other type fails:

| Content                             | Error                                                                                                        |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `"multipleBirthInteger": "5"`       | `Patient: multipleBirthInteger: expected integer (inferred as bigint or a decimal of scale 0), found string` |
| `"family": 123`                     | `Patient: name.family: expected string (inferred as string), found bigint`                                   |
| `"multipleBirthInteger": 1.0`       | `Patient: multipleBirthInteger: expected integer (inferred as bigint or a decimal of scale 0), found double` |
| `"valueQuantity": {"value": "abc"}` | `Observation: valueQuantity.value: expected decimal (inferred as double, bigint or decimal), found string`   |
| `"name": {"family": "Smith"}`       | `Patient: name: expected an array of HumanName, found a structure`                                           |

Spark infers one type for each field from the whole batch, so the check sees
that type rather than each value: one wrong row fails the resource type,
however many rows are right. A field that holds only `null`, only `[]`, only
`{}` or only `""` in every row of the batch is left out of the inferred schema,
and is absent.

A key whose name matches an element's only when case is ignored, such as
`Gender` or `name.Family`, at any depth, is dropped and named in the warning,
whether the element's own spelling is beside it, in another resource of the
batch, or absent, and the element holds exactly its own value:

```
Patient: dropped fields not defined by FHIR R4: Gender, name.Family
```

This holds whatever your session's `spark.sql.caseSensitive` is. Pathling infers
the schema with case-sensitive names, so that Spark keeps both spellings apart
for the check rather than merging them, and then reads the data with the schema
the check keeps, whose names Spark's JSON parser matches exactly. The inference
runs in a Spark session of its own, so the setting of your session is never
changed. Two keys that the definitions do not describe and that differ only in
case from each other, such as `colour` and `Colour`, are both dropped with the
warning, read from files, documents or bundles.

**Inferred from XML.** XML carries every value as text, so only the structure is
checked. A repeating element that occurs once passes. A singular element that
occurs more than once fails, as does a complex element that holds only text or
nothing at all in every resource of the batch, such as `<maritalStatus/>`:

```
Patient: gender: expected code, found an array of structures
Patient: maritalStatus: expected CodeableConcept, found text
```

An element or an attribute whose name matches one the definitions give only
when case is ignored, such as `<Gender>` or `<birthDate Value="...">`, is
dropped and named in the warning, as in JSON. Spark's XML parser matches names
case-insensitively unless `spark.sql.caseSensitive` is true, so Pathling takes
such elements and attributes out of each document before Spark parses it,
checking each against the names defined where it stands. So a name that FHIR
defines in one place and that is a case variant in another, such as
`ClaimResponse.addItem.subdetailSequence` beside
`ClaimResponse.error.subDetailSequence`, is read only where it is defined.

An element, including one in another namespace, or an attribute that the
definitions do not describe is dropped with the warning described above. An
element in another namespace is named in the warning with its prefix, such as
`o:favourite`, or with the prefix `ns` where the source gave it none, and its
content is never read as FHIR.
Content that belongs to XML rather than to FHIR is dropped without a warning:
namespace declarations, attributes in another namespace such as
`xsi:schemaLocation`, comments and whitespace.

**Defined.** A defined schema is checked before any data is read, for every
read and for `encode` and `encode_bundle` with a schema. It fails where it gives
a primitive any type other than the one it is stored as, even one that a cast
could read, and where it has a field that the definitions do not describe:

```
Patient: multipleBirthInteger: expected integer (stored as int), found bigint
Patient: foo: expected no field (not described by the definitions), found string
```

This is a check of the schema. A batch read with a defined schema, of JSON or
XML, also infers the schema of its input and checks it as a read without a
schema does, with the same errors and the same warning, so it costs the same
pass over the data. Content in the data that a valid defined schema has no
field for, but that the definitions describe, is dropped with no error, as described
under [What a read with a schema gives](#what-a-read-with-a-schema-gives). To
remove the fields that the definitions do not describe from a schema set,
canonicalise it, as described under
[Putting a schema set into canonical order](#putting-a-schema-set-into-canonical-order).

**Stored.** Stored data is checked by the same rule as a defined schema, with or
without a schema set, except in two places where data that another producer
wrote may differ from what Pathling stores:

- An `unsignedInt` or `positiveInt` element may be a `bigint`, and is read as an
  `int`, as described under [Integers](#integers).
- A field with the name of an [annotation](#annotations) that cannot be used as
  that annotation does not fail. It is left out, as described under
  [Annotations that cannot be used](#annotations-that-cannot-be-used). A field
  whose name begins with `__` but that is not a known annotation is ignored, and
  kept as it is.

A column that the definitions do not describe fails, wherever it came from. This
includes the columns that other tools add to a table, such as the
`_rescued_data` column of Databricks Auto Loader, the change data feed columns
of Delta (`_change_type`, `_commit_version`), a `contained` column, and
partition or audit columns:

```
Patient: _rescued_data: expected no field (not described by the definitions), found string
```

Select the FHIR columns of such a table before reading it through Pathling, for
example into a dataset:

```python
patients = spark.read.format("delta").load("/data/patients").drop("_rescued_data")
data = pc.read.datasets({"Patient": patients})
```

Data in the [layout of earlier releases](#data-written-by-earlier-releases)
passed in with the `datasets` method, without a schema set that names its
resource type, is refused by this check, with its general message, such as
`Patient: id_versioned: expected no field (not described by the definitions), found string`,
rather than the message that names the earlier layout.

### Values the check cannot see

In a batch read, with or without a defined schema, a schema that passes the
check can still hold values that are not valid. None of them fails the read:

| Content                                                                                                     | Stored as                                                                        |
| ----------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `"valueInteger": 99999999999`, beyond the `INT32` of an integer                                             | Absent                                                                           |
| `"valueInteger": 99999999999999999999`, beyond `long`                                                       | Absent                                                                           |
| `<multipleBirthInteger value="abc"/>`                                                                       | Absent                                                                           |
| An XML integer `" 2"` or `"+2"`                                                                             | The integer                                                                      |
| An XML decimal `" 1.5"`, `"+1"` or `"1."`                                                                   | The text as received, which is read as the number                                |
| `"birthDate": "2020-02-30"`, or `<valueDecimal value="abc"/>`                                               | The text as received, with null annotations: an [invalid value](#invalid-values) |
| A singular `null`, or `[]`, beside content in other rows                                                    | Absent                                                                           |
| `null` inside an array                                                                                      | See [Null positions](#null-positions)                                            |
| `{}` beside content in other rows                                                                           | A structure whose fields are all null, which exists                              |
| `""` beside text in other rows                                                                              | Absent                                                                           |
| `""` beside numbers or booleans, for an element that takes them, such as `multipleBirthInteger` or `active` | Absent                                                                           |
| `""` beside numbers or booleans, for a text or date element, such as `family` or `birthDate`                | The check fails, because the field is inferred as a number or a boolean          |
| `"family": ["A", "B"]` beside `"family": "Smith"` in another row                                            | The array as its JSON text, `["A","B"]`                                          |
| Two types of one choice element in the same resource, such as `valueString` and `valueBoolean`              | Both, read as they are stored rather than refused                                |

### Streams with a defined schema

A stream cannot be inferred, so only its defined schema is checked before it
starts. Each document is parsed as it arrives, and a value of the wrong JSON
type or shape for a field that is not text, or a number that its field cannot
hold, such as `"5"`, `1.5` or `99999999999` for an integer, is absent, with the
rest of its resource kept. A document that is not well-formed JSON fails the
stream. Any JSON value in a field stored as text is kept as
its JSON text, so `"family": ["A", "B"]` and the decimal `"abc"` are stored as
their text. Content that the defined schema has no field for is dropped without
a warning.

### Invalid values

A value of `date`, `dateTime`, `instant`, `time` or `decimal` whose text is not
valid for its type is an invalid value. Dates, dateTimes and instants are read
with the FHIR grammar, times with the FHIRPath grammar, and decimals by a cast
to `DECIMAL(38,8)` that gives null where it cannot read the text. Nothing is
checked against the regular expression FHIR gives its type, so text-only types
such as `string`, `code` and `uri` have no invalid values.

An invalid value is stored as received, and is an element: it exists, it is
counted, and it keeps its position in an array. It has no FHIRPath value, so it
is empty wherever it is converted to one. With `birthDate` stored as
`2020-02-30`:

| Operation                                          | Result                                         |
| -------------------------------------------------- | ---------------------------------------------- |
| `birthDate.exists()`, `birthDate.count()`          | `true`, `1`                                    |
| `birthDate.is(date)`, `birthDate.ofType(date)`     | A value of its type: `true`, and the value     |
| `birthDate > @2000-01-01`, `birthDate = birthDate` | Empty                                          |
| `birthDate.toString()`, `birthDate.toDate()`       | Empty                                          |
| `birthDate.convertsToDate()`                       | `false`                                        |
| `'2020-02-30' in birthDate.toString()`             | `false`: the collection holds nothing to match |
| `birthDate.toString() in ('a' \| 'b')`             | Empty: the item is empty                       |
| A search on `birthdate`                            | Does not match                                 |

Arithmetic over an invalid decimal is empty too. Some consequences of the rule
are less obvious:

- **Cardinality is checked first.** A collection holding an invalid and a valid
  value has two items. With the decimals `1.5` and `abc` in a repeating
  element, `toString()`, `+` and `>` fail as they would for any two items, and
  `= 1.5` is `false`.
- **Combined with a computed value, it is left out.** Where a stored value is
  combined with a computed one, with `|` or `combine`, both are converted, and
  an invalid value has nothing to convert to. The decimals `1.5` and `abc`
  combined with `2.0` give two items.
- **It is never a duplicate.** `distinct()`, `isDistinct()` and `union` compare
  items by equality, and an invalid value is not equal to anything, not even an
  identical one. The same holds for a primitive with no value, kept for its
  stored id or extensions, and for a quantity with a comparator. For the stored
  dates `2020-13-45`, `2020-13-45`, `abc`, null, null and `2020-01-01`, where
  both nulls carry extensions that are stored, `distinct().count()` is 6;
  without the stored extensions the nulls are [dropped](#null-positions) and it
  is 4.

Equality compares values only, and ignores the ids and extensions of
primitives, which FHIRPath implementations such as fhirpath.js compare
([#2898](https://github.com/aehrc/pathling/issues/2898)). Some operators and
conversions do not yet count an item that has no value towards the cardinality
of its collection ([#3100](https://github.com/aehrc/pathling/issues/3100)).

Every query gives the same answer over an invalid value whether its annotations
were stored by Pathling or not. A valid decimal whose value, rounded to eight
fractional digits, has more than 30 integer digits behaves as an invalid
value. A number that fits the type it is stored
as, such as a `positiveInt` of `0`, is an ordinary value.

### Null positions

A null item of an array is a null position. Three rules decide what it reads
as:

1. **A null position is dropped**, primitive or complex, at every level, so the
   items after it move up. For `given: ["Ann", null, "Peter"]`, `given.count()`
   is 2 and `given[1]` is `"Peter"`. For `name: [{"family": "A"}, null]`,
   `name.count()` is 1.
2. **A null value backed by stored metadata is an item with no value.** A
   primitive with extensions and no value is valid FHIR. For
   `given: [null, "Bob"]` beside `_given: [{"extension": [...]}, null]`,
   `given.count()` is 2, `given[0]` has no value and carries the extension, and
   `given[1]` is `"Bob"`. This depends on the stored data: it holds wherever the
   table carries the metadata, which encoding stores when
   `store_primitive_metadata` is on, and which another producer may store too.
   A metadata group with neither an id nor an extension backs nothing.
3. **Without the stored metadata, the same data gives `given.count()` 1**, and
   `given[0]` is `"Bob"`. Positions in such an array therefore depend on whether
   the stored data carries the metadata.

A view with a `forEach` over `given: ["Ann", null, "Peter"]` gives two rows.
Over an item with no value, a `forEach` gives a row, while a column leaves the
item out, as described under [SQL on FHIR columns](#sql-on-fhir-columns).

When data is written to JSON, a null position of a primitive array is written
as `null` only where the `_`-prefixed array has an id or extensions at that
position, which keeps the two arrays aligned. Otherwise the position is left
out of both arrays, because FHIR JSON allows a `null` only there. This includes
a value that was stored as null because it was invalid, such as an integer out
of range: `"score": [1, 99999999999, 2]` is written as `"score": [1, 2]`. The
position would be dropped on reading anyway, so query results do not change.

### SQL on FHIR columns

A column gives each item its FHIRPath value, and leaves out an item that has
none: an invalid value, a decimal whose value, rounded to eight fractional
digits, has more than 30 integer digits, and a primitive with no value. A singular column over such an item is NULL, and a
`collection: true` column leaves it out, so the decimals `1.5` and `abc` give
`["1.5"]`. The index of an item in such a column can therefore differ from its
FHIRPath index. `forEach`, `forEachOrNull` and `repeat` give rows for elements
rather than values, so they give a row for every item, and a nested column can
read its id and extensions.

A column with no SQL type gives a valid date or time as its stored text, and a
valid stored decimal as its stored text. A decimal that is computed, such as a
constant, a literal or the result of arithmetic, has no stored text and gives
its number, so a constant `123.450` gives `123.45`. The stored text of a decimal
read from JSON is what encoding stored, as described under
[Decimals](#decimals), so `1.50` read from JSON gives `1.5`, while `1.50`
written to the table by another producer gives `1.50`.

A column with a SQL type converts the value with a cast that gives NULL where
it cannot read it, so an invalid value is NULL there too.

A column that selects `toString()` gives the FHIRPath string of the value. For a
date or time it agrees with a column that selects the element. For a decimal it
gives the number, so a stored `1.50` gives `1.5` through `toString()` and
`1.50` through a column that selects the element.

### Writing decimals to JSON

A stored decimal is written to JSON as a number, by one rule, whether a whole
resource is written or a single element:

- Text that is a JSON number exactly as stored is written as stored, so `1.50`
  stays `1.50` and `1e400` stays `1e400`. A decimal read from JSON without a
  schema has not kept its text: `1e400` read that way is stored as `Infinity`,
  which is then left out, as described under [Decimals](#decimals).
- Other text that the cast to `DECIMAL(38,8)` reads is written as the number it
  reads, with eight fractional digits at most and no trailing zeros. `+1`,
  `" 1.5"`, `1.`, `007` and `+.5` give `1`, `1.5`, `1`, `7` and `0.5`, and
  `007.123456789012345678` gives `7.12345679`.
- Any other text, such as `+-1`, `1d` or `abc`, is left out. Its id and
  extensions are still written in the `_`-prefixed property, and in an array
  its position is written as described under [Null positions](#null-positions):
  `0.5`, `abc` and `1.` are written as `[0.5,1]`.

So the output breaks FHIR JSON only where the stored data did, and no write
fails on a stored decimal.

### Stored annotations are trusted

Queries read an [annotation](#annotations) wherever the schema carries it,
without checking it against its element. An annotation that is null, or that
disagrees with its element, gives the answer that the annotation implies, as
described under [How queries use annotations](#how-queries-use-annotations).
In data read through a source, a field that does not have the type of the
annotation it is named as is [never read](#annotations-that-cannot-be-used). A
column from `fhirpath_to_column` or `search_to_column` that is applied to a
DataFrame you loaded yourself has no such protection. Read the data through a
source first; `datasets` makes a source of DataFrames.

### Partial output from sinks

A sink builds the dataset of every resource type it writes before it writes
any, and building it infers the input, so a resource type that fails the check,
or input that is not well-formed JSON or XML, stops the write before anything
is written.

### Divergences from FHIR

Pathling reads the following non-conformant content as a value, or as absent,
rather than refusing it:

1. A decimal is read wherever the cast reads it, so forms that FHIR does not
   allow, such as `" 1.5"`, `"+1"` and `"1."`, are read as numbers. XML integers
   with surrounding whitespace or a `+` sign are read as integers.
2. In a batch where some rows conform and others do not, a mismatch that the
   inferred type of the column hides is read as that type. Where a string is
   declared, an array or a number beside strings is stored as its JSON text. The
   outcome then depends on the rest of the batch.
3. A field that holds only `null`, `[]`, `{}` or `""` in every row of a batch
   is absent, while `{}` beside content in other rows is a structure that
   exists, and `""` beside text, numbers or booleans is absent, unless the
   element takes text and the other rows make the field a number or a boolean,
   which fails the check, as described under
   [Values the check cannot see](#values-the-check-cannot-see).
4. In a stream with a defined schema, any JSON value in a field stored as text
   is kept as its JSON text.
5. Stored annotations are trusted, whether or not they agree with their
   elements.
6. Two or more types of one choice element in the same resource are read as
   they are stored, rather than refused.
7. A `null` inside an array that no stored metadata backs is dropped, so the
   items after it move up, though FHIR JSON allows such a `null` only beside
   metadata.

One divergence concerns conformant content: a decimal read from JSON loses its
lexical form and any precision beyond a double, as described under
[Decimals](#decimals). Keeping decimals exactly is tracked by
[#2883](https://github.com/aehrc/pathling/issues/2883).

## Schema structure

Each resource type is stored as a table of its own, with one row per resource.
The table's schema follows the [FHIR JSON](https://hl7.org/fhir/R4/json.html)
representation of the resource:

- **Element names** are the names used in FHIR JSON, starting with
  `resourceType` and `id` at the root.
- **Complex and backbone elements** are structures (Parquet groups) of their
  child elements.
- **Repeating elements** are arrays, and singular elements are scalar values.
  Cardinality comes from the FHIR definitions, never from the data: a repeating
  element is an array column whether the data carried one value or a thousand.
- **Choice elements** such as `value[x]` are stored as one field per type, named
  as in FHIR JSON (`valueString`, `valueQuantity`, and so on), in the place the
  choice element occupies.
- **Extensions on complex elements and resources** are stored inline, as an
  `extension` array of `Extension` structures within the element they extend,
  exactly as in FHIR JSON.

### Primitive types

| FHIR type                                                                    | Stored as           | Notes                                                                            |
| ---------------------------------------------------------------------------- | ------------------- | -------------------------------------------------------------------------------- |
| `boolean`                                                                    | `BOOLEAN`           |                                                                                  |
| `integer`, `unsignedInt`, `positiveInt`                                      | `INT32`             | Signed. See [Integers](#integers).                                               |
| `decimal`                                                                    | `BINARY` (`STRING`) | Text that is numerically equal to the source value. See [Decimals](#decimals).   |
| `date`, `dateTime`, `instant`, `time`                                        | `BINARY` (`STRING`) | Text, in the form the source gave it. An `instant` is text too, not a timestamp. |
| `string`, `code`, `id`, `uri`, `url`, `canonical`, `oid`, `uuid`, `markdown` | `BINARY` (`STRING`) |                                                                                  |
| `xhtml`                                                                      | `BINARY` (`STRING`) |                                                                                  |
| `base64Binary`                                                               | `BINARY`            | The bytes the base64 text encodes, with no logical type.                         |

### Integers

`unsignedInt` and `positiveInt` are stored as signed `INT32`, as `integer` is,
which is the type the specification gives them. The FHIR R4 range of both
types, up to 2,147,483,647, fits a signed `INT32`, so no value is lost. The
specification also requires a reader to accept them with the unsigned logical
type `INT(32, false)`, and Pathling reads such files. Spark reads that type as
`bigint`, so an `unsignedInt` or `positiveInt` element that is a `bigint` in
stored data is converted to an `int` as it is read, wherever it is in the
resource. This does not apply to a defined schema, nor to an `integer`.

A value above 2,147,483,647, which is beyond the FHIR range of both types,
becomes absent. No warning is logged for the conversion, even where a value
becomes absent. For example, a `Claim.item.sequence` stored as `4294967295` is
read as an item without a `sequence`.

Data read this way is written with `int` columns, so it can be appended to a
table that Pathling wrote. If the table is annotated, pass the data through
[`annotate`](#annotating-stored-data) before you append it, so that its rows do
not hold null for an annotation that they lack or that was
[left out](#annotations-that-cannot-be-used).

### Decimals

A decimal is stored as text, as the specification requires, but the text is
not necessarily the text the source used. Pathling reads a decimal from JSON as
a number and stores the text of that number, so the stored value is numerically equal to
the source but not lexically identical to it:

- trailing zeros are dropped (`1.50` is stored as `1.5`);
- exponent notation is normalised, and very small or very large values may be
  stored in exponent form (`0.0000001` is stored as `1.0E-7`);
- a value with more significant digits than a double-precision number holds
  loses the extra digits;
- a value beyond the range of a double is lost: `1e400` is stored as
  `Infinity` and `1e-400` as `0.0`, and `Infinity`, which is not a JSON number,
  is left out when the resource is written back to JSON, as described under
  [Writing decimals to JSON](#writing-decimals-to-json);
- the same value may be stored as `100` or as `100.0`, depending on the other
  decimal values read alongside it.

A decimal read from XML is stored as the text the source used.

If you query decimals directly, parse them as numbers rather than comparing
their text. Pathling's own queries compute with decimals at a precision of 38
and a scale of 8. They read a decimal's numeric annotation where it is stored
(see [Annotations](#annotations)), or otherwise decode the text to the value the
annotation would hold, so the text is rounded once, to eight fractional digits:
`0.123456495` gives `0.12345650`. A stored decimal whose magnitude, once rounded
to eight fractional digits, is 10^30 or more has no number in a query: it
exists and is counted, but is empty wherever a query computes with it, as an
[invalid value](#invalid-values) is.

### What is not stored

The following content is not stored. When it is encountered, it is dropped
silently.

- `contained` resources.
- A resource held inline by an element whose type is `Resource`, such as
  `Parameters.parameter.resource`.
- The `id` and `extension` of primitive elements, which FHIR JSON carries in a
  `_`-prefixed property beside the element (for example `_birthDate`), unless
  you ask for them to be stored, as described under
  [Ids and extensions of primitive elements](#ids-and-extensions-of-primitive-elements).
  The element's value is kept.

What is read from content that does not conform to the FHIR definitions is
described under [Conformance](#conformance).

### Ids and extensions of primitive elements

The `id` and `extension` of a primitive element can be stored, by turning on
the `store_primitive_metadata` option when the Pathling context is created
(`storePrimitiveMetadata` on the schema configuration in Java). They are then
stored in a structure beside the element, named after it with a `_` prefix
(for example `_birthDate`), holding the fields `id` and `extension`, and are
written back out to JSON and XML with the element. The option is off by
default, because the structure makes the stored data wider wherever the data
carries one.

For a repeated element, such as `HumanName.given`, the element and its
`_`-prefixed structure are arrays of the same length, aligned by position, as
they are in FHIR JSON: a value without an id or extensions has a null in the
structure's array, and an id or extensions without a value has a null in the
element's array. When the element is written back out, an array of the
element's values that holds only nulls is left out, as it is in FHIR JSON for
an element that carries only ids and extensions.

The option decides only what encoding stores. Writing resources out always
writes the ids and extensions the data holds, whatever the option is set to
when they are written.

Queries always read the ids and extensions of primitive elements that were
stored, so that FHIRPath can navigate to them, for example with
`birthDate.extension(...)` or `name.given.id`. Where they were not stored,
navigating to them gives an empty result. A primitive element is still
returned as its value alone; its ids and extensions are returned only where an
expression navigates to them. This is always the case, and there is no option
to turn it off.

The `_`-prefixed structure is also where the annotations of a primitive are
stored, so a table can carry it for a primitive whose ids and extensions were
not stored. It then holds only the annotations.

## Annotations

An annotation is a value that is derived from an element and stored with it,
so that a query can read it rather than compute it again. The specification
defines them as optional fields whose names begin with `__`. Encoding stores
three kinds, each of which is on by default and can be turned off when the
Pathling context is created:

| Kind      | Element                       | Fields                                        | Option                        |
| --------- | ----------------------------- | --------------------------------------------- | ----------------------------- |
| Numeric   | `decimal`                     | `__numeric`                                   | `enable_numeric_annotation`   |
| Range     | `date`, `dateTime`, `instant` | `__start`, `__end`                            | `enable_range_annotation`     |
| Canonical | `Quantity` and its profiles   | `__canonical_code`, `__canonical_value_exact` | `enable_canonical_annotation` |

The options are named in the Python and R form; in Java they are
`enableNumericAnnotation`, `enableRangeAnnotation` and
`enableCanonicalAnnotation` on the schema configuration.

- **Numeric.** The decimal's value as a `DECIMAL(38,8)`, the type the
  specification gives it: the stored text rounded to eight fractional digits,
  or null where the text is not a decimal or the rounded value has more than 30
  integer digits. A defined schema that includes the annotation declares it at
  this type. It is stored as the last field of the decimal's `_`-prefixed
  structure, for example `_factorOverride.__numeric`, where the specification
  places it. See
  [Rounding of the numeric annotation](#rounding-of-the-numeric-annotation).
- **Range.** The earliest and the latest instant that the precision of the value
  allows, as timestamps adjusted to UTC. `1980` has the range
  `1980-01-01T00:00:00Z` to `1980-12-31T23:59:59.999999Z`, and a value stated to
  the second or beyond is one instant, so both fields hold it. A time without a
  timezone is taken as UTC. They are stored as the last fields of the date's
  `_`-prefixed structure, for example `_birthDate.__start` and
  `_birthDate.__end`.
- **Canonical.** A quantity's unit code and value, converted to the base units
  of [UCUM](https://ucum.org/) from the value rounded to eight fractional
  digits, as the numeric annotation holds it: `__canonical_code` is the canonical unit code,
  and `__canonical_value_exact` is the value in that unit, as a structure of an
  unscaled `DECIMAL(38,0)` and a scale, so that quantities that differ by orders
  of magnitude stay distinct. They are stored as the last fields of the
  quantity's own structure, where the specification places them, and are null
  for a quantity whose unit UCUM cannot convert. As the
  specification requires, the value is rounded half away from zero to 38
  significant digits, and stored at the smallest scale that represents it and is
  not negative. Equal quantities in different units therefore have the same
  fields, except where a unit is extremely small, as described below: `37 Cel`,
  `98.6 [degF]` and `310.15 K` are all stored as a `value` of `31015` at a
  `scale` of 2. Both annotations are null where the canonical value has more
  than 38 integer digits.

    Pathling departs from the specification for two kinds of extreme quantity:
    - A logarithmic unit, such as `[pH]`, `B` or `Np`, with a number above 10,000
      in magnitude. Both annotations are null, and Pathling does not convert the
      quantity to another unit. The limit applies to the number in the unit
      without its prefix, so `1 MB` (a million bels) has no canonical value, and
      `-20000 dB` (-2,000 bels) has one.
    - A unit with a conversion factor below about 1e-62. Pathling carries a
      division to 100 decimal places, so the canonical value has fewer than 38
      correct digits, and is zero for a factor below 1e-100. For example,
      `1 /[ly]7` is stored as zero, and `1 '/[ly]4' = 1 '[ly]-4'` is false.

### Rounding of the numeric annotation

The numeric annotation is rounded to eight fractional digits, half away from
zero, as the specification requires. This is also what a cast from text to a
decimal does in Spark and in other SQL engines. For example, `1.123456785` is
annotated as `1.12345679`, and `-0.000000005` as `-0.00000001`.

### Timestamps

The range annotations are stored as `INT64` with the logical type
`TIMESTAMP(isAdjustedToUTC=true, MICROS)`, on the proleptic Gregorian calendar,
as the specification gives them. The Parquet, Delta and catalog sinks store
them this way whatever the session's `spark.sql.parquet.outputTimestampType`
setting is, and never change that setting on your session.

A plain Spark write, such as `dataset.write()` of a dataset that Pathling
returned, uses the session's setting instead. From a session at the default,
which writes timestamps as `INT96`, it stores the range annotations as `INT96`,
which does not comply with the specification. Use a Pathling sink to write data
that carries the range annotations.

Pathling uses range annotations that another tool stored as `INT96` or in
milliseconds, because Spark reads them as the same type. `INT96` values are
exact. In milliseconds, the end of a range loses its last 999 microseconds, so
the end of `2020-01-01` is read as `23:59:59.999` rather than `23:59:59.999999`.
A comparison of equal dates can then be empty instead of `true`: for an element
of `2020-01-01`, both `effective.ofType(dateTime) = @2020-01-01` and
`effective.ofType(dateTime) <= @2020-01-01` are empty. To get the right answers, pass the data through
[`annotate`](#annotating-stored-data) with `recompute_annotations` on. Without
that option `annotate` keeps the stored values.

### How queries use annotations

Whether a query reads an annotation is decided from the schema of the data,
never row by row. Where the schema carries an annotation, the query reads it in
every row; where it does not, the query computes the same value from the
element. Turning a kind off therefore makes the stored data narrower, and never
changes the answer to a query over data that Pathling encoded.

It follows that an annotation that is null where its element has a value is
read as null, and the element is then not matched by a comparison that reads
it. This happens in a table merged from annotated and unannotated data, such as
two Delta writes with different options, or Parquet files from another
producer read together with Pathling's: the schema carries the annotation, and
the rows that came without it hold null. Annotate such a table again with
`recompute_annotations` before querying it (see
[#2923](https://github.com/aehrc/pathling/issues/2923)).

### Annotations that cannot be used

An annotation is recognised by its name, its type and the element it annotates.
A field that has the name of an annotation but is not that annotation is left
out when stored data is read, at any depth, and a query computes the value from
the element instead. The values in the field are never used, so the query gives
the answer that it gives over data without the field:

| Stored field                                                                                  | What Pathling does                               |
| --------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| `__numeric` that is not a `DECIMAL(38,8)`                                                     | Leaves it out                                    |
| `__start` or `__end` that is not a `TIMESTAMP`                                                | Leaves it out                                    |
| `__canonical_code` that is not a `STRING`                                                     | Leaves out both canonical annotations            |
| `__canonical_value_exact` without its `value` or `scale`, or with one of them at another type | Leaves out both canonical annotations            |
| Only one of the two canonical annotations                                                     | Leaves it out                                    |
| `__canonical_value_exact` with its fields in another order, or with further fields            | Reads `value` and `scale` by name, and no others |

The two canonical annotations are used only together, because the canonical unit
is the producer's choice: a code from one producer beside a value that Pathling
computed could be wrong.

One warning is logged for each resource type of a source, naming the path of
every annotation left out, and is not repeated by later reads of that source:

```
Observation: dropped stored annotations that cannot be used, which queries compute instead; annotate the data before appending it to an annotated table: valueQuantity._value.__numeric
```

A structure that has no other field, such as a metadata group that holds only
such an annotation, is left out with it. The stored files are not changed. To
store the annotation again, pass the data through
[`annotate`](#annotating-stored-data) and write it.

Data that an annotation was left out of must also go through `annotate` before
it is appended to a table that carries the annotation. Otherwise the appended
rows hold null for it, and a query reads that null, as described under
[How queries use annotations](#how-queries-use-annotations): for a dropped
`__numeric`, `value.ofType(Quantity).value` is empty for those rows.

### Annotating stored data

Encoding annotates what it encodes. Writing resources and reading them for a
query do not add annotations. To annotate resources that were stored without
them, by another producer or with different options, pass them through the
`annotate` method of the Pathling context (`pathling_annotate` in R), which
applies the annotation options the context was created with:

- **Fill**, the default, computes an annotation only where the input does not
  carry it, and keeps the ones it does carry, including a null one.
- **Recompute** (`recompute_annotations`) computes every annotation of a kind
  that is on again, so that each one agrees with its element, whatever the input
  carried. Use it for a merged table and for annotations from a producer you do
  not trust.
- A field in the input that is
  [named as an annotation but cannot be used as it](#annotations-that-cannot-be-used)
  counts as one that the input does not carry: it is computed where its kind is
  on, and left out where its kind is off, whatever the options say.
- Any other annotation in the input of a kind that is turned off is left out,
  unless `keep_unrequested_annotations` is set, in which case it is kept
  unchanged.
- A field whose name marks it as an annotation, but which is not one that
  Pathling computes there, is kept unchanged, unless `drop_unknown_annotations`
  is set.
- A structure that is left without any fields is left out too.

A streaming dataset is encoded only with a schema, because a schema fitted to the
data cannot be fitted to a stream. Give the encode a schema, as described under
[Defined schemas](#defined-schemas), or encode each micro-batch of the stream
within `foreachBatch`, as shown in
[Streaming queries](../examples/streaming.md).

## Inferred schemas

Unless you give Pathling a schema, the schema is fitted to the data. This is by
design, not a defect. A table carries only the elements that the data
populates. This has two consequences for anyone reading the files
directly:

- A column you expect may be absent, because nothing in the data populated it.
  Absence means "not present in this dataset", never "not part of FHIR".
- The shape of a complex element reflects the data, so the same query over two
  datasets may see structures of different widths.

The types and cardinality of the elements that are present never vary with the
data, because they come from the FHIR definitions.

To get the same schema from every load, whatever the data populates, give the
read a schema of your own, as described under
[Defined schemas](#defined-schemas).

### Field order

Within every structure that Pathling writes, the fields appear in the order that
the FHIR definitions declare them, leaving out those that are absent. The fields
of a choice element follow the order of its types in the definitions. For an
open choice, such as the value of an extension, that is the order in which the
FHIR specification lists the types an extension value can take.

That order holds for each file as it is written, but not necessarily for a
schema assembled from several of them. When Spark merges the schemas of
differing Parquet files, and when a Delta table is widened to hold new columns,
a field that first appears later is placed at the end of its structure.

Reading stored data without a schema keeps the order in which its fields are
stored.

Field order is part of a Parquet or Spark structure type, and some operations
compare structures by position rather than by name. Do not assume that two
structures of the same FHIR type have the same fields in the same positions:
compare and combine them by field name.

## Defined schemas

A read can be given a schema for a resource type in place of the one fitted to
the data. A schema set maps resource type codes, such as `Patient`, to schemas,
and every data source takes one, as described under
[Defined schemas](./index.md#defined-schemas). Each resource type that the set
names is read with its schema, and every other resource type is read with a
schema fitted to its data, as it is without a set. An empty set is the same as
no set.

Encoding takes the schema of one resource type in the same way: `encode` and
`encode_bundle` take it as the `schema` argument, a `StructType` in Python and a
struct type's JSON form in R, and Java has `encodeWithSchema` and
`encodeBundleWithSchema`. An encode with a schema gives what a read with the
schema gives, and a stream encoded with a schema is a stream.

Every load given the same schema gives data with the same fields, in the same
order, whatever the data populates. Data loaded at different times can then be
appended to one table without widening it, and a query written against that
schema runs on every load.

### What a read with a schema gives

- The base schema of the data, which is its schema leaving out annotations, is
  the base schema of the given schema, with its fields in the order the given
  schema has them.
- An element that the schema names and the data lacks is present and null.
- Content that the schema has no field for is dropped, with no error. A schema
  that names only some elements therefore loses the others without warning. To
  keep everything your data might carry, give a wide schema: one that names
  every element the data could populate. Content that the FHIR definitions do
  not describe is dropped with the warning a read without a schema gives, except
  from a stream.
- The nullability of the given schema is ignored, and the data's own nullability
  passes through, including inside structures that the read rebuilds to drop,
  add or reorder their fields. Every field read from JSON, XML, NDJSON, bundles, a
  bulk export or Parquet files is nullable, while Delta tables, catalog tables and
  datasets keep the nullability they store. A field that only the schema has, and
  the data lacks, is nullable. One exception: where the read rebuilds a nullable
  structure, the fields inside it come out nullable even if the data marks them
  not nullable, because Spark makes any field reached through a nullable
  structure nullable.
- The field metadata of the given schema is not carried over.

For example, a Delta table of `Patient` resources whose `id` is `NOT NULL`,
read with a schema, keeps `id` as not nullable. The same resources read from
NDJSON with the same schema give `id` as nullable:

```
Delta:  |-- id: string (nullable = false)
NDJSON: |-- id: string (nullable = true)
```

A read of Parquet files, Delta tables, catalog tables or datasets compares the
stored schema with the given one, without reading any rows, and logs at debug
level the stored paths that the read drops, through the logger
`au.csiro.pathling.library.io.source.DefinedSchemaReads`. A read of NDJSON,
bundles in JSON or XML, or a bulk export, and an encode with a schema, of a
dataset or of a stream, would have to examine every resource to find what it
drops, so it drops content silently and logs nothing about it.

### Annotations and primitive metadata

[Annotation](#annotations) fields in the given schema are ignored. The data
carries the annotations that the options of the Pathling context turn on,
computed as they are for a read without a schema, and annotations stored with
the data are computed again rather than kept. An annotation that the given
schema lacks is placed last in its structure, and a `_`-prefixed structure that
holds only annotations is placed immediately after its primitive.

The [ids and extensions of primitive elements](#ids-and-extensions-of-primitive-elements)
follow the schema, whatever the `store_primitive_metadata` option is set to:
they are kept where the schema has a `_`-prefixed structure with fields for
them, and dropped where it does not.

A decimal read from JSON keeps about 17 significant digits, because it passes
through a double as in an ordinary JSON read. Read from XML, it keeps its text.

### Names that differ only in case

A Parquet or Delta file holding columns whose names differ only in case fails
to load with Spark's own `COLUMN_ALREADY_EXISTS` error, with or without a schema
set.

A read of JSON or XML without a schema drops a key or an element whose name
matches an element's only when case is ignored, at any depth and across the
resources of a batch, naming it in the warning, as described under
[The schema check](#the-schema-check).

A read of Parquet files, Delta tables, catalog tables or datasets, with or
without a schema, refuses data that has a field whose name differs only in case
from an element's, such as `name.Family`, because the definitions do not
describe it. The stored data is checked before any schema is applied, so a
structure that the schema omits is inspected too. The error names the resource
type and the stored field's path, for example:

```
Patient: name.Family: expected no field (not described by the definitions), found string
```

Merging resources into a Delta table that has a field whose name differs only
in case from a field of the resources fails too, with or without a schema set,
with an error naming the resource type and both paths.

### Writing data read with a schema

Sinks take no schema: they write the data a source gives them, with its schema.
Appending to a Delta table data that was read with the table's own schemas,
taken from the table by a context with the same annotation options, leaves the
table's schema unchanged. Appending data with any other schema widens the table
to hold both.

A merge replaces each matched resource in full. Merging data read with a
narrower schema than the table's therefore leaves null, in each resource it
matches, every element that the schema lacks, even where the earlier version of
the resource carried it.

### Taking a schema set from a sample

To build a schema set, read a sample of data that is representative of the
data you will load, without a schema, and take the schema set of the source
that reads it, with `schemas()` in Python, Java and Scala or `ds_schemas` in R.
Getting the set of NDJSON, bundles or XML reads the data to fit each schema to
it, while getting the set of stored data reads only the stored schemas. Use that
set for every later load, as shown under
[Defined schemas](./index.md#defined-schemas). An element that the sample does
not populate is not in its schema, so it is dropped from every later load that
carries it. Choose a sample that populates every element you need, or take the
schemas from data that has accumulated all of them, such as a Delta table that
earlier loads have widened.

### Saving a schema set

A schema set can be saved to a file and read back, so that every later load,
in any binding, uses the same set. The file holds one JSON object, which maps
each resource type code to the JSON form that Spark gives a struct type. Reading
the file keeps the order of its resource types. Reading refuses a file that is
not a JSON object, a value that is not a struct type, and a resource type that
appears more than once, naming the file or the resource type.

import Tabs from "@theme/Tabs";
import TabItem from "@theme/TabItem";

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import read_schemas, write_schemas

sample = pc.read.ndjson("/usr/share/staging/sample")
write_schemas(sample.schemas(), "/usr/share/schemas.json")

schemas = read_schemas("/usr/share/schemas.json")
data = pc.read.ndjson("/usr/share/staging/ndjson", schemas=schemas)
```

</TabItem>
<TabItem value="r" label="R">

```r
sc <- pathling_spark(pc)
sample <- pc %>% pathling_read_ndjson("/usr/share/staging/sample")
pathling_write_schemas(sc, ds_schemas(sample), "/usr/share/schemas.json")

schemas <- pathling_read_schemas(sc, "/usr/share/schemas.json")
data <- pc %>% pathling_read_ndjson("/usr/share/staging/ndjson", schemas = schemas)
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.SchemaSets
import java.nio.file.{Files, Path}

val sample = pc.read().ndjson("/usr/share/staging/sample")
Files.writeString(Path.of("/usr/share/schemas.json"), SchemaSets.toJson(sample.schemas()))

val schemas = SchemaSets.fromJson(Files.readString(Path.of("/usr/share/schemas.json")))
val data = pc.read().withSchemas(schemas).ndjson("/usr/share/staging/ndjson")
```

</TabItem>
<TabItem value="java" label="Java">

```java
QueryableDataSource sample = pc.read().ndjson("/usr/share/staging/sample");
Files.writeString(Path.of("/usr/share/schemas.json"), SchemaSets.toJson(sample.schemas()));

Map<String, StructType> schemas =
        SchemaSets.fromJson(Files.readString(Path.of("/usr/share/schemas.json")));
QueryableDataSource data = pc.read().withSchemas(schemas)
        .ndjson("/usr/share/staging/ndjson");
```

</TabItem>
</Tabs>

### Putting a schema set into canonical order

A read with a schema gives its fields in the order of the schema, and the set
of a source keeps the order in which the source stores its fields. The set of a
Parquet, Delta or catalog table source may therefore come back in another order
than the canonical one described under [Field order](#field-order), where its
files differ or the table has been widened.

To get canonical order, canonicalise the set with `canonical_schemas` on the
context in Python, `pathling_canonical_schemas` in R, or `canonicalSchemas` in
Java and Scala. Each schema in the set it returns has its fields in the order
that a read without a schema writes them, at every depth. Canonicalising reads
no data, and changes the set in these ways only:

- Each field keeps its nullability and metadata.
- A field that the FHIR definitions do not describe is left out.
- A schema that contradicts the definitions, such as an element of the wrong
  type or cardinality, is refused, with an error naming the resource type and
  the path of the element.

```python
schemas = pc.canonical_schemas(lake.schemas())
```

## Files within a table may differ

As new elements first appear in incoming data, later files carry columns that
earlier files do not. Read a directory of Parquet files with schema merging
enabled (in Spark, the `mergeSchema` option), so that every file's columns are
read. Pathling's own Parquet source does this by default. A Delta table records
its schema in its transaction log and needs nothing extra.

## Caution: unnesting a repeated element

If you write your own query that unnests a repeated element and projects only a
single field of it, and some files in the table lack that field, **the rows from
those files disappear silently**. There is no error, just fewer rows.

The cause lies in the Parquet reader rather than in the data. The reader
reconstructs the shape of an array from the fields it actually reads. A field
that is missing from a file carries nothing to reconstruct it from, so the array
reads as null in that file, and unnesting it yields no rows.

There are three ways to avoid this, in order of preference:

1. Project at least one field that every file carries, alongside the one you
   want. Any field that is present restores the shape of the array.
2. Unnest the whole element, and select its fields from the unnested rows.
3. Disable nested schema pruning for the query (in Spark,
   `spark.sql.optimizer.nestedSchemaPruning.enabled`). This is correct, but it
   reads every field of every structure the query touches.

Queries run through Pathling, including FHIRPath expressions and SQL on FHIR
views, are not affected.

## Round trip

For conformant input, encoding FHIR JSON with Pathling and writing it back out
as FHIR JSON returns an equal resource, where object key order is ignored, array
order is significant and numbers are compared by value. The exceptions are:

- the content listed under [What is not stored](#what-is-not-stored);
- the lexical form of decimals, and a decimal beyond the range of a double, as
  described under [Decimals](#decimals);
- whitespace within `base64Binary` values, which FHIR permits and which is lost
  when the value is decoded and encoded again.

Where dropped content was the only content of a structure, the structure may be
written as an empty object, so the output is not always conformant FHIR.

## Example

The following is the schema of a `Patient` table written by Pathling from a
small sample of synthetic patients, as Spark reports it. Only the elements that
the sample populates are present, and `multipleBirthBoolean` and
`deceasedDateTime` are the fields of choice elements that the sample uses.

The sample was encoded with the [annotations](#annotations) turned off. With
the default options, `birthDate` and `deceasedDateTime` are also followed by
`_birthDate` and `_deceasedDateTime` structures holding `__start` and `__end`,
and each `valueDecimal` by a `_valueDecimal` structure holding `__numeric`.

```
root
 |-- resourceType: string (nullable = true)
 |-- id: string (nullable = true)
 |-- text: struct (nullable = true)
 |    |-- status: string (nullable = true)
 |    |-- div: string (nullable = true)
 |-- extension: array (nullable = true)
 |    |-- element: struct (containsNull = true)
 |    |    |-- extension: array (nullable = true)
 |    |    |    |-- element: struct (containsNull = true)
 |    |    |    |    |-- url: string (nullable = true)
 |    |    |    |    |-- valueString: string (nullable = true)
 |    |    |    |    |-- valueCoding: struct (nullable = true)
 |    |    |    |    |    |-- system: string (nullable = true)
 |    |    |    |    |    |-- code: string (nullable = true)
 |    |    |    |    |    |-- display: string (nullable = true)
 |    |    |-- url: string (nullable = true)
 |    |    |-- valueCode: string (nullable = true)
 |    |    |-- valueDecimal: string (nullable = true)
 |    |    |-- valueString: string (nullable = true)
 |    |    |-- valueAddress: struct (nullable = true)
 |    |    |    |-- city: string (nullable = true)
 |    |    |    |-- state: string (nullable = true)
 |    |    |    |-- country: string (nullable = true)
 |-- identifier: array (nullable = true)
 |    |-- element: struct (containsNull = true)
 |    |    |-- type: struct (nullable = true)
 |    |    |    |-- coding: array (nullable = true)
 |    |    |    |    |-- element: struct (containsNull = true)
 |    |    |    |    |    |-- system: string (nullable = true)
 |    |    |    |    |    |-- code: string (nullable = true)
 |    |    |    |    |    |-- display: string (nullable = true)
 |    |    |    |-- text: string (nullable = true)
 |    |    |-- system: string (nullable = true)
 |    |    |-- value: string (nullable = true)
 |-- name: array (nullable = true)
 |    |-- element: struct (containsNull = true)
 |    |    |-- use: string (nullable = true)
 |    |    |-- family: string (nullable = true)
 |    |    |-- given: array (nullable = true)
 |    |    |    |-- element: string (containsNull = true)
 |    |    |-- prefix: array (nullable = true)
 |    |    |    |-- element: string (containsNull = true)
 |    |    |-- suffix: array (nullable = true)
 |    |    |    |-- element: string (containsNull = true)
 |-- telecom: array (nullable = true)
 |    |-- element: struct (containsNull = true)
 |    |    |-- system: string (nullable = true)
 |    |    |-- value: string (nullable = true)
 |    |    |-- use: string (nullable = true)
 |-- gender: string (nullable = true)
 |-- birthDate: string (nullable = true)
 |-- deceasedDateTime: string (nullable = true)
 |-- address: array (nullable = true)
 |    |-- element: struct (containsNull = true)
 |    |    |-- extension: array (nullable = true)
 |    |    |    |-- element: struct (containsNull = true)
 |    |    |    |    |-- extension: array (nullable = true)
 |    |    |    |    |    |-- element: struct (containsNull = true)
 |    |    |    |    |    |    |-- url: string (nullable = true)
 |    |    |    |    |    |    |-- valueDecimal: string (nullable = true)
 |    |    |    |    |-- url: string (nullable = true)
 |    |    |-- line: array (nullable = true)
 |    |    |    |-- element: string (containsNull = true)
 |    |    |-- city: string (nullable = true)
 |    |    |-- state: string (nullable = true)
 |    |    |-- postalCode: string (nullable = true)
 |    |    |-- country: string (nullable = true)
 |-- maritalStatus: struct (nullable = true)
 |    |-- coding: array (nullable = true)
 |    |    |-- element: struct (containsNull = true)
 |    |    |    |-- system: string (nullable = true)
 |    |    |    |-- code: string (nullable = true)
 |    |    |    |-- display: string (nullable = true)
 |    |-- text: string (nullable = true)
 |-- multipleBirthBoolean: boolean (nullable = true)
 |-- communication: array (nullable = true)
 |    |-- element: struct (containsNull = true)
 |    |    |-- language: struct (nullable = true)
 |    |    |    |-- coding: array (nullable = true)
 |    |    |    |    |-- element: struct (containsNull = true)
 |    |    |    |    |    |-- system: string (nullable = true)
 |    |    |    |    |    |-- code: string (nullable = true)
 |    |    |    |    |    |-- display: string (nullable = true)
 |    |    |    |-- text: string (nullable = true)
```

## The layout column

Every table in this layout carries a root column named `__pof_v1`, which says
that the table follows version 1 of the layout. It is a nullable boolean, and
every value is null. Pathling adds it to every dataset it produces by ingesting
FHIR JSON or XML, whatever the schema and the annotation settings, and it is
written and read like any other column. It is not an annotation, and it is left
out of the FHIR that Pathling writes as JSON or XML. A FHIR resource that has a
key of the same name has it reported as content the definitions do not describe.

The column is how Pathling, and any other tool that follows the Parquet on FHIR
specification, knows which layout a table is in. It is read from the schema
alone, so it identifies an empty table as well as a full one.

- **Reading** a table is refused, with an `UnsupportedLayoutException`, when it
  has no layout column, when its layout column is a version that this release
  does not support (`__pof_v2` or higher), when it has more than one layout
  column, or when it has a layout column and the `id_versioned` column of the
  [layout of earlier releases](#data-written-by-earlier-releases). A root field
  named `__pof_v1` that is not a boolean is not a layout column.
- **Writing** applies the same refusals to the table that an append or a merge
  adds to, and not to one that an `overwrite` replaces. In every save mode it
  also refuses data that has no layout column, such as the result of selecting
  a few columns from a dataset, so that Pathling never writes a table that
  other readers would refuse. Writing has no option that turns this off.
- **Datasets** passed in with the `datasets` method are checked only where the
  data source has a schema set that names their resource type, because reading
  them with it adds the layout column to a dataset that lacks it. Such a dataset
  is refused when it has a layout column of another version, more than one
  layout column, or a root `id_versioned`. A root `__pof_v1` that is not a
  boolean is not a layout column: it is kept at its own type, and refused when
  the data is written. The checks of the Parquet, Delta and managed table
  sources cannot be disabled.

### Tables written by pre-release builds

Tables written by pre-release builds of Pathling 11.0.0 have no layout column,
and so are refused. Re-import them from their source with this release. A
migration for such tables is to come.

## Data written by earlier releases

Earlier releases of Pathling stored resources in a different layout, which this
release does not read. That layout carries, among other differences, an
`id_versioned` column beside the resource `id`, a field identifier (`_fid`) in
every structure, a root-level `_extension` map, and decimals stored as a
fixed-point number with a `_scale` companion column. Data in that layout cannot
be upgraded in place: the change of decimal type is not one that a Parquet
dataset or a Delta table can absorb.

In this release:

- **Reading** such data through the Parquet, Delta or managed table data
  sources fails when a resource type is read, with a message naming the resource
  type, the layout detected and the remedy. The check reads only the schema
  that the read resolves anyway, so it adds no file access.
- **Writing** into such data fails in the same way when the write would add to
  it: an append to Parquet files, a Delta table or a managed table, or a merge
  into a Delta table or a managed table. The check is made for every resource
  type before anything is written, so a refused write leaves the target as it
  was, and never leaves a table holding both layouts.
  A write that replaces the existing data (the `overwrite` save mode) or skips
  it (the `ignore` save mode) is not refused. With the `error` save mode, the
  write fails anyway, because the target already holds data.

In Java and Scala, the refusal is an `UnsupportedLayoutException`, which
carries the resource type and the classification of its schema. It is not
reported as a fault of the caller's input, because the library cannot tell
whose data it is: an application that knows can report it as it sees fit.

Data in the earlier layout supplied as a Spark dataset of your own, such as one
built with the encoder of earlier releases, is refused with an
`UnsupportedLayoutException` when the data source has a
[schema set](./index.md#defined-schemas) that names its resource type. Without
one, it bypasses detection, and is refused by the
[schema check](#the-schema-check) instead, with an error that names a field the
definitions do not describe, such as `id_versioned`, rather than the earlier
layout. Move the data into the current layout, as described below.

Data is recognised as being in the earlier layout by the `id_versioned` column
at the root of its schema, when it has no [layout column](#the-layout-column).

### Migrating data in the earlier layout

There are two ways to move data into the layout this release reads.

1. **Re-import the data from its source** with this release, either into a new
   location or by overwriting the existing one. This is the better way wherever
   the original FHIR data still exists, because it loses nothing. Where the data
   is a directory of Parquet files that also holds files written by this
   release, the earlier files can be removed instead.
2. **Export the data with the legacy export**, and re-import the export. Use
   this where there is no source to re-import from. It loses whatever the
   earlier layout did not store, as listed below.

The legacy export is a separate component, published as the
`au.csiro.pathling:legacy-export` Maven artifact. It reads a Parquet or Delta
table in the earlier layout and writes its resources as FHIR NDJSON, which the
[NDJSON data source](./index.md#ndjson) reads directly. It is not part of the
Pathling library runtime, or of the Python and R libraries, so it is run on its
own.

The export is a command-line tool that runs as a Spark application. Spark is
provided by the environment it runs in. The `legacy-export` jar is passed to
`spark-submit`, and the jars of its runtime dependencies, which include the
`au.csiro.pathling:encoders` artifact of the same version, are put on the
classpath with `--jars`. A Delta table also needs Delta Lake, as the
`delta-spark` and `delta-storage` jars, where the Spark installation does not
provide it.

```bash
spark-submit --class au.csiro.pathling.legacy.LegacyExportCommand \
  --jars <runtime dependency jars> \
  legacy-export-<version>.jar <source> <parquet|delta> <output> \
  [--resource-type <type>]
```

- **The source** is one table, or a directory of tables such as a whole
  warehouse. A table holds the resource type that its name starts with, as in
  `Patient.parquet`, unless `--resource-type` names it.
- **The format** is `parquet` or `delta`.
- **The output** is a directory, into which a file named
  `<type>.<part>.ndjson` is written for each part of each table. An output that
  already holds files of a resource type is refused.

The command exits with status 0 when every table is exported, 1 when an export
fails and 2 when its arguments are wrong. A table that is not in the earlier
layout is refused, with a message saying why, as is a table holding a column
that the export would not read, such as a table of another resource type. A
table that mixes the two layouts, as appending new data to a table of the
earlier layout produces, is refused too: export a copy of it that holds only
the rows in the earlier layout, which are those with a non-null `id_versioned`.
When
a directory of tables fails part of the way through, the resource types already
exported are left in the output.

The export can also be called from Java or Scala, through the
`au.csiro.pathling.legacy.LegacyExport` class, to export a table or to convert a
dataset that has already been read.

Once the data has been exported, read the output directory with the NDJSON data
source and write it with any data sink, into a new location or by overwriting
the old one.

### What the legacy export loses

The export writes what the earlier layout stored, and the earlier encoder did
not store everything. What it dropped or changed when the data was written
cannot be recovered:

- **Decimals** were stored at a fixed scale of six, rounding half up. Digits
  beyond the sixth decimal place are lost. The original scale is kept up to six,
  so `1.50` is still exported as `1.50`. A decimal with more than 26 digits
  before the point was not stored at all.
- **Instants** were stored as timestamps. They are exported in UTC, to the
  millisecond, so the instant is the same but its offset and precision are lost.
- **Nesting** was bounded. An element nested within more elements of its own
  type than the encoder's nesting level, which was three by default in the
  Pathling library, was not stored. Extensions were not bounded in this way.
- **Extensions** were stored only where they were enabled, as they were by
  default in the Pathling library, and an extension's value only where its type
  was among the encoder's open types. An extension that carried only a value of
  another type is absent from the export.
- **Modifier extensions** were not stored.
- **The id and extensions of primitive elements** were not stored. The
  primitive's value is exported.
- **Contained resources** were not stored. A reference to one is exported, but
  resolves to nothing.
- **Value set expansions** were stored without the nested `contains` of
  `ValueSet.expansion.contains`.
- **Some resource types**, `Bundle`, `Parameters`, `StructureDefinition` and
  `StructureMap`, were never stored in the earlier layout.

The re-imported data is then subject to the limits of this layout, as any data
read from FHIR JSON is, as described under [What is not stored](#what-is-not-stored)
and [Round trip](#round-trip).
