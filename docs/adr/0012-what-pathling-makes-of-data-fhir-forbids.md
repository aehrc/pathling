# What Pathling makes of data FHIR forbids

ADR-0010 decides when a read fails. Content that FHIR JSON forbids, at level 2
of [conformance](../conformance.md#conformance-levels), and a value invalid at
level 4 do not fail it. This decision is what that content means, and that a
query never fails on it, wherever it was stored from: Pathling's own reads, or
a Parquet on FHIR table written by someone else. Where Parquet on FHIR does not
say otherwise, it gives every field "the name, the cardinality and the meaning
that FHIR JSON gives it", so the same rules apply to both. Content FHIR XML
forbids is outside this decision.

The two levels are read differently. Content the encoding forbids carries no
FHIR content, so it is absent, whatever the other records hold. An invalid
value is FHIR content with a bad value, so it is present, and has no System
value.

## Content the encoding forbids

FHIR JSON forbids `null` outside a primitive's array, `[]`, `{}` and `""`. In
JSON input and in stored tables, whatever the other records in the same read
hold:

- a singular `null`, `[]`, `{}` and `""` are absent;
- a `null` in an array, of a primitive or of a structure, is not an item,
  unless it is a primitive's and the metadata group at its position, in the `_`
  array, holds an `id` or extensions; a group with neither, such as `{}` or
  `{"extension": []}`, backs nothing.

For example, each of these Patients has no marital status and no family name,
whether or not other Patients read with it have them:

```json
{"resourceType": "Patient", "id": "p1", "maritalStatus": {}}
{"resourceType": "Patient", "id": "p2", "name": [{"family": ""}]}
```

```fhirpath
maritalStatus.exists()    // false
name.family.exists()      // false
```

A null that nothing backs is not an item, and the items after it move up:

```json
"given": ["Ann", null, "Peter"]
```

```fhirpath
given.count()    // 2
given[1]         // 'Peter'
```

The same holds for a structure:

```json
"name": [{"family": "A"}, null]
```

```fhirpath
name.count()    // 1
```

A null that an extension backs is an item with no value, where the metadata is
stored:

```json
"given": [null, "Bob"],
"_given": [{"extension": [...]}, null]
```

```fhirpath
given.count()    // 2
given[1]         // 'Bob'
```

## An invalid value

An invalid value is the text of a parsed-text type, `date`, `dateTime`,
`instant`, `time` or `decimal`, that does not parse, such as a `birthDate` of
`2020-02-30` or a decimal of `abc`. Other values invalid at
level 4, such as a `positiveInt` of `0` or a `code` of `" male"`, have a System
value, and are ordinary values. A native value that its stored type cannot
hold, such as an integer beyond `INT`, cannot be stored, and is absent.

FHIRPath's [FHIR binding](https://hl7.org/fhir/fhirpath.html) draws the line
for the engine. A FHIR primitive, such as `FHIR.decimal`, is not a System
primitive: it specializes `FHIR.Element`, with an `id`, extensions and a value,
and the engine converts it to its System type, such as `System.Decimal`, by the
binding's mapping, "when they are used in expressions". Everything FHIRPath
does with the FHIR primitive itself, it does with the element; everything it
does with the System primitive, it does with the converted value.

An invalid value is a FHIR primitive whose value has no System value. As a FHIR
primitive it is like any other: it exists, is counted, keeps its position, and
carries its `id` and extensions. Where FHIRPath converts it to its System type,
the conversion gives empty. A query never fails on it.

For example, take an Observation whose components' decimals are stored as `abc`
and `1.5`. In the expressions, `decimals` stands for
`component.value.ofType(Quantity).value`.

An operation that converts a single item, such as `toString()`, `>` or `+`,
fails, as it would for any two items, because the singleton check counts FHIR
primitives before any is converted. Equality compares the two items with one,
and so is false. A union with a System value converts each item, and `abc`
gives empty, so it drops out:

```fhirpath
decimals.toString()        // error: two items
decimals > 1               // error: two items
decimals = 1.5             // false
(decimals | 2.0).count()   // 2
```

Membership follows the side the invalid value is on, as FHIRPath defines `in`
and `contains` over the converted values. On the item side, it makes the test
empty. On the collection side, it matches nothing, and the valid items still
match. With `birthDate` stored as `2020-02-30`, and the decimals above:

```fhirpath
birthDate in (@2020-01-01 | @2000-01-01)    // empty
@2000-01-01 in birthDate                    // false
1.5 in decimals                             // true
```

Out of scope: the errors FHIRPath requires on valid data, such as a single-item
function given several items, follow the FHIRPath specification and fail as the
query runs.

## Considered options

- **Keep every position of a primitive's array**, a `null` included. Rejected:
  it needs a change to how the engine represents items out of proportion to
  the benefit for data FHIR forbids, and a bare `null` has no FHIR content to
  keep.
- **Keep `{}` as a structure and `""` as text where other records give the
  field content.** Rejected: neither carries FHIR content, and whether it
  exists would then depend on the other records read with it, since a field
  that holds only forbidden content in every record has no type to keep it at.
- **Fail the query on a value, as SQL's ANSI mode does.** Rejected: one invalid
  value in a large dataset would fail every query that reads it, and an
  analytical system cannot have the value corrected at its source. Spark's
  non-ANSI casts, `try_cast`, and FHIRPath's own conversion functions, which
  return empty, make the same choice.
- **Treat an invalid value as absent**, converting each FHIR primitive to its
  System type as it is read, so that an invalid one is not counted and has no
  position. Rejected: it removes the distinction the FHIR binding makes, and
  whether an expression is valid, and which item an index picks, would then
  depend on whether a value happens to parse.
- **Expose an invalid value as its text.** Rejected: a FHIR primitive would
  then convert to a System type other than the one the binding maps it to, and
  the result of an expression would depend on the data rather than on the
  definitions (ADR-0005).

## Consequences

Reading an invalid value as empty is a silent loss, accepted as Spark's non-ANSI
casts accept it (see "No invisible loss" in
[conformance](../conformance.md#no-invisible-loss)). For example, a Patient
with `birthDate` stored as `2020-02-30` is not selected by a filter on the
date, and nothing says so:

```fhirpath
birthDate < @2021-01-01    // empty, so the Patient is filtered out
```

## Surprising consequences

Laws that hold over valid data, and that the content this decision covers
breaks. Each follows from the decision; none is a defect.

**The same source gives a different count with and without its metadata.** A
null that an extension backs is an item only where the metadata is stored, so
for the last example of the first section:

```fhirpath
given.count()    // 2 with the metadata stored, 1 without it
given[0]         // the item with no value, or 'Bob'
```

**An index is not a position in the source.** In the second example of the
first section, `Peter` is at position 2 of the array, but is `given[1]`.

The remaining examples use a Patient with `birthDate` stored as `2020-02-30`,
and the Observation above, with `decimals` stored as `abc` and `1.5`.

**An element that exists is not equal to itself.** Equality converts both
sides, and each gives empty:

```fhirpath
birthDate.exists()       // true
birthDate = birthDate    // empty, not true
```

**A value that exists falls on neither side of a comparison.** For any valid
full date, one side or the other is true. So the Patients that have a
`birthDate` are not the union of those before and those from a date:

```fhirpath
birthDate < @2020-01-01 or birthDate >= @2020-01-01    // empty, not true
```

**Stored text is not in its own conversion.** The text that was stored converts
to nothing, so it cannot be found in the result:

```fhirpath
'2020-02-30' in birthDate.toString()    // false
```

**Adding a new value does not add an item.** `2.0` is not in the collection,
yet the union with it is no larger, because `abc` drops out:

```fhirpath
decimals.count()             // 2
2.0 in decimals              // false
(decimals | 2.0).count()     // 2, not 3
```

**Counting before and after conversion differ.** Each item converts on its
own, and `abc` gives empty:

```fhirpath
decimals.count()                      // 2
decimals.select(toString()).count()   // 1
```
