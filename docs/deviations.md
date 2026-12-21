# Deviations

Accepted departures from a [principle](principles.md), an
[architecture decision](adr/) or an external specification. A departure is a
deviation when someone chose it; any other departure is a defect, and is an
issue labelled `bug` and
[`conformance`](https://github.com/aehrc/pathling/issues?q=is%3Aissue+label%3Aconformance)
that names the rule it departs from. To tell them apart, ask whether a change
that removes the behaviour could be merged without revisiting any decision. If
it could, the behaviour is a defect. If it could not, it is a deviation, of one
of two kinds:

- **A cost of an ADR**: a consequence of a design decision, accepted when the
  decision was. Its entry names the ADR under **Cost of**, and the ADR lists
  it under its consequences, with the options it rejected and what would
  reassess it under **Revisit when**. Removing the cost means reassessing the
  ADR.
- **Accepted on its own**: a behaviour chosen for itself, with its reason under
  **Why**, and under **Revisit when** the events that would prompt a review of
  it.

Every deviation has one issue, labelled
[`deviation`](https://github.com/aehrc/pathling/issues?q=is%3Aissue+label%3Adeviation),
and its entry links it under **Issue**. A report of the behaviour as a bug is
closed as a duplicate of that issue, so that the cases and votes of everyone it
affects collect in one place. That demand is evidence for a review: of the ADR,
for a cost of one, or of the deviation itself.

A defect that is agreed becomes a deviation: its issue is relabelled from `bug`
and `conformance` to `deviation`, and becomes the deviation's issue. A deviation
that is no longer agreed, but is not fixed, becomes a defect: its entry is
deleted, and its issue is relabelled the other way.

The rule a deviation departs from does not mention it, so that a change to the
rule and a change to its exceptions are seen apart. A deviation ends when the
behaviour is fixed, and is then deleted, or when the rule is amended to allow
it. Either way, its issue is closed.

Each entry names the rule, shows the behaviour on a concrete input beside what
the rule would give, and says why it is accepted: under **Cost of**, the ADR
whose cost it is, or under **Why**, its own reason, with **Revisit when**. It
links its issue under **Issue**. An entry does not name the tests that hold it, since a deviation can be agreed when a
specification is written, before any test exists. Tests and exclusions that
rely on a deviation cite its id instead. Where a deviation breaks a law a
reader would expect beyond the rule it departs from, its entry says so under
**Surprising**.

A deviation's id is not reused. DEV-6, on metadata groups beyond a primitive's
values, was briefly a ruling and is now DEV-13.
DEV-1, DEV-2 and DEV-4, on a read with a defined schema that did not check its
input, were resolved on 2026-12-10: a batch read with a defined schema is now
checked as one without, and a stream is covered by
[ADR-0010](adr/0010-pathling-is-not-a-fhir-validator.md). DEV-5, on an empty
string beside numbers failing a read as it ran, was resolved the same day: a
value that does not fit its field is absent in every read. DEV-7, DEV-14 and
DEV-15, which no decision accepts, became defects the same day:
[#3123](https://github.com/aehrc/pathling/issues/3123) (`{}` in JSON output),
[#3119](https://github.com/aehrc/pathling/issues/3119) (`""` in a stored table)
and [#3117](https://github.com/aehrc/pathling/issues/3117) (a view's decimal
constant that does not fit). DEV-9, on an empty structure existing where its
field has content elsewhere, became the defect
[#3118](https://github.com/aehrc/pathling/issues/3118) the same day, and DEV-17,
on a JSON read with a defined schema skipping the input check, ended when
[ADR-0010](adr/0010-pathling-is-not-a-fhir-validator.md) was amended to allow
it.

Not yet collected here: the deviations
listed in the Parquet on FHIR
[storage contract](../specs/001-parquet-on-fhir/contracts/storage-layout.md),
and the other exceptions of spec 2884's FR-002.

## DEV-3. A string field keeps any JSON value as its JSON text

**Departs from:** [ADR-0010](adr/0010-pathling-is-not-a-fhir-validator.md), which fails a value of the wrong JSON type or shape
as a structure failure, and FHIR JSON.

**Example:** two Patients, the second with an array where FHIR has a single
string:

```json
"name": [{"family": "Smith"}]
"name": [{"family": ["A", "B"]}]
```

`family` is stored as `Smith` and as the text `["A","B"]`. This happens with a
defined schema that declares `family` as a string, and without one, because
Spark infers a string where other rows hold strings.

**Cost of:** [ADR-0014](adr/0014-ingest-uses-sparks-readers.md). Spark's JSON reader keeps any JSON value in a string
field as its text.

**Issue:** [#3130](https://github.com/aehrc/pathling/issues/3130).

## DEV-8. A leap second is read as the second before it

**Departs from:** FHIRPath, whose `Time` runs from `@T00:00:00.000` to
`@T23:59:59.999`, so that neither a FHIR `time` of `23:59:60` nor the String
`'23:59:60'` has a System value; and
spec 2884 FR-015, under which `toString()` gives the System value, not the
stored text.

**Example:** with times stored as `23:59:59` and `23:59:60`, the second converts
to `23:59:59`, so the two are equal and count as one. In the expression, `times` stands for
`component.value.ofType(time)`:

```fhirpath
times.distinct().count()    // 1
```

A single time stored as `23:59:60` still gives its stored text:

```fhirpath
value.ofType(time).toString()    // '23:59:60'
```

A String with a leap second converts the same way:

```fhirpath
'23:59:60'.toTime() = @T23:59:59    // true
```

**Surprising:** two equal values convert to different text.

**Why:** FHIR's `time` allows second 60, and a `dateTime` with one is already
read as the second before it, so a time is read the same way, rather than as
invalid. `toString()` keeps the stored text, as it does for every stored value,
so the leap second the data recorded is not lost (spec 2884, R37). A String
converted by `toTime()` is read the same way, so the reading does not depend on
where the text came from (spec 3088, R5).

**Revisit when:** FHIRPath or FHIR defines what a leap second in a `time` converts to.

**Issue:** [#3131](https://github.com/aehrc/pathling/issues/3131).

## DEV-10. Some JSON that is not one object per line is read

**Departs from:** [ADR-0010](adr/0010-pathling-is-not-a-fhir-validator.md), under which input that is not well-formed JSON
fails the read, and level 1 of
[conformance](conformance.md#conformance-levels), one object per line.

**Example:** a line with text after its object, and a line holding an array:

```text
{"resourceType": "Patient", "id": "a"} trailing
[{"resourceType": "Patient", "id": "a"}, {"resourceType": "Patient", "id": "b"}]
```

The first is read as Patient `a`, and the text after it is ignored. The second
is read as two Patients, except from a dataset of documents read with a defined
schema, which fails on it because the document is not a JSON object.

**Cost of:** [ADR-0014](adr/0014-ingest-uses-sparks-readers.md). Spark's JSON reader accepts both, whatever the parse
mode.

**Issue:** [#3132](https://github.com/aehrc/pathling/issues/3132).

## DEV-11. A stored annotation at the legacy decimal type is accepted without a layout column

**Departs from:** [ADR-0010](adr/0010-pathling-is-not-a-fhir-validator.md), under which a stored schema must have exactly the
layout's types.

**Example:** in a schema without a layout column, a stored `__numeric`
annotation of type `DECIMAL(38,6)`, where the layout gives `DECIMAL(38,8)`,
passes the check, and is widened to `DECIMAL(38,8)` as it is read. Such a schema
reaches the check only through `datasets()`: every source refuses a stored table
without a layout column before the check runs, and every sink that stores the
layout refuses to write one. A schema with a layout column and the same
annotation fails the check.

**Why:** pre-release 11.0.0 builds wrote annotations at that type, and internal
test environments still hold them (spec 2884, R35).

**Revisit when:** the internal test environments no longer hold data from pre-release builds, or
the migration of such data ([#3161](https://github.com/aehrc/pathling/issues/3161)) is settled.

**Issue:** [#3133](https://github.com/aehrc/pathling/issues/3133).

## DEV-12. An integer of more than 38 digits fails its resource type

**Departs from:** [ADR-0010](adr/0010-pathling-is-not-a-fhir-validator.md), under which a value invalid at level 4 does not fail
the read, and [ADR-0012](adr/0012-what-pathling-makes-of-data-fhir-forbids.md), under which a native value its type cannot hold is
absent.

**Example:** an integer far beyond FHIR's 32-bit range:

```json
"multipleBirthInteger": 1000000000000000000000000000000000000000
```

Spark infers it as `double`, as no decimal type holds it, and the check fails
the resource type as it does for `1.0`. An integer of up to 38 digits is
inferred as a decimal of scale 0, and is absent.

**Cost of:** [ADR-0014](adr/0014-ingest-uses-sparks-readers.md). Spark's inference gives the field a type a correctly
encoded integer cannot otherwise have, and accepting `double` would also
accept `1.0`, which breaks an integer's JSON form.

**Issue:** [#3134](https://github.com/aehrc/pathling/issues/3134).

## DEV-13. A primitive's metadata groups are kept beyond its values

**Departs from:** Parquet on FHIR, under which a repeating primitive's `_x`
list has the same length as its list of values `x`.

**Example:** the source carries one value and three metadata groups, which FHIR
JSON forbids:

```json
"given": ["Ann"],
"_given": [null, {"id": "g1"}, {"extension": [...]}]
```

The table stores one value in `given` and three groups in `_given`.

**Surprising:** a reader that pairs `x` with `_x` by position finds groups
with no value beside them.

**Why:** dropping the groups beyond the values would lose ids and extensions
the source carried, and conformant input is unaffected.

**Revisit when:** Parquet on FHIR states whether a primitive's `_x` list may be longer than `x`.

**Issue:** [#3135](https://github.com/aehrc/pathling/issues/3135).

## DEV-16. Decimal arithmetic keeps fewer than eight fractional digits

**Departs from:** [FHIRPath's Decimal type](https://hl7.org/fhirpath/#decimal),
whose step size of 10^-8 an implementation must provide at least.

**Example:**

```fhirpath
0.00000001 + 0    // 0, where FHIRPath gives 0.00000001
1.2 / 1.8         // 0.666667, where FHIRPath gives 0.66666667
```

With a decimal operand, `+` and `-` keep seven fractional digits, and `*` and
`/` keep six, rounded half away from zero; `mod` keeps eight. The division of two
integers keeps eight (`1 / 3` is `0.33333333`).

**Surprising:**

- `x + 0 = x` and `x * 1 = x` are false where `x` has a nonzero seventh or
  eighth fractional digit.
- A column computed from a value can disagree with the value in its last
  digits.

**Cost of:** [ADR-0016](adr/0016-decimal-arithmetic-uses-sparks-operators.md). Spark's decimal operators reduce the scale of a result
that would need more than 38 digits, to six places at least.

**Issue:** [#3136](https://github.com/aehrc/pathling/issues/3136).

## DEV-18. With partial results off, a value that does not fit inside an array or structure empties the element holding it and those after it

**Departs from:** [ADR-0012](adr/0012-what-pathling-makes-of-data-fhir-forbids.md), under which a value that does not fit its field is
absent, and only that value.

**Example:** a Patient with two names, the second with a number where FHIR has
an array of strings:

```json
{
    "resourceType": "Patient",
    "id": "p1",
    "name": [
        { "family": "Smith", "given": ["Ann"] },
        { "family": "Jones", "given": 5 }
    ]
}
```

With the session setting `spark.sql.json.enablePartialResults` on, Spark's
default, `name` is read as `[{Smith, [Ann]}, {Jones, null}]`. With it off,
`name` is absent, and both names are lost. Every element after `name` in the
document is lost too, so a `gender` that followed it would be absent. Where the
value comes first, before `resourceType` and `id`, those are lost as well, and
the resource is read with every element absent. A value that does not fit at the top
level, such as `"multipleBirthInteger": "x"`, is absent on its own, as
ADR-0012 says.

**Surprising:**

- The same data and defined schema give a different result on a session set
  the other way, as principle 3 rules out for ANSI mode.

**Why:** the owner accepted it rather than check or set the session setting,
which is the user's. Pathling does not set or check it, and it is to be
documented for users with the JSON read.

**Revisit when:** Spark changes the default of `spark.sql.json.enablePartialResults`, or ingest stops using Spark's JSON reader ([#2883](https://github.com/aehrc/pathling/issues/2883)).

**Issue:** [#3137](https://github.com/aehrc/pathling/issues/3137).

## DEV-19. An integer or decimal FHIR forbids can be read as a value

**Departs from:** [ADR-0012](adr/0012-what-pathling-makes-of-data-fhir-forbids.md), under which an invalid value has no System
value, and the grammars FHIR gives
[integer and decimal](https://hl7.org/fhir/R4/datatypes.html#primitive).

**Example:** XML whose values FHIR forbids:

```xml
<multipleBirthInteger value="05"/>
<valueDecimal value=".5"/>
```

`multipleBirthInteger` is stored as `5`. The decimal is stored as the text
`.5`, its System value is `0.5`, and it is written to JSON as `0.5`. Text Spark
cannot read is absent, as `1.0` for an integer is, and a decimal whose text
Spark cannot read has no System value.

Spark reads as an integer digits with leading zeros or surrounding whitespace,
and as a decimal any text Java's `BigDecimal` reads once trimmed, such as `5.`,
`+1.5` and `01.5`. The same applies to the text of a decimal in a stored table
written by another tool. JSON input is not affected, since JSON's own grammar
types its values.

**Surprising:**

- An integer that FHIR forbids becomes a valid value, so the text it was read
  from cannot be recovered, and writing it back repairs it.

**Cost of:** [ADR-0015](adr/0015-values-are-converted-with-sparks-casts.md). Values are read with Spark's `try_cast`, which is more
lenient than FHIR's grammars.

**Issue:** [#3138](https://github.com/aehrc/pathling/issues/3138).

## DEV-20. A string FHIRPath cannot convert to a decimal or a boolean can convert

**Departs from:** [FHIRPath's conversion of a String](https://hl7.org/fhirpath/#todecimal--decimal),
which gives a Decimal only for text matching `(\+|-)?\d+(\.\d+)?`, and a
Boolean only for `true`, `t`, `yes`, `y`, `1`, `1.0` and their `false`
counterparts, in any case.

**Example:**

```fhirpath
' 1.5'.toDecimal()     // 1.5, where FHIRPath gives empty
'.5'.toDecimal()       // 0.5, where FHIRPath gives empty
'1e3'.toDecimal()      // 1000, where FHIRPath gives empty
' yes'.toBoolean()     // true, where FHIRPath gives empty
```

The same holds for a FHIR `string` value, such as `Observation.valueString`,
as for a literal.

**Cost of:** [ADR-0015](adr/0015-values-are-converted-with-sparks-casts.md). The conversions use Spark's `try_cast`, which is more
lenient than FHIRPath's grammar.

**Issue:** [#3139](https://github.com/aehrc/pathling/issues/3139).
