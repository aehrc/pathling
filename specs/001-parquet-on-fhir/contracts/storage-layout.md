# Contract: Storage layout

The contract for anyone reading Pathling-written Parquet or Delta files
directly, with their own SQL or another Parquet on FHIR implementation. This
replaces the published schema documentation at
`site/docs/libraries/io/schema.md`.

## Conformance

Files conform to the [Parquet on FHIR](https://github.com/aehrc/parquet-on-fhir)
specification, which requires that `resourceType` and the layout column be
present and states that a consuming application SHALL tolerate the absence of
any other field.

How Pathling stores each area the specification covers. A row marked **Deviation** departs from the
specification; every other row is permitted by it:

| Area                                  | What Pathling does                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| ------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Layout column                         | A root `__pof_v1`, a nullable boolean, which Pathling's ingest adds to every dataset with every value null, so that every table Pathling writes carries it, as the specification requires. Detection identifies the layout by it alone, and refuses a table without one, with a version this release does not support, with more than one, or with one beside the legacy layout's root `id_versioned`. See [The layout column](#the-layout-column).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Decimals                              | Text plus a numeric annotation, `_x.__numeric`, in the decimal's metadata group, where the specification places it, at the specification's `DECIMAL(38,8)`. The text is numerically equal to the source, not in the source's lexical form (decision 68), except where JSON ingest reads it through a double: digits beyond a double's precision are lost, so `0.1234567890123456789` is stored as `0.12345678901234568`, which the guarantee below does not cover, and a decimal beyond a double's range is stored as the next row records. The text is the stored value, which egress writes. The annotation rounds a halfway value away from zero, as the specification does since it adopted that rule (aehrc/parquet-on-fhir#17, #18). The engine's System.Decimal is the annotation's type, so it reads the annotation unchanged (tickets 13 and 41, #2893, ADR-0009).                                                                                                                                                                                                                                                                                                                                       |
| Decimals beyond the range of a double | **Deviation.** JSON ingest reads a decimal through a double, so a decimal beyond its range is stored as the text `Infinity`, which has no `__numeric`, and one too small for it as `0.0`: `1e400` and `1e-400` are stored as `Infinity` and `0.0`, where the specification requires stored text to comply with the FHIR data types and to keep the value (spec 2884, FR-010a). XML ingest keeps the text, and so does `io`'s read of a JSON file path under a defined schema, which parses a decimal as text (FR-017, R28). A dataset of JSON documents read with a defined schema parses the decimal through a double into a text field, which keeps it as JSON text: `1e400` is stored as `"Infinity"`, quotes included.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Zero with more than 38 integer digits | **Deviation.** A decimal whose value is zero but whose text has more than 38 integer digits, such as `0E+40`, has no `__numeric` and no canonical annotations, following Spark's cast of text to `decimal(38,8)`, which gives null for it. The specification gives it the annotation `0`. Spark fixes this in SPARK-60118, so the deviation ends when a Spark version with that fix is adopted. See [The decimal annotation](#the-decimal-annotation).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| Primitive ids and extensions          | The specification's `_field` groups.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `unsignedInt` and `positiveInt`       | Stored as signed `INT32`, Spark's `IntegerType`, as `integer` is, which is the type the specification gives them: it gives both `INT(32, true)`, and requires a consumer to accept `INT(32, false)` too (decision 155). Pathling reads such data: Spark reads that type as `bigint`, which the stored schema check accepts for these two types (spec 2884, FR-007).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Extensions on complex elements        | Inline `extension` groups.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Date ranges                           | The specification's start and end annotations, `_x.__start` and `_x.__end`, in the date's metadata group, on `date`, `dateTime` and `instant`, as `int64` with `TIMESTAMP(isAdjustedToUTC=true, MICROS)` on the proleptic Gregorian calendar, as the specification gives them. A Spark session that Pathling did not build writes timestamps as its own `spark.sql.parquet.outputTimestampType` says, `int96` by default, so Pathling's sinks refuse to write the bounds from such a session unless it is set to `TIMESTAMP_MICROS` (decision 138). See [The date range annotations](#the-date-range-annotations).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Quantity canonicalisation             | The specification's `__canonical_code` and `__canonical_value_exact`, flat inside the quantity's structure, with `value` a `DECIMAL(38,0)` and `scale` a signed `INT32`, carrying the canonicalised unit code with the value (decision 149). Present **from M5**: the layout ships annotation-free at the flip and each annotation kind lands afterwards (FR-021, decision 50). **Deviation.** The specification gives every canonical value its smallest scale and, where it has more than 38 significant digits, rounds it to 38. Pathling stores the value the UCUM library computes, rounded half away from zero to 38 significant digits only where it has more, and with a scale that is never negative. A conversion with an offset keeps trailing zeros, so `37 Cel` and `98.6 [degF]` are stored as `value` 31015000000000000000000 at `scale` 20, where `310.15 K` is 31015 at scale 2, as the specification gives all three. A conversion whose result does not terminate is carried to 20 fractional digits, so `1 [degF]` is 25592777777777777777778 at scale 20, where the specification gives 38 significant digits at scale 35. Equal canonical values can therefore be stored as unequal fields. |
| Invalid values                        | **Deviation.** The text of a primitive is stored as received and is not checked against its FHIR data type, where the specification requires stored text to comply with the FHIR data types. A `decimal`, `date`, `dateTime`, `instant` or `time` whose text does not parse is stored with null annotations. Such a value exists and is counted, and is empty wherever it is converted (spec 2884, FR-012, R10). A decimal whose text FHIR's grammar forbids but which Spark's safe cast reads, such as ` 1.5`, `+1` or `1.` in XML, is read as a number and has a non-null `__numeric` (FR-022). A text-only type, such as `string`, `code`, `id` or `uri`, is stored as received, except the empty string `""`, which no FHIR string allows: JSON and XML ingest read it as absent, whatever the rest of the batch holds (ADR-0012, FR-009), though a table another producer writes can hold it (#3119). Beside numeric or boolean content in other rows of a JSON batch, the field is inferred as that type, so the check fails where the element does not accept it (FR-004). A consumer must not assume that stored text is valid, nor that a non-null annotation means that it is.                          |
| JSON values of another type           | **Deviation.** Where a singular primitive is stored as text, a JSON array, object or number in its place is stored as its JSON text: under a defined schema, and in a batch without one where other rows hold a string there, so that the inferred column is text. `"family": ["A", "B"]` is stored as the text `["A","B"]`, where the specification gives a field the cardinality and meaning that FHIR JSON gives it (spec 2884, FR-008, FR-022).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Two values of one choice element      | **Deviation.** Where a resource holds two or more types of one choice element, such as `valueString` beside `valueBoolean`, each is stored in its own field, where FHIR JSON gives the element at most one value (spec 2884, FR-022).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Unequal primitive list lengths        | **Deviation.** Where the source carries more ids and extensions of a repeating primitive than values, as in `given: ["Ann"]` beside `_given: [null, {"id": "g2"}]`, which is not conformant FHIR, the metadata group list `_x` is stored longer than the value list `x`, so that no id or extension is lost (spec 2884, FR-014). This departs from the specification's rule that the two lists have the same length ([DEV-13](../../../docs/deviations.md#dev-13-a-primitives-metadata-groups-are-kept-beyond-its-values)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `contained`                           | Not represented. Dropped silently (FR-006).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `Bundle`                              | Never stored as a resource type. Accepted as a transport carrier and exploded to per-type tables.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |

### The decimal annotation

A decimal carries `__numeric` as the last field of its metadata group `_x`,
after `id` and `extension`: `_factorOverride.__numeric`,
`position._latitude.__numeric`, `valueQuantity._value.__numeric`. The group is
stored for the annotation even where the decimal has no id or extension. This
is where the specification places it.

| Element                 | Field                         | Parquet                    | Logical type    |
| ----------------------- | ----------------------------- | -------------------------- | --------------- |
| A `decimal` element `x` | `_x.__numeric`                | `fixed_len_byte_array(16)` | `DECIMAL(38,8)` |
| A `Quantity`'s `value`  | `<quantity>._value.__numeric` | `fixed_len_byte_array(16)` | `DECIMAL(38,8)` |

The annotation is `decimal(38,8)`, the type the specification gives it
([decimal values](https://github.com/aehrc/parquet-on-fhir/blob/a484474/README.md#decimal-values),
aehrc/parquet-on-fhir#6), and a defined schema that includes it declares it at
that type. It holds the text rounded to eight fractional digits, with a halfway
value rounded away from zero. It is null where the text is not a decimal, where
the rounded value is non-zero and has more than 30 integer digits, or where any
value, zero included, has more than 38 integer digits (#2893, owner,
2026-12-01). The annotation is Spark's cast of the text to `decimal(38,8)`, and
the engine decodes unannotated text through the same cast, so that the
annotation and the decoding of the text cannot disagree. Where the text's
exponent is far outside the annotation's range, Spark 4.1's cast is slow, or
fails near the limit of an int, until SPARK-60118 and SPARK-60119 are picked up.
A number known outside the plan, such as a search value, is annotated from its
exponent instead: zero where the value is below 10<sup>-10</sup>, and null where
it has more than 38 integer digits (#3046 review).

| Text                                       | Annotation    |
| ------------------------------------------ | ------------- |
| `1.123456785`                              | `1.12345679`  |
| `1.1234567851`                             | `1.12345679`  |
| `0.000000005`                              | `0.00000001`  |
| `-0.000000005`                             | `-0.00000001` |
| `1e-9`                                     | `0.00000000`  |
| 31 integer digits                          | null          |
| `999999999999999999999999999999.999999995` | null          |

The rounding mode is the specification's: it rounds a halfway value away from
zero since aehrc/parquet-on-fhir#17 and #18 (2026-12-07), which is what a cast
from text to a decimal does in Spark and in the other SQL engines checked.

The engine's System.Decimal is `DECIMAL(38,8)`, the annotation's type
([ADR-0009](../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md),
"System.Decimal holds eight fractional digits; arithmetic follows Spark"). The
engine takes a stored annotation as given and uses it unchanged (spec 2884,
R12); unannotated text is decoded by the same cast that computes the
annotation, so both give the same eight-place value (engine semantics). An
annotation stored at `DECIMAL(38,6)` by a pre-release 11.0.0 build is accepted
by the stored schema check and widened to System.Decimal wherever the engine
reads it (spec 2884, R35). Any other decimal type fails the check. Written back
through a sink without recomputing the annotations, such data keeps its
`__numeric` at `DECIMAL(38,6)`, as it was found, so the output does not conform
to the specification's `DECIMAL(38,8)` until the annotations are recomputed. No
release wrote it, so no migration is provided.

### The date range annotations

A `date`, `dateTime` or `instant` carries `__start` and `__end` as the last
fields of its metadata group `_x`, after `id` and `extension`, in that order:
`_birthDate.__start`, `meta._lastUpdated.__end`, and for a repeating date one
group per position, `timing._event[].__start`. The group is stored for them even where the date has no id or
extension. They are the earliest and the latest instant the precision the value
states allows, computed from one parse of it by the engine's own date grammar,
so `1980` gives `1980-01-01T00:00:00Z` and `1980-12-31T23:59:59.999999Z`, and a
value stated to the second or beyond gives one instant for both. A time without
a timezone is taken as UTC, as the engine takes it (ticket 14; widening its
range is ticket 26's). Both are Spark's `TimestampType`, so the upper bound is
the latest microsecond.

The specification gives `start` and `end` the physical type `int64` with the
logical type `TIMESTAMP(isAdjustedToUTC=true, unit=MICROS)`, on the proleptic
Gregorian calendar, in the element's `_x` group, on `date`, `dateTime` and
`instant`. Spark writes a timestamp as its session's
`spark.sql.parquet.outputTimestampType` says, and offers no writer option for it.
The sessions Pathling builds (Java's default session, Python's managed
defaults and R's `pathling_connect`) set it to `TIMESTAMP_MICROS`, once, as they
are created, so they store the bounds as `int64` with
`TIMESTAMP(isAdjustedToUTC=true, MICROS)`, the true instant on the proleptic
Gregorian calendar, before the Gregorian cutover as after it. A session the user
supplies, or one already active or default where Pathling would otherwise build
one, keeps its own setting, `int96` by default. Where it is not `TIMESTAMP_MICROS`, a
warning is logged when the context is created, if range annotations are enabled, and Pathling's Parquet, Delta and
catalog sinks refuse to write data that carries the bounds. At milliseconds the
stored upper bound would disagree with the one the engine computes, and change
the results of comparisons. Data written from Pathling's own sessions therefore
stores the bounds as the specification gives them (decision 138).

### The quantity annotation

A quantity carries `__canonical_code` and `__canonical_value_exact` as the last
fields of its own structure, once annotations are emitted in M5. Every annotation lives in the container its
element owns: a primitive's in its `_x` group, after `id` and `extension`, and a
complex element's in its structure (decision 135), which is where the
specification places them.

The canonical value is converted from the quantity's value at eight fractional
digits, the value of its `_value.__numeric` annotation, so the two annotations in
a row agree (#2893).
The two fields are the specification's (decision 149): `__canonical_code string`
and `__canonical_value_exact struct<value decimal(38,0), scale int>`, a
FlexiDecimal whose scale is never negative. Its scale is not always the smallest
that represents the value, as the specification requires; see the deviation
listed for quantity canonicalisation. They carry the **canonicalised unit code
alongside the value**. Canonicalisation maps to a base
unit, and a value without that unit makes one metre and one second compare
equal, so a single value is not sufficient. The previous Pathling layout used
two fields for exactly this reason.

## The schema is fitted to the data

**This is by design, not a defect.** A resource table carries only the elements
the data populates. Two consequences for a direct consumer:

- A column you expect may be absent, because nothing in the data populated it.
  Absence means "not present in this dataset", never "not part of FHIR".
- The shape of a complex element reflects the data, so the same query over two
  datasets may see structures of different widths.

A dense schema comprising every element the definitions describe is available as
an option, bounded by the configured nesting depth, extension and open-type
settings. It arrives after #2367 (owner, 2026-11-02), after the annotations and the primitive metadata
group; the fitted schema is the only one the releases before it write (decision
69).

Element **types and cardinality never vary with the data**: they come from the
FHIR definitions. A repeating element is an array column whether the data
carried one value or a thousand.

## Files within a table may differ

As new elements first appear in incoming data, later files carry columns earlier
files do not. Read the dataset with schema merging enabled, which Pathling's own
sources do by default. A transactional table handles this through its log and
needs nothing extra.

## Caution for direct consumers: unnesting a repeated element

If you write your own query that unnests a repeated element and projects only a
single leaf of it, and some files in the table lack that leaf, **those rows
disappear silently**. Not an error — fewer rows.

The cause is in the Parquet reader rather than in the data: an array's shape is
reconstructed from the repetition levels of the leaves actually read, and a leaf
missing from a file carries none, so the array reads as null and unnesting it
yields nothing.

Three ways to avoid it, in order of preference:

1. Project at least one leaf that every file carries, alongside the one you
   want. Any present sibling restores the array's shape.
2. Unnest the whole element and project its leaves from the unnested rows.
3. Disable nested schema pruning for the query, which is correct but reads every
   leaf of every structure touched.

Pathling's own engine is not affected: it unnests whole elements and never
reduces a read to a single leaf.

## Round trip

For conformant input, `JSON -> storage -> JSON` returns a semantically equal
resource: object key order ignored, array order significant, numbers compared
**numerically**. Decimals are stored as text because the specification stores
them that way, not to preserve the source's lexical form, which JSON ingest
does not preserve (decision 68). During the interim XML ingest keeps it
(decision 134's note of 2026-10-22).

It holds on a fitted schema subject to the exceptions below, and on a dense
schema additionally within the configured nesting, extension and open-type
settings.

Not covered, and none of it reported (FR-016): `contained` resources; an
inline resource held by an element declared as the abstract `Resource`;
primitive element ids and extensions, until M5; decimal lexical form — trailing zeros,
exponent notation as written, and precision beyond a double; `base64Binary`
whitespace, which FHIR permits and which decoding and re-encoding canonicalises
away; and content the dense bounds drop. Content the definition set does not
describe or contradicts is not conformant input, so it is outside the guarantee.
A schema holding it fails the schema check before anything is stored (spec 2884,
FR-003 to FR-007), except where the deviations above record that it is stored,
and an element the definitions do not describe is dropped from a schema inferred
from JSON or XML with a warning (R40). An invalid value of a parsed-text type is
stored as received, as the deviations above record (FR-063, as rewritten by spec
2884).

Where excluded content was an element's only content, the element is written as
an empty object rather than dropped from its array if anything else read with it
keeps its column, and is omitted if nothing does. Either way the document is not
conformant FHIR. Primitive ids and extensions are the exception to that
condition: a primitive the source carried only as its metadata group, in the
outer shape FHIR gives the group, is stored as a null of its declared type, so
the structure holding it is kept and written as an empty object whatever other
conformant documents are read with it (decision 72). A group in another shape,
or a batch holding one, is not conformant input, and fails the schema check
(spec 2884, FR-004). The released encoder also keeps a metadata-only structure where
the primitive is singular, and drops it where the primitive repeats, because the
parser it reads through discards an `_x` array with no `x` array beside it. For
conformant input that is the only source of an empty object, and a repeating
primitive's positional nulls are likewise written without the `_x` array they
align with. Both are kept on purpose until M5 (decision 71 and its addendum).

## Data written by earlier releases

Not readable as this layout, and not upgradable in place. The previous layout
carries a field identifier, a root-level extension map, a decimal scale column, a
versioned identifier column and canonicalised quantity fields, and stores
decimals as a fixed-point type where this layout stores text. (`base64Binary`
is binary in both layouts, so it is not among the differences.) The type change is
not additive: a transactional table refuses the merge, and only a destructive
replace gets past it.

Pathling's sources detect the previous layout and reject it at read time, naming
the resource type, the detected layout and the remedy. Its sinks do the same for
the target they write into, before any schema merge is attempted, so a write
into a dataset written by an earlier release cannot quietly leave one table
carrying both layouts. The engine does not make previous-layout data readable:
it reads only this layout (ADR-0001, FR-046), and makes no layout check beyond
detection at read time (decision 132). Previous-layout data that bypasses
detection (a source with detection disabled, a dataset the caller supplies, a
dataset built with the previous encoder) is refused by the stored schema check,
which names a field the definitions do not describe, such as `id_versioned`
(spec 2884, FR-007, R30).

### The layout column

Every table of this layout carries a root column `__pof_v1`, a nullable boolean
whose values are all null (ADR-0006, FR-065). Detection identifies the layout by
it, and the other fields no longer classify anything (FR-066). The policy is
strict:

- A source refuses a table with no layout column, a table whose layout column
  has a version this release does not support, a table with more than one layout
  column, and a table with a layout column and the legacy layout's root
  `id_versioned`. Each refusal is an `UnsupportedLayoutException`. The refusal
  for a missing column names the resource type and `__pof_v1`, and gives both
  remedies: re-import from source, or read with layout detection disabled and
  overwrite.
- The per-source switch (FR-040) turns every one of those checks off, and the
  data is then read as the PoF layout, with the stored schema check still
  guarding its structure. `datasets()` makes no layout check.
- A sink applies the same refusals to the table it appends to or merges into,
  and not to one it overwrites. In every save mode it also refuses a batch
  without a supported layout column, before anything is written (FR-067). Sinks
  have no switch.
- The column is ignored by the stored schema check, and left out of the FHIR
  that egress emits.

Tables written by pre-release 11.0.0 builds carry no layout column, so a source
refuses them. To upgrade one without re-importing, read it with detection
disabled, pass each resource type's dataset through `annotate` with a context
built with recompute annotations on, add `__pof_v1` as
`lit(null).cast("boolean")`, and write the result to a new location, or in
place where the table is a Delta table at a path. Overwriting a Parquet
directory or a managed Delta table in place deletes the data before it is read.
A stored annotation at `DECIMAL(38,6)`, which those builds wrote, is accepted
only while the schema has no layout column (DEV-11), and a marked table with one
is refused, so the recipe recomputes the annotations to store them at the type
this release writes.

### Migration of the previous layout

Migration of data at rest is by re-import. Where the source still exists,
re-importing it loses nothing. Where it does not, the legacy export (FR-064, the
`legacy-export` module) decodes a previous-layout Parquet or Delta table with the
previous encoder and writes FHIR NDJSON, which the NDJSON source re-imports. An
exported warehouse does not carry the round-trip guarantee: the previous layout
had already rounded decimals to six places and dropped `contained`, among the
losses the module documents. A re-imported one does. The site's storage layout
page describes the refusal, the unsupported bypass routes and both migration routes (decision 117,
ticket 07).
