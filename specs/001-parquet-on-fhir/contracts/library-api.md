# Contract: Library API

What changes, and does not change, in the public API of the library in Java,
Python and R.

## Preserved unchanged

| Surface                                                        | Note                                                                       |
| -------------------------------------------------------------- | -------------------------------------------------------------------------- |
| Encoding resources from strings                                | Signature and semantics preserved in all three languages.                  |
| Encoding bundles                                               | Preserved. Bundles remain transport carriers, exploded to per-type tables. |
| Decoding resources to strings                                  | Preserved.                                                                 |
| XML input                                                      | Preserved, by converting to JSON before ingest.                            |
| Reading and writing Parquet, Delta, catalog tables and NDJSON  | Preserved.                                                                 |
| Terminology operations on Coding columns                       | Signatures and behaviour unchanged for correctly shaped input.             |
| Evaluating FHIRPath to a column, and against a single resource | Signatures preserved.                                                      |
| Running ViewDefinitions                                        | Preserved.                                                                 |

No public signature is removed or narrowed, with one exception (decision 87): the
Java `encode` and `encodeBundle` overloads that return a dataset typed by a HAPI
class are removed, since only the previous encoder can produce one. Encoding a
streaming dataset fails until the dense schema arrives, after #2367 (owner,
2026-11-02).

## Options added

| Option                   | Meaning                                                                                                                                                                            | Default                      |
| ------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------- |
| Schema mode              | Whether the stored schema is fitted to the data or comprises every defined element. Dense arrives in M6; until then fitted is the only value and the option is not offered.        | Fitted                       |
| Annotation toggles       | Enable or disable each annotation individually.                                                                                                                                    | All enabled                  |
| Layout detection opt-out | Per source, for conforming data the detector misclassifies and for tables from pre-release builds; every layout check is then skipped and the data read as it is. Sinks have none. | Detection enabled            |
| Read schema supply       | Per source. Supplies the schema a read uses instead of merging every file's.                                                                                                       | Unset, so schemas are merged |

All are surfaced in Java, Python and R.

## Options whose meaning is unchanged but whose reach narrows

The nesting-depth, extension and open-type options keep their current semantics
for the dense schema. They do not apply to the fitted schema, where depth comes
from the data, extensions appear because they are present, and open types
resolve as observed.

This is neither a deprecation nor a reinterpretation. Set them and switch to the
fitted mode, and they simply have nothing to bound.

Until the dense mode lands, that is the only case. From the release that switches
the public API to this layout until the release that adds the mode, these three
options are accepted and bound nothing at all, because the schema they bound does
not yet exist here. They are kept rather than deprecated, since the mode is
deferred rather than abandoned, and setting them remains harmless. Decision 69
records the window.

## Behaviour changes

### Reading data written by an earlier release now fails

Previously an old file flowed into the engine and produced a confusing failure,
or silently wrong answers where column shapes happened to overlap. It is now
rejected at read time with a message naming the resource type, the detected
layout, the expected layout and the remedy.

Every PoF table carries the root layout column `__pof_v1`
([ADR-0006](../../../docs/adr/0006-layout-identified-by-a-versioned-column.md)).
A source refuses a table with no layout column, with a version it does not
support, with more than one layout column, or with a layout column and the
legacy layout's root `id_versioned`. Every refusal is an
`UnsupportedLayoutException`. A table written by a pre-release 11.0.0 build has
no layout column and is refused. Its owner re-imports it, or reads it with the
per-source opt-out, recomputes its annotations, adds `__pof_v1` as a null
boolean and writes the result to a new location, or in place where the table is
a Delta table at a path.

This is the intended improvement, but it is a behaviour change and belongs in
the release notes. With the opt-out, a source makes no layout check at all, and
the data is read as it is. `datasets()` makes none either.

### Writing into a dataset written by an earlier release now fails

Sinks classify the target's layout before merging into it. Previously an append
into such a table either failed with a storage-layer schema error or, where no
column types conflicted, succeeded and left one table carrying two layouts. It
is now rejected with the same message a read gives. The check applies to an
append or a merge and not to an overwrite.

A sink also refuses a batch without a supported layout column, in every save
mode and before anything is written, with an `UnsupportedLayoutException`, so
that Pathling never writes an unmarked table. A projection such as
`select("id", "gender")` is refused. Sinks have no switch that turns either
check off.

### Writing Parquet or NDJSON where a type already has files honours the save mode

Writing Parquet or NDJSON to a directory in which a resource type already has
files now applies the save mode to those files (decision 112). Previously each
write's files were renamed out of the directory Spark wrote them to, so a later
write found that directory empty: it ignored the save mode, and its files took
the names of the earlier write's and were lost while the write reported
success. This loss is in every release since 9.3.0 and is tracked for the 9.x
line as [#2823](https://github.com/aehrc/pathling/issues/2823).

- With the default save mode (`error` in Python and R, `ERROR_IF_EXISTS` in
  Java), such a write now raises a `PersistenceError` before writing any type,
  where it used to discard the write silently.
- `overwrite` replaces the type's earlier files.
- `append` keeps the earlier files and adds the new ones beside them.
- `ignore` skips the type and leaves its files as they are.

Output file names now carry the id of the write that produced them,
`<Type>.<partId>-<writeId>.<ext>` (for example
`Patient.00000-7a60a041-0e7d-4e24-b23d-82405a665677.parquet`), where they were
`<Type>.<partId>.<ext>`. Where Spark splits a partition into several files, as
`spark.sql.files.maxRecordsPerFile` makes it, every file after the first also
keeps its file counter, `<Type>.<partId>-<writeId>-c<n>.<ext>` (for example
`Patient.00000-7a60a041-0e7d-4e24-b23d-82405a665677-c001.parquet`). Files named
by earlier releases are still read as the type.

### A column expression stays valid over any conformant schema

The expression-to-column API keeps its current contract: an expression becomes a
column without reference to any dataset, and that column can be applied to any
dataset conforming to the definitions. This survives the move to schemas fitted
to the data. One column applied to two datasets holding the same resources under
different schemas gives equal results — two fitted schemas of differing width,
and a dense one once that mode arrives.

Where the element is absent from a dataset's schema, the column is a null of the
type the definitions give that element — not an untyped column. So it can be
written to Parquet, and its reported type is the element's FHIR type rather than
the null type. Absent _complex_ elements are represented internally by the bottom
type. That can reach a caller through the expression-to-column API — an
expression whose result is a complex element the dataset does not carry — and a
bottom-typed column **cannot be written to Parquet or ORC**, and is **omitted**
rather than null when written to JSON. It cannot reach a ViewDefinition column,
because view columns are primitive. This is the one residual of the untyped-column
problem, narrowed from every absent element to absent complex ones.

This is a change from an earlier draft of this design, which returned an untyped
column and required a ViewDefinition to declare a type to recover one.

### A view column over an absent element no longer needs a declared type

A ViewDefinition column that declares a FHIR type produces an output column of
that type whether or not the element is present in the data — unchanged.

A column that declares _no_ type, over an absent element, now also succeeds: the
definitions supply the type. Declaring column types remains good practice and is
what shareable views do, but it is no longer the difference between a view that
runs and one that fails on fitted data.

### Decimals

Stored exactly as supplied. Computed at the same precision as today, which is
documented as a cap permitted by the FHIR specification's deference to XML
Schema.

**Behaviour change.** The lexical form of a decimal is not preserved, on any
JSON path (decision 68); XML ingest keeps it during the interim (decision 134's
note of 2026-10-22). Trailing zeros are dropped, exponent notation is
normalised, and a value beyond the precision of a double loses significant
digits, because ingest reads a number through a double and stores its text. A
stored decimal is numerically equal to the source, not textually identical to
it. This was previously a limitation of the path taking resources as a dataset
of strings alone; it now applies to the file path too, so the two JSON paths
agree and there is no per-path caveat between them.

**Behaviour change.** The strictness option is withdrawn (decision 68).
_Superseded by spec 2884_: the schema a resource type is read with is checked
against the definitions before anything is stored, so content outside the
definition set, or an element whose JSON encoding type contradicts the
definitions, fails the read of its resource type, naming the path (FR-063 as
rewritten, spec 2884 FR-003 to FR-007). Nothing else is reported. `contained`
resources are dropped silently (FR-006). Malformed JSON or XML still fails the
read.

### A quantity the engine builds has a fixed shape

**Behaviour change.** A `System.Quantity` that reaches a caller as a column —
from the expression-to-column API, or a view column declared `Quantity` — has
the fixed shape the [engine semantics](engine-semantics.md#quantities) give it:
`value`, `unit`, `code` and `system` (decision 150). The value is a
`DECIMAL(38,8)`, System.Decimal; the others are strings. It carries no `id`, `comparator` or
`_value`, and no canonical annotations: they are used inside the engine and do
not leave it (owner, 2026-11-10, for review in ticket 40). It previously had the previous layout's
shape, with a fixed-scale decimal value, its `value_scale`, the
`_value_canonicalized` and `_code_canonicalized` fields and `_fid` (FR-059).
A quantity read from the data keeps the fitted shape of the data it came from.

### A decimal is computed as DECIMAL(38,8)

**Behaviour change (ticket 41, #2893).** The engine computes a decimal as
`DECIMAL(38,8)`, its System.Decimal (FR-035,
[ADR-0009](../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md),
"System.Decimal holds eight fractional digits; arithmetic follows Spark"). It was
`DECIMAL(32,6)`. These go in the release notes, in Java, Python and R:

- **Eight fractional digits.** Values, comparison, equality and ordering keep
  eight fractional digits, where they kept six: stored decimals `1.00000001`
  and `1.00000002` are no longer equal. A decimal's text, stored or given to
  `toDecimal()`, `toQuantity()` or a search parameter, is rounded half away
  from zero to eight fractional digits, once: `0.123456495` gives
  `0.12345650`, where it gave `0.123456`.
- **Literals.** A decimal literal may have up to eight fractional digits, where
  it could have six, and up to 30 integer digits. A decimal or quantity literal
  beyond either limit is an error when the expression is built.
- **The range.** A decimal holds 30 integer digits. A value with 27 to 30
  integer digits, which was null, now has a value: `1e14 * 1e14` gives `1e28`
  rather than an empty result. Every stored, decoded or computed value of
  `1e30` or more is empty, and so is a quantity with such a value.
- **The precision of arithmetic.** Arithmetic uses Spark's decimal operators,
  and the result is cast back to System.Decimal. FHIRPath asks for eight
  fractional digits; Spark keeps fewer, rounded half away from zero, which is a
  documented deviation until
  [#3050](https://github.com/aehrc/pathling/issues/3050), "Make FHIRPath
  decimal arithmetic exact at eight fractional digits". An integer operand is
  converted to System.Decimal first, so each operator keeps one precision,
  shown here with `x = 1.12345678`:

    | Operator          | Fractional digits kept | Example                     |
    | ----------------- | ---------------------- | --------------------------- |
    | `+`, `-`          | 7                      | `x + 0.7` is `1.82345680`   |
    | `*`, `/`          | 6                      | `x / 2` is `0.56172800`     |
    | `mod`             | 8                      | `x mod 0.7` is `0.42345678` |
    | Integer / Integer | 8                      | `1 / 3` is `0.33333333`     |

    So `x + 0 = x` and `x * 1 = x` are false where `x` has a nonzero seventh or
    eighth fractional digit. `1 / 3` gave `0.333333333333`, a `DECIMAL(38,12)`,
    as Integer / Integer was not cast to System.Decimal.

- **Unit conversion rounds once.** The result of `toQuantity(unit)` is rounded
  once, to eight fractional digits. In rare cases close to a tie the eighth digit
  differs from a conversion rounded twice:
  `(0.73019135 '[lb_av]').toQuantity('kg')` is `0.33120922`, not `0.33120923`.

How the number reaches a caller depends on the path, in Java, Python and R:

- **A view column** is a string: the System.Decimal value as plain text, with
  trailing zeros trimmed, so a stored `1.50` is output as `1.5` and a computed
  decimal may now show up to eight fractional digits. This holds whether or not
  the column declares `"type": "decimal"`, and whether the decimal was read from
  the data or computed (decision 76), so no view column is `decimal(38,8)`. Once
  ticket 16 keeps a decimal's lexical form, a stored decimal will be output as
  its stored text instead. The column stays a string, and only values change.
- **The expression-to-column API**, `fhirPathToColumn`, and `$fhirpath` return
  the value as `DECIMAL(38,8)`, where they returned `DECIMAL(32,6)` for most
  decimals; a decimal literal kept the type of its own digits (`1.5` was
  `DECIMAL(2,1)`), and Integer / Integer was `DECIMAL(38,12)`. What they
  return is to be specified by ticket 40.

### The numeric annotation is stored as DECIMAL(38,8)

**Behaviour change (#2893).** These go in the release notes, in Java, Python
and R:

- **The annotation's type and rounding.** A decimal's `__numeric` annotation,
  on a decimal element and on a quantity's `_value`, and as a defined schema
  declares it, is stored as `DECIMAL(38,8)`, the type the Parquet on FHIR
  specification gives it, and the type of System.Decimal. It was
  `DECIMAL(38,6)` in pre-release builds. It holds the text rounded to eight
  fractional digits, with a halfway value rounded away from zero, as the
  specification does since aehrc/parquet-on-fhir#17 and #18; it rounded
  half-even when this was written.
  Data annotated at `DECIMAL(38,6)` is still read, and widened to the
  annotation's type (spec 2884, R35).
- **Quantities compare at eight places.** A quantity's canonical form is
  converted from its eight-place value, so a stored quantity compared directly,
  after `toQuantity()`, in a union or matched by a quantity search, keeps its
  seventh and eighth digits: a stored `1.0000001 g` is not equal to `1 'g'`,
  and a stored `0.0000002 kg` matches `0.2 'mg'`. A quantity parsed from a
  string by `toQuantity()` compares as a literal of the same text does, so
  `'1.0000001 \'g\''.toQuantity() = 1 'g'` is false.

### A Coding the engine builds has six fields

**Behaviour change.** A `System.Coding` that reaches a caller — from a
terminology function such as `translate()`, through the expression-to-column
API, a view column or a dataset written from either — has the six fields the
[engine semantics](engine-semantics.md#coding-and-terminology) give it: `id`,
`system`, `version`, `code`, `display` and `userSelected`. It previously had
seven, the seventh being the previous layout's always-null `_fid` integer
(FR-059). Code that selects the Coding's fields by name is unaffected; code that
reads the structure by position, or compares its schema with a seven-field one,
must drop `_fid`. A Coding read from the data keeps the fitted shape of the data
it came from.

### Schema merging on by default

Reading a dataset of raw files merges their schemas by default, because
otherwise the first file's schema wins and the rest are silently null-filled.
Merging reads every file's metadata, which costs time on large datasets.

**The way to avoid that cost is to supply a schema, not to switch merging off.**
There is deliberately no boolean for it. Switching merging off was measured
returning as few as 6 of 24 leaf columns on a divergent corpus, silently, so it
is a trap rather than a choice. A supplied schema is safe only while it covers
the union of every file's columns; supply one narrower and columns are dropped
just as silently, merely deterministically. Whole rows can go with them: a view
that unnests a repeating element returns none of a file's rows for that element
when the supplied schema omits every field the file carries inside it, because
the reader then has nothing from which to reconstruct the array. The workable
pattern is to merge once and persist the result, or to take the writer's
schema, and supply that.

Appending to a transactional table merges the schema, so a batch carrying new
elements widens the table rather than failing.

Upserting into a transactional table also widens it. This is a **behaviour
change**: the upsert path previously refused a source carrying elements the target
lacked, failing on the structure mismatch, so that tolerance could not become
schema evolution the caller had not asked for. That refusal assumed a schema
derived from encoding configuration and therefore stable between batches. Under a
schema fitted to the data it would fire on ordinary use, and append and upsert
would answer the same question two ways.
