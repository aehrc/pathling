# Annotations and primitive metadata in the FHIRPath engine

**Status:** Proposal for review · **Date:** 2026-11-02, revised 2026-11-09 · **Tickets:**
42, 43, and a new review of FR-005 · **Spec:** `specs/001-parquet-on-fhir/spec.md` FR-002,
FR-004, FR-005, FR-021–FR-023, FR-059 · **Decisions:** 140–152 in
`evidence/decisions.md`; the full record is `evidence/annotations-decision-record.md` ·
**Examples:** [`annotations-by-example.md`](annotations-by-example.md)

> **Amended by #2893 (2026-12-01, revised 2026-12-02 by
> [ADR-0009](../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md)):** the
> numeric annotation `__numeric` is now `DECIMAL(38,8)`, rounded half-up, and System.Decimal is
> the same type, so a decimal has one eight-place value and canonical quantities are computed from
> it. Arithmetic keeps the fractional digits Spark gives each operator. The `DECIMAL(38,6)` values
> in this document, for the annotation and for System.Decimal, predate that change; see
> `specs/001-parquet-on-fhir/contracts/storage-layout.md` and `engine-semantics.md`.

## Summary

1. **One column per element stays.** A FHIR primitive is held in the engine as one
   flat struct of its `value` and its **named stored annotations** (D2, decision 141;
   decision 152). Its `id` and `extension` are carried only when a switch, off by
   default, turns them on (D14; amended 2026-11-13, decision 154: always carried, no switch). Every engine value follows one rule: plain fields are
   content, `__` fields are annotations, all at one level. This is the pairing decision 135 already
   chose. It fits the existing evaluation model without change.
2. **Annotations are accessors, not data.** No annotation is computed when a value is
   traversed. The one test made there is whether a stored decimal's number decodes: a
   decimal the engine's System.Decimal cannot hold is absent (§4.1). An operation that
   needs an annotation asks for it. The engine then
   reads the stored field, or computes it if the schema does not carry it. Spark makes
   that choice when it resolves the plan, so the engine stays schema-agnostic.
3. **FHIR and System values have different shapes.** Both carry annotations; only FHIR
   values carry ids and extensions. Converting a FHIR value to System keeps its stored
   annotations and drops the rest, with a deferred projection that keeps only the
   annotation fields the schema has. No annotation is computed; a decimal's number is
   read from `__numeric` or parsed from its text where it is used. A quantity's canonical
   form, wherever it is computed, is a function of its System.Decimal value and its unit
   (§4.2).
4. **A primitive's external output is its value**, never its metadata.
5. **Every annotation is one flat scalar field.** A computation that several annotations
   share is memoised per thread, so the layout does not need to group fields to avoid
   computing twice.

## 1. Background

### How the engine evaluates

Every FHIRPath expression evaluates to a `Collection` backed by **one Spark column**. A
singular element is a scalar column and a repeating element is an array column. Functions
such as `where()` and `select()`, and the view operators `forEach` and `repeat`, iterate
with Spark's `transform` and `filter`. Inside the lambda, each element column is wrapped
back into a `Collection`, so another expression can be evaluated against it.

```mermaid
flowchart LR
  C["Collection<br/>(one array column)"] -->|"transform / filter"| E["element column"]
  E -->|"copyWithColumn(Column)"| C2["Collection<br/>for one element"]
  C2 -->|"evaluate sub-expression"| R["result column"]
  R -->|"collected back"| C3["result Collection<br/>(one array column)"]
```

The design depends on this. It can be seen in the code:

- `UnnestingSelection`, `RepeatSelection` and `ProjectionClause` build each element from
  `getColumnValue()` alone.
- `ProjectionContext.withInputColumn` rebuilds a collection from **one** `Column`.
- `repeat` uses `transformTree` with Column → Column steps. So a path's output for one
  element must be valid input for the next level ("closure").

### How the data is stored

Parquet on FHIR stores a primitive's value and its metadata in **separate fields**, as
FHIR JSON does: `x` holds the value, and `_x` holds its id, extensions and annotations.

```json
{
    "birthDate": "1970-03",
    "_birthDate": {
        "extension": [
            { "url": "…/birthTime", "valueDateTime": "1970-03-30T14:00" }
        ]
    }
}
```

```
birthDate  : string                                  "1970-03"
_birthDate : struct<id, extension, __start, __end>   { extension: [...],
                                                       __start: 1970-03-01T00:00:00.000,
                                                       __end:   1970-03-31T23:59:59.999999 }
```

For a repeating primitive, the two arrays are aligned by position:

```
name.given  : array<string>                      ["Anne", "Mary"]
name._given : array<struct<id, extension>>       [null, { extension: [...] }]
```

**The problem:** a primitive's value lives in two columns, and the evaluation model can
iterate over only one.

## 2. What clients need from the engine

| Client                                                                           | Needs                                                                                                                                                                                                                                                                                                           |
| -------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `forEach`, `forEachOrNull`, `where`, `select`                                    | One column per element                                                                                                                                                                                                                                                                                          |
| `repeat`                                                                         | One column per element, closed under the path                                                                                                                                                                                                                                                                   |
| View columns (`Materializable.toExternalValue`), `$fhirpath` (`getOutputColumn`) | The **external value** of each element                                                                                                                                                                                                                                                                          |
| Search (`SearchColumnBuilder`, `DateMatcher`)                                    | Predicates on stored bounds that Parquet can push down                                                                                                                                                                                                                                                          |
| All                                                                              | A traced operand fires once (#2594); `%rowIndex` advances once per element; an element's output type and its results do not depend on which annotations exist (FR-022, FR-023); its internal type may (§4.1), and where shapes meet, the merge rule reconciles them (§4.4), so `unionAll` sees consistent types |

No client reads the engine's internal form. **It is free to change**, as long as the
needs above still hold.

**Constraint: metadata that is present but not used costs nothing** (owner, 2026-11-02).
A primitive's ids and extensions, which may be stored in any row, must not slow down an
expression that does not use them. The same holds for annotations an expression does
not read. "Costs nothing" means no extra bytes read from Parquet and no extra
computation, compared with the same expression over data without that metadata.
Extensions on primitives are rare, but where they are present they are the bulk of
`_x`, so carrying them unused is the dominant cost: about 10–14× the bytes read on
extension-heavy data ([evidence](../evidence/annotations-design-singular-meta-pruning.md)).

Spark cannot prune an unused field through a higher-order function or a view's
`Generate`, so this constraint is met only by the element **not referencing** metadata
that the expression does not use. A field that the element references is read in full,
whether or not anything reads it later.

The constraint is a target for the final solution, not a release gate (owner,
2026-11-04). The release gate is H1: release 11 is not slower than 10.x on the
SQL-on-FHIR benchmarks. §4.1 meets the constraint for ids and extensions by leaving
them out of the element unless the switch turns them on (D14). The remaining
exceptions, such as annotation fields read when only the value is output, and
repeating primitives below a repeating parent, are listed under §6, question 5.

## 3. What the engine does today

The engine already pairs `x` with `_x` at traversal, inside the parent's lambda, where
both are fields of one parent struct. What it builds from the pair differs by type:

| Type                    | Engine form                                                  | Output                             |
| ----------------------- | ------------------------------------------------------------ | ---------------------------------- |
| decimal                 | A numeric scalar; **the text is dropped**                    | Re-rendered from the numeric value |
| date, dateTime, instant | `struct(value, range{__start, __end})`, computed **eagerly** | `value`                            |
| Quantity                | The stored struct, converted when used (`toEngineForm`)      | Fitted shape (FR-059)              |

The eager date range has costs, recorded in tickets 42 and 43:

- **Inside a lambda, the unused range is not pruned.** A date under a repeating parent
  is parsed even when it is only output (ticket 43, finding 2).
- **Pushdown is blocked.** The `CASE WHEN` that builds the struct, and `bindOnce`,
  hide `__start` from Parquet's filter translation (ticket 43, finding 5).
- **The computation decides the layout.** `__start` and `__end` are grouped, and bound
  with `bindOnce`, only so that one parse serves both (ticket 42).

## 4. Design

### 4.1 Element form

A FHIR primitive's element is one struct of its value and its **named stored
annotations** (D2, decision 141):

```
element = struct(value, [id, extension,] <annotation fields>)
  annotation fields = the named annotation fields of _x that the schema has:
            date, dateTime, instant   __start, __end
            decimal                   __numeric
  id and extension  = only when the primitive-extensions switch is on (D14)
```

All fields sit at one level (decision 152): `value`, `id` and `extension` are content,
and the `__` fields are annotations, as in the stored layout (§4.7) and in a FHIR
Quantity. It is built at traversal, by pairing by position in the parent's lambda, as
today. The annotation fields are projected from `_x` by named field reads,
`resolve_or_none(_x, [fields])` (§4.3). The raw `_x` group is never carried. Only
**stored fields** go in; no annotation is computed. A field that the schema lacks is left
out, not filled with null. The value is the stored value: for a decimal, its text.

**A stored decimal the engine's System.Decimal cannot hold is absent (ticket 50, owner,
2026-11-11).** Its text is kept, but traversal tests whether its number decodes, reading
`__numeric` where the schema has it and parsing the text otherwise, and a decimal whose
number does not, such as `1.0E40`, is null: empty where it is singular, and a null item
under a repeating parent or in a repeating field, as decoding its text alone gave before
the element held its text (`StoredDecimal.decodable`, `DefaultRepresentation.storedValues`).
This is a test, not an annotation: nothing is added to the element. A quantity whose
`value` does not decode has no System form either (§4.2).

A repeating primitive has the same fields as a singular one. Under L2 (decision 143) it
is paired by `arrays_zip`, which names each field after its input, so the inputs are
aliased: `arrays_zip(x AS value, _x.__start AS __start, _x.__end AS __end)`, plus `id`
and `extension` with the switch on. The accessors then read `e.value` and `e.__start`
on either form.

**The shape is fixed by the type and the switch, not by the data.** A type with an
annotation kind is always a struct, so a date over unannotated data is `struct(value)`.
A type with no annotation kind, with the switch off, is the bare value.

The raw `_x` is not carried because it is read in full wherever the element is
referenced, extensions included. On 1M Patients with extension-heavy `_birthDate`, a
raw `_x` read 182.4 MB against 17.6 MB for the named fields
([evidence](../evidence/annotations-design-singular-meta-pruning.md)).

**Primitive ids and extensions are behind a switch, off by default (D14, decision
141).**

| Switch        | The element carries                        | `x.extension(…)`, `x.id` on a primitive                                                                                                                                                                                                    |
| ------------- | ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Off (default) | `value` and annotations                    | Empty, as if `_x.id` and `_x.extension` were absent from the JSON; no error                                                                                                                                                                |
| On            | `value`, `id`, `extension` and annotations | As stored. `id` and `extension` are read from `_x` by name, never the whole group, wherever the element is read, because they decide whether a position without a value is an element. The cost falls only on users who opt in (ticket 52) |

Annotations are never switched off in the engine; FR-021's switch governs only what ingest
stores (decision 135). The switch is configuration, not an analysis of
the expression: the element's content is fixed for a given setting (principle P0,
decision 140: rely on Spark's own optimiser, with no FHIRPath-level analysis of which
fields an expression uses).

Example: `Patient.name.given`, switch on

```
name       : [ { given: ["Anne","Mary"], _given: [null, {extension:[…]}] } ]
elements   : [ {value:"Anne", id:null, extension:null},
               {value:"Mary", id:null, extension:[…]} ]
```

With the switch off, a string has no annotations to carry, so its element is the bare
value, as today.

With the switch on, a position with no value but with an id or extensions is an element without a
value, `{value: null, id: …, extension: […]}`, as FHIRPath takes it, and a position with neither is
no element (owner, 2026-11-13, ticket 52). Its System value is empty. Whether a singular primitive
is an element therefore depends on its `id` and `extension`, which are read wherever it is read.
The test `_x.extension IS NOT NULL` reads the whole Extension struct, which on 1M Patients with
extension-heavy `_birthDate` is about 182.4 MB against 17.6 MB for a test through one subfield,
such as `extension.url`. The owner accepted the full read (2026-11-13); the subfield test is a
candidate of "Profiling and optimising query performance" (ticket 26, #2889).
With the switch off, a position without a value is no element, except that a repeating primitive
under a repeating parent keeps it as a null item, as `main` does.

This keeps one column per element, so `where`, `forEach` and `repeat` work unchanged:

```
name.given.where(extension('…/nickname').exists())     // reads the element's extension (switch on)
name.given                                             // outputs value only
```

### 4.2 FHIR and System values

|                    | FHIR primitive                                          | System value                                               |
| ------------------ | ------------------------------------------------------- | ---------------------------------------------------------- |
| Comes from         | Traversal of stored data                                | Conversion from FHIR, literals, functions                  |
| Element            | `struct(value, …)`, flat (§4.1)                         | `struct(value, …)`, flat                                   |
| Ids and extensions | Only with the switch on (D14), as content fields        | No                                                         |
| Annotations        | Yes: the stored ones as `__` fields, the rest on demand | Yes: the available ones as `__` fields, the rest on demand |
| Schema             | Varies by path (fitted to the data)                     | Varies with which annotations are available                |

A System value carries only the annotation fields that are available without
computing. Where they come from depends on how the System value was made:

| System value comes from                                    | Its annotations                                                                                                                                         |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Conversion from FHIR (D8, decision 142)                    | `resolve_or_none(e, [annotation fields])`: the stored annotation fields that exist; `id`, `extension` and any content the System type lacks are dropped |
| A literal, `@2000`                                         | Constants built at plan time                                                                                                                            |
| A function, such as `toDate()`, date arithmetic or `now()` | Computed on demand from `value`, or supplied directly by a function that already knows them                                                             |

An operator or function that accepts System types converts a FHIR operand to System
first, as FHIRPath's implicit conversion requires, whatever the other operand is.
Conversion computes no annotation (D8). Its value is the System type's value: for a
decimal, and for a quantity's `value`, that is `numeric(e)`, the stored `__numeric` or
else the parsed text. Like an accessor, it is a deferred expression, so the parse
happens only where the value is read. The System value keeps the FHIR value's
annotation fields, and the accessors compute the rest where they are read. Output is the exception: it takes
the FHIR `value` as stored (D10). A System value never carries ids or extensions.

`System.Decimal` is the number only (D13, decision 147): a bare `DECIMAL(38,6)`. A FHIR decimal's text
is not kept as an annotation when it converts.

- **Every computation operates on the System.Decimal value (owner, 2026-11-12, decision
  153).** Comparison included, a number is computed with at `DECIMAL(38,6)`: a stored
  decimal's or quantity's value, a literal's, and a search value. Values with more than
  six fractional digits are rare, and the scale will move to eight under
  aehrc/pathling#2893, Consider 8 fractional digits for System.Decimal; everything
  follows the one scale. A value outside the supported range is not available (null)
  for computation and wherever it is used as a System.Decimal: it is absent (§4.1), it
  is not compared, a quantity with it has no System form, and a search value outside
  it matches nothing.

**A complex System value has only the fields a literal can set (decision 150).** Its
annotations follow the same rules as a primitive's: flat `__` fields where available
without computing, otherwise computed by an accessor where an operation reads them.

| Type            | Content fields                                         | Annotation fields                             |
| --------------- | ------------------------------------------------------ | --------------------------------------------- |
| System.Quantity | `value` (`DECIMAL(38,6)`), `unit`, `code`, `system`    | `__canonical_code`, `__canonical_value_exact` |
| System.Coding   | `system`, `code`, `version`, `display`, `userSelected` | None                                          |

- **System.Quantity:**
    - `value` is a System.Decimal, so it is a bare `DECIMAL(38,6)` (D13, decision 147). It
      is the number, so there is no `__numeric`.
    - `unit` is the unit as written (`days` in `4 days`) and `code` its code (`day`). The
      exact-unit match reads `unit`.
    - `system` is implied by the literal's form: a quoted unit is UCUM, a calendar keyword
      is a calendar duration (`https://hl7.org/fhirpath/N1/calendar-duration`,
      `CalendarDurationUnit.FHIRPATH_CALENDAR_DURATION_SYSTEM_URI`), and no unit is UCUM
      `'1'`.
    - There is no `id`, and no `comparator`: a FHIR quantity with a comparator has no
      System form. Nor does one whose `value` the System.Decimal cannot hold, such as
      `1.0E33`: its value is absent, as any such decimal is (§4.1), so it converts to null,
      is not compared, and formats and converts to no unit, so its `toString()` is empty
      (ticket 50, owner, 2026-11-12).
    - Converting a FHIR quantity keeps its stored canonical fields and computes no
      annotation (D8). Its `value` is `numeric` of the stored `value`. They are flat on the FHIR Quantity (§4.7) and stay flat on the System one, so
      the accessor is `resolve_or_else(e, "__canonical_code", …)` on either.
    - **The canonical form is a function of the quantity's System.Decimal value and its
      unit, at ingest and in the engine (owner, 2026-11-12, ticket 50).** The value is the
      quantity's `value` as the System.Decimal holds it, rounded half up to six fractional
      digits: the stored `__numeric` where there is one, else the stored text decoded, which
      gives the same number. Digits of a stored text beyond the sixth fractional one take
      no part, so a stored `0.1234567 g` canonicalises to 0.123457 g and `1.0000001 g` to
      1 g, and a value the System.Decimal cannot hold, such as `1.0E33`, has no canonical
      form even where the canonical form would fit. `__canonical_value_exact` exists only so
      that canonicalisation itself loses nothing: `1 ns` is 0.000000001 s, not 0 s. Because
      ingest and the engine compute the same function, annotated and unannotated data
      compare the same, and a quantity compares the same whether it is converted before it
      is compared or not.

        | Quantity from            | Canonical form from                                                                                                                                                                                                                                            |
        | ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
        | Stored data              | The stored annotation, or else computed from its System.Decimal value where an operation reads it (`QuantityEncoding.canonical`, read by `QuantityComparator` and the quantity search)                                                                         |
        | A literal                | Its value rounded to `DECIMAL(38,6)`, the same rounding, as constants at plan time, so that its value and canonical form agree. A known limitation: `0.000000001 's'` is 0 s, so `1 'ns' = 0.000000001 's'` is false, though `1 'ns'` is exactly 0.000000001 s |
        | Arithmetic or a function | Its `DECIMAL(38,6)` value, where an operation reads it                                                                                                                                                                                                         |

        Any operation that converts a FHIR quantity before it is compared keeps the stored
        canonical fields it has: a merge (`a | 5 'kg'`; only if every side has them, §4.4),
        `toQuantity()`, or another function that accepts System types (decision 152). Where
        they are absent, the canonical form is computed from the System.Decimal value where
        it is read, which is the value the stored annotation was computed from.

        A quantity search canonicalises its search value rounded the same way, and a number
        search matches its rounded value: the implicit range of `eq` and `ne` is that of the
        rounded value, so `eq0.0000002` searches as `eq0.000000`. A search on an integer
        element rounds its search value too, before the integer rule for `eq` and `ne`, so
        `eq1.0000001` finds 1. A quantity search value is rounded in its own unit, before it is
        canonicalised. A search value outside the range matches nothing, under `ne` as well
        (owner, 2026-11-12).

        The canonical form follows the System.Decimal's scale, so widening it, as
        aehrc/pathling#2893, Consider 8 fractional digits for System.Decimal, proposes, would
        change the canonical form of stored values with more than six fractional digits too.

    - The canonical form is no longer always filled, which amends FR-059.

- **System.Coding:** a FHIR Coding's `id` and `extension` are dropped when it converts,
  as a primitive's are.

Example: `72.50 'kg'`, a literal

```
{ value: 72.500000, unit: "kg", code: "kg", system: "http://unitsofmeasure.org",
  __canonical_code: "g", __canonical_value_exact: { value: 72500, scale: 0 } }
```

#### Suggestion, not decided: System types with fields of their own

The owner has suggested a different framing of System values (2026-11-05). It is not a
decision, and goes to a follow-up issue on presence-driven algorithm choice (P1,
decision 148, through ticket 26). Until then the tables above stand.

In this framing, annotations exist only on the FHIR, stored, side. A System type has
first-class fields of its own, each **required** or **optional**. Converting FHIR to
System fills a required field from the stored annotation, or computes it where nothing
is stored. It sets an optional field to null where nothing is stored, and a null then
means "not available: use the algorithm that does not need it". Suggested shapes:

| Type                           | Shape                                                                                                                                                |
| ------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| FHIR primitive                 | `struct(value, …)`, flat, as in §4.1                                                                                                                 |
| System.Date, DateTime, Instant | `{value, __start, __end}`, all required                                                                                                              |
| System.Time                    | `{value}`; the layout has no range for it                                                                                                            |
| System.Decimal                 | A bare `DECIMAL(38,6)` (D13)                                                                                                                         |
| System.String                  | `{value, __hash}`, with `__hash` optional (the owner's example)                                                                                      |
| System.Integer, System.Boolean | Bare scalars                                                                                                                                         |
| System.Quantity                | `{value, unit, code, system}` with `value` a `DECIMAL(38,6)` (decision 150), and `__canonical_code` and `__canonical_value_exact` as required fields |
| System.Coding                  | `{system, code, version, display, userSelected}` (decision 150)                                                                                      |

To settle in the follow-up:

1. **Where a required field is computed.** Owner's answer (2026-11-06): **only where an
   operation reads it**, so conversion still computes no annotation (D8). The reasoning:
   filled at conversion, it departs from D8
   ("conversion computes no annotation") and from the shapes above, which vary with the
   available annotations. Spark drops an unused field of a struct it builds only when
   the field is read directly from that struct. Where the struct sits in an array read
   by a later `transform`, or passes through a view's `Generate`, every field is
   computed for every element. An eager range costs 4–4.6× on a date that is only
   output ([evidence](../evidence/annotations-design-repeating-cpu.md)). So a required
   field means one that can always be obtained: it is read through the accessor
   `resolve_or_else` (§4.3), and computed only where it is read.
2. **Canonical names.** System.Quantity's annotations use the names of the proposed
   stored layout, `__canonical_code` and `__canonical_value_exact` (§4.7, D6, decision
   149, the spec owner's call), so that a computed quantity written back matches the
   stored layout.
3. **What an optional null means.** The rule that an absent annotation is never filled
   with null (§4.4) covers stored annotation fields only. An optional System field may be null,
   and that null selects the algorithm. A fixed System shape also gives `unionAll` and
   merges consistent types, so the intersection of §4.4 would be needed on the FHIR
   side only.
4. **Cost of wrapping.** A struct System.String wraps every computed string. It could
   stay a bare string until something uses `__hash`.

### 4.3 Annotations are accessors

An annotation is a function the engine applies to an element. It is decided from the
schema (FR-023): the stored field if the schema carries it, otherwise the computation
(FR-022).

**The engine stays schema-agnostic.** The planner never inspects the schema. It emits a
deferred expression, and Spark chooses the branch once the element's type is resolved.
This is today's `ColumnFunctions.resolveOrElse`, a `RuntimeReplaceable` expression:

```
resolve_or_else(e, "__start", date_start(e.value))
  → GetStructField(e, "__start")    where e's type has __start  (stored)
  → date_start(e.value)             otherwise                   (computed)
```

The stored case resolves to a plain field read, which Parquet can prune and push down.
The same expression works inside a lambda, where Spark knows the lambda variable's type
by the time it resolves the expression.

**As built (ticket 43, owner, 2026-11-11):** the accessor is `AnnotationOrElse`, which is
`resolve_or_else` with one addition. A singular element is built under the traversal's null
guard, `CASE WHEN isnotnull(value) THEN struct(...) END`, and Spark reads a field through that
`CASE` as a `CASE` of the field, which Parquet cannot push down. `AnnotationOrElse` reads the
stored field past the guard, and past guards on a present constant, but not past any other
guard, such as a `where()`'s criteria. This relies on the trust contract: an annotation is null
exactly where its value is null (ticket 31). It is what lets date filters push down
(`ResolveOrNoneTest.accessorReliesOnAnAnnotationBeingNullWhereItsValueIs`).

**Deduplication key of a date (ticket 43, owner, 2026-11-11).** A date is deduplicated on a key
computed once per date: its text where it has no time part, and its range otherwise. The text key
relies on FHIR R4's rule that a date or dateTime without a time has no offset: `date` forbids
one, and `dateTime`'s grammar allows one only after `Thh:mm:ss`. Under the trust contract stored
data keeps the rule. Pathling's own `FhirDateTime` grammar is looser, and gives `2020-01-01Z`,
which compares equal to `2020-01-01` under `=`, a different key.

Building a System value needs a second deferred expression, **`resolve_or_none`**
(built in ticket 43). It projects the listed fields that the type has, and leaves the rest out
entirely:

```
resolve_or_none(e, ["__start", "__end"])
  → struct(__start, __end)     where e's type has both
  → struct(__start)            where it has only __start
  → no annotations             where it has neither
```

A field it leaves out is later read as absent, so the accessor computes it. This differs
from `resolve_or_null`, which would produce the field as null, and a null stored
annotation is read as an absent value.

```
start(e)   = e.__start               if e's schema has __start
           = date_start(e.value)     otherwise
numeric(e) = e.__numeric             if e's schema has __numeric
           = to_decimal(e.value)     otherwise
```

The same accessors serve FHIR and System values, primitive and complex. For a literal, the stored field is a
constant.

An operation asks only for what it needs:

| Expression                   | Builds                                                                                                                                                                                                                                                                           |
| ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Patient.birthDate` (output) | `value`                                                                                                                                                                                                                                                                          |
| `Patient.birthDate > @2000`  | The bounds the comparison needs: stored fields on the left, constants on the right                                                                                                                                                                                               |
| `birthdate=ge2000` (search)  | `__start` and `__end` as plain attributes, so they can be pushed down. `ge` follows the FHIR R4 prefix table: the target's upper bound is after the parameter's, or the parameter contains the target (#2915). A plain conjunct on the upper bound sits beside it (decision 144) |

Unused annotations are never computed. A stored one can still be read where the plan
stops Spark from pruning it. A plain `select` of `birthDate` reads `birthDate` only. The
same column in a view passes through a `Generate`, so the whole `_birthDate` is read,
although nothing is computed. That is one of the known exceptions in §6, question 5
(decision 143).

### 4.4 Keeping it lazy across boundaries

```mermaid
flowchart TD
  T["traversal<br/>struct(value, annotations)"] --> Q{"what does the<br/>operation need?"}
  Q -->|"output"| O["value"]
  Q -->|"comparison, arithmetic"| A["accessor<br/>stored field or computation"]
  Q -->|"lambda: where, select,<br/>forEach, repeat"| L["element struct crosses;<br/>accessors resolved<br/>by Spark inside"]
  L --> Q
  Q -->|"merge of different shapes"| M["keep value and the<br/>annotations all sides have"]
```

**Invariant:** only an accessor, emitted by the operation that consumes the annotation,
ever computes one. Traversal, conversion to System, crossing a lambda and merging never
fill an annotation in. An absent annotation stays absent; it is never filled with null,
because a null stored annotation is read as an absent value.

| Step                                         | Annotations                                                                                                                      | Computes an annotation       |
| -------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- | ---------------------------- |
| Traversal                                    | `struct(value, …)`, flat, with the named stored annotations (§4.1)                                                               | No                           |
| FHIR → System                                | `resolve_or_none`: stored annotation fields only; `id` and `extension` dropped. A decimal's value becomes `numeric(e)`, deferred | No                           |
| Crossing a lambda                            | The element struct crosses                                                                                                       | No                           |
| Merge                                        | `resolve_or_none` over the fields every side has; a literal's are constants                                                      | No                           |
| Function result, such as `toDate()`          | `value` only (rule A, §6 question 6)                                                                                             | No                           |
| Accessor, such as `start(e)` in a comparison | `resolve_or_else(e, "__start", date_start(e.value))`                                                                             | Only where nothing is stored |

1. **Within one expression:** the accessors build only what the operation reads.
2. **Across a lambda:** only the element struct crosses. Inside, the accessors emit
   the same deferred expressions on the lambda's element, and Spark resolves them per
   schema. This fixes ticket 43, finding 2.
3. **Merging different shapes** (`a | b` with one side annotated and one not, a FHIR
   date with `@2000`, `repeat`'s element type, `unionAll`): the result is
   a System value that keeps `value` and the annotation fields **every side has**. The
   rest are computed on demand. For example, `birthDate | @2000` over annotated data
   keeps the stored bounds, because the literal has them too; over unannotated data, the
   bounds are computed. A merge of identical FHIR shapes keeps every field. `iif` is
   not a merge here: the engine does not implement it (ticket 50); were it added, its
   branches would merge in the same way.

    The planner cannot tell whether shapes differ, so the existing deferred reconciler
    (`MergeCast` and `UnresolvedMergeCombination`, ADR-0002) decides, with one new rule:
    **annotation fields are intersected, not unioned.** It finds the annotation fields
    every operand has, and projects each operand with `resolve_or_none` over that set.
    `id` and `extension` are unioned for a FHIR result, and dropped for a System one (the drop
    is built with the switch, ticket 17). A structure that the intersection leaves with no fields,
    such as a metadata group that held only an annotation, is left out too, because nothing is
    stored in it and Parquet cannot write an empty structure (owner, 2026-11-11). Unioning an annotation would fill it
    with null on the side that lacks it, and a null stored annotation is read as an absent
    value. That would be silently wrong. A null `id` or `extension` is safe, because it
    means what an absent one means: no id, no extensions. A null annotation hides the
    value it should have described.

4. **Comparing and deduplicating** (`=`, `distinct()`, a union's deduplication) uses a
   key the type defines, never the element struct as such (decision 151). Spark's own
   equality over the struct would compare stored annotations, another producer's
   included, and equal values could compare unequal. An annotation enters a key only
   through its accessor.

    | Value                      | Compared as                                                                                                                                                        |
    | -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
    | FHIR primitive             | As if converted to its System type; the FHIR value may be read directly where the result is the same. `id` and `extension` take no part, whatever the switch (D14) |
    | FHIR Quantity, FHIR Coding | As if converted to System. A union returns the FHIR elements, first occurrence kept. `id` and `extension` take no part, as on main                                 |
    | Other complex FHIR value   | The element struct, with another producer's `__` fields stripped at every depth. Recognised annotations and nested `id` and `extension` stay                       |
    - **Quantity keeps main's semantics.** There is no rounding to `DECIMAL(38,6)`. A
      comparator gives empty. UCUM against non-UCUM is empty. Two non-UCUM quantities
      compare values where `code` and `system` are identical; a null `system` never
      matches.
    - **A complex value's children are still in the stored layout.** Only the root
      element is in engine form; a nested primitive is a plain value beside its stored
      `_x`. Recognised annotations can stay in the struct because the value determines
      them. That holds under `trust` and while the annotation step fills a whole dataset
      or none of it. Per-row fill (ticket 38) would require stripping them too.
    - **Stripping is planned from the schema.** It touches only the paths that carry
      foreign fields, and in data Pathling wrote it does nothing.
    - **A key is computed once per operation.** Deduplication pairs each element with its
      key, `transform(a, e -> struct(key(e), e))`, then deduplicates on the key, keeping
      the first element. A key of plain types can use Spark's own equality. Recovering the
      first occurrence without a pairwise pass is left to implementation.
    - **Deferred to an equality review** (ticket 26), with main's behaviour kept: primitive
      `id` and `extension`; FHIR quantities without a System form compared structurally
      (option C); nested-primitive deviations such as decimal scale; the fhirpath.js
      cases moved from 3.16.4 to 5.1.0.

### 4.5 External output

| Value                                | Output                                                                                                                                    |
| ------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------- |
| System value                         | Its value                                                                                                                                 |
| FHIR primitive                       | `value` as stored (D10, decision 142), whether the switch is on or off                                                                    |
| A primitive's annotation fields      | **Never** output as part of the primitive                                                                                                 |
| A System.Quantity's canonical fields | **Never** output: a returned System.Quantity is `{value, unit, code, system}` (decision 150, amended 2026-11-10; for review in ticket 40) |
| Ids and extensions                   | Only when navigated to (`.extension(…)`, `.id`, switch on), or inside a complex value output in its fitted shape (FR-059), `_x` included  |

**Decimals** are output by result type (D13, decision 147). The engine tells a stored decimal from a
computed one by the collection's definition, as it does for Quantity. It does not
inspect the schema. A union is stored only if all its operands are.

| Path                            | Stored decimal (`FHIR.decimal`)                                                                                                                                                          | Computed decimal (`System.Decimal`) |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| View column (already `STRING`)  | Today: the trimmed `DECIMAL(38,6)` text, so a stored `1.50` gives `"1.5"`. With ticket 16 (lexical decimals): **its stored text**, `"1.50"`. Only the values change, not the column type | The trimmed `DECIMAL(38,6)` text    |
| `fhirPathToColumn`, `$fhirpath` | `DECIMAL(38,6)`                                                                                                                                                                          | `DECIMAL(38,6)`                     |
| `toString()`                    | Its stored text                                                                                                                                                                          | As today                            |

Keys and comparisons stay numeric. The detection of stored against computed decimals is
built now (ticket 41), and the view output switches to the stored text in one change when ticket 16
lands. What `fhirPathToColumn` and `$fhirpath` return in general is specified by ticket
40, which absorbed ticket 47. Because of this, a decimal's element keeps `value`, its text, from now on.

### 4.6 Shared computation: memoise, do not group

`__start` and `__end` both come from one parse of the text. Instead of grouping them so
that the parse runs once, each annotation is its own scalar UDF over a **memoised** parse:

```mermaid
sequenceDiagram
  participant E as Spark task thread
  participant S as date_start(text)
  participant N as date_end(text)
  participant C as per-thread LRU cache
  E->>S: "1970-03"
  S->>C: get("1970-03")
  C-->>S: miss: parse and store
  E->>N: "1970-03"
  N->>C: get("1970-03")
  C-->>N: hit
```

A Spark task evaluates its rows one by one on one thread, so a `ThreadLocal` cache needs
no locking (a premise not yet checked on Photon or Databricks; the check goes to the profiling follow-up, #2889, not ticket 42, owner, 2026-11-10), and a row that reads no annotation costs nothing. The date range is already
a Java UDF (`DateRangeKind`), so the cache is plain Java and `fhir-schema` keeps to the
public Spark API.

Conditions:

- **An LRU of about 16–64 entries, not the last input only.** A plan can read the
  fields in separate passes, `transform(a, start)` then `transform(a, end)`. That gives
  s(a1), s(a2), … e(a1), e(a2), which a cache of one entry always misses.
- **Results do not change.** Cached values are immutable, the UDFs stay deterministic,
  and a parse failure is handled in each call, never cached.
- **#2594 still applies.** The cache saves the computation, but each field still
  evaluates its input. A traced input is still bound with `SqlFunctions.let`.

A miss costs one extra parse, never a wrong result.

### 4.7 Stored layout: flat annotations

Every annotation is one scalar field, in the container its element owns (decision 135).

| Type                    | Fields                                                                                                                                               | Example                                 |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------- |
| date, dateTime, instant | `__start`, `__end` (upstream names)                                                                                                                  | `_birthDate.__start`                    |
| decimal                 | `__numeric`                                                                                                                                          | `_valueDecimal.__numeric`               |
| Quantity                | `__canonical_code`, `__canonical_value_exact` (FlexiDecimal). Pathling does not write `__canonical_value` at the spec's fixed scale (§6, question 4) | `valueQuantity.__canonical_value_exact` |

The quantity follows the legacy (Bunsen) line, which already stores the canonical form
flat, exact and inside the element:

| Legacy                                | Proposed                  |
| ------------------------------------- | ------------------------- |
| `_code_canonicalized` (string)        | `__canonical_code`        |
| `_value_canonicalized` (FlexiDecimal) | `__canonical_value_exact` |

This replaces today's `__canonical_exact: struct<value FlexiDecimal, code>`, and
supersedes decision 137. The name says _code_, not _unit_: in FHIR, `Quantity.unit` is
the display text, and canonicalisation yields a UCUM code.

**There is no canonical system field.** Only a quantity whose system is UCUM, or a definite
calendar duration (`second`, `millisecond`), is canonicalised, and the result is always in
UCUM base units, so the canonical system would be `http://unitsofmeasure.org` in every row.
A quantity in any other system has no canonical fields, and its own `system` is stored
unchanged. Neither today's `__canonical_exact` nor the legacy line carries one. A system field
would be needed only if another system were canonicalised with codes that could collide with
UCUM's, which would be a new kind (decision 135 keeps the set closed).

**The exact value's scale is never negative.** A FlexiDecimal is an unscaled
`DECIMAL(38,0)` and a scale, and `ExactDecimal.normalize` (in `utilities`; `FlexiDecimal`
delegates to it) raises a negative scale to 0.
So 72.50 kg is stored as `{ value: 72500, scale: 0 }`, not `{ value: 725, scale: -2 }`.
D6 (decision 149) proposes upstream, as a SHALL, that equal quantities have byte-equal
canonical values, which makes stripping trailing zeros a release requirement. Stripping
therefore stops at the decimal point: it never produces a negative scale.

**A field missing from the schema is harmless.** Each field is decided separately
(FR-023). If the schema has `__start` but not `__end`, the lower bound is read and the
upper bound is computed, with one parse thanks to the cache. Inconsistencies within a
row, such as a null annotation beside a present value or a stale annotation, are left
to validation and `trust` (tickets 31 and 38) under any layout.

## 5. Alternatives

| Option                                            | Idea                                                                                                     | Why not now                                                                                                                                                                                                                                                                 |
| ------------------------------------------------- | -------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **B: several columns**                            | A representation holds parallel `values` and `groups` arrays and zips them only at lambda boundaries     | It zips at every `where`, `forEach` and `repeat` anyway, because of closure. It must keep positions aligned through `removeNulls` and `flatten`, handle `_x` without `x` (decision 72), and must not duplicate traced operands. Held as a fallback if A is markedly slower. |
| **C: a Catalyst rule**                            | Keep A, and add a rule that simplifies a field read through the engine's struct and `CASE WHEN` builders | Adds a custom rule to maintain across Spark upgrades. Held as a fallback if A cannot prune or push down.                                                                                                                                                                    |
| **D: store pre-zipped**                           | Store `array<struct{value, id, extension, …}>`                                                           | Breaks the PoF spec's JSON-shaped layout, the JSON projection (ticket 35) and legacy parity.                                                                                                                                                                                |
| **Grouped annotations** _(for review)_            | `__bounds{low, upper}` and `__canonical{value, code}` as structs                                         | The struct guarantees that both fields are in the schema, but its fields are still nullable in every row, and it brings back grouping in the engine. It deviates from upstream's flat `start` and `end`. **To discuss.**                                                    |
| **Renaming to `__bound_low` and `__bound_upper`** | Match FHIRPath's `lowBoundary()` and `highBoundary()`                                                    | Deviates from upstream with no functional gain.                                                                                                                                                                                                                             |

## 6. Open questions

1. **Grouped or flat annotations.** Flat is proposed; grouped is the alternative to
   discuss (§5). Left as flat for now (owner, 2026-11-10), with the owner's argument for
   grouping recorded. The measurement below does not gate ticket 42, which builds flat;
   the question is parked (owner, 2026-11-10):
    - **For grouping, one annotation per kind** (`__range{start, end}`,
      `__canonical{code, value}`): the engine needs both fields of a kind, and one alone
      is of little value. Every date comparison reads both bounds of each operand, and a
      canonical code without its value is useless. Grouping removes the partial schema,
      makes FR-023 and the merge rule work per kind, and matches today's stored
      `__canonical_exact`. Decision 152's rule still holds: a `__` field's value may be a
      struct.
    - **Against:** it deviates from upstream's flat `start` and `end`, a second
      amendment through ticket 46; grouping by use partly reverses ticket 42's case for
      freeing the layout from the computation; the struct still allows a null field in a
      row; and decisions 135, 149 and 152, §4.7, FR-005 and the examples change. Inside a
      lambda, `date_range(v).start` and `.end` still need the per-thread memoisation
      (§4.6), as flat fields do.
    - **To measure before deciding:** search reads one bound (`ge` reads `__end`) and
      relies on Parquet pushdown. Spark pushes down predicates on nested struct fields
      (`nestedPredicatePushdownEnabled`, Spark 3.1 and later), but this is not measured
      for `_birthDate.__range.end`. If it pushes down, grouping per kind is the better
      fit.
    - **A cost of flat annotations at ingest (owner, 2026-11-10).** Computing a quantity's
      canonical code and value as two scalar functions over one memoised canonicalisation costs
      about 9–11% more at ingest than one grouped function returning both, once the fields are
      passed as columns: the second call's cache work and input conversion, while encoding the
      output is negligible
      ([evidence](../evidence/ticket-42-memoisation.md#profiling-the-quantity-slowdown-owner-2026-11-10)).
      A grouped annotation would be computed by one call. The cost falls on ingest only; the engine
      reads stored annotations where they are present.
2. **`$fhirpath` results on the server.** Decided (owner, 2026-11-06): a FHIR primitive
   in a typed `Parameters` result carries its value only, as every other external
   output does (§4.5). Its extensions are returned only when the expression asks for
   them with `extension()`.
3. **Upstream, through ticket 46:** propose flat quantity annotations, and point out that
   the spec's `canonical` table (`{value, code}`) contradicts its example, which shows a
   whole canonicalised Quantity.
4. **Whether to emit `__canonical_value`** (the spec's fixed scale) beside the exact
   value. Decided (owner, 2026-11-06): no; Pathling writes the exact value only. The
   fixed-scale value would let quantity comparisons skip row groups, and is a
   candidate for the performance follow-up raised through ticket 26.
5. **How the element meets the §2 constraint on unused metadata.** Decided in decisions
   140, 141 and 143:
    - The element carries the named annotations, not the raw `_x` (D2), and ids and
      extensions only with the switch on (D14). The engine does no FHIRPath-level
      analysis of which fields an expression uses (P0), so shaping each element per
      expression (L1) is not built.
    - Reads are pruned by the shapes the engine emits (L2, decision 143): compute-first (deferred
      until Pathling builds on a Spark that prunes through it; §8), existence rewrites, and pairing a repeating primitive with
      `arrays_zip(x, _x.__start, _x.__end)`, each extracted array guarded with
      `coalesce(x, array())`. Tests assert the plan shape and equal results.
    - Known exceptions: a singular annotated output reads its annotation fields;
      `period.start` reads `_start`; a repeating primitive below a repeating parent reads
      its whole `_x`; and on Spark 4.0–4.2 most views still read their repeating parents
      whole (on 4.0.2 these shapes pruned 4 of 26 views).
    - A Catalyst rule that prunes through higher-order functions (option C, D3b) is a
      separate optimisation experiment, tried regardless, and not the remedy for an H1
      regression ([evidence](../evidence/annotations-design-lambda-pruning-rule.md)).
6. **Which form is the truth for a computed System value.** Deferred (owner,
   2026-11-06) until quantity or date arithmetic is designed; neither is implemented
   (`MathOperator` rejects both). A System value with annotations holds two forms of
   one value, and an operation that changes `value` but passes its operand's annotation
   fields through leaves a stale annotation. The accessor prefers a present annotation, so
   later comparisons would be silently wrong.
    - **Default until then, rule A:** an operation that produces a new value produces no
      annotations. Annotations enter a System value only by conversion from FHIR, as
      literal constants, or by a merge (§4.4); any other result is `value` only, and an
      accessor computes an annotation where it is read. The one value-changing function
      on an annotated type today, `toQuantity(unit)`, may instead carry the canonical
      form over, because a change of unit leaves it unchanged. A quantity parsed from text by
      `toQuantity()` carries the canonical form computed as a literal's is, from its value at
      eight fractional digits, which its six-place value has lost (#2893, owner, 2026-12-02).
    - **Quantity, to consider:** a two-way form. `unit`, `code` and `system` are
      required; `value` and the canonical form are each optional, at least one present,
      and each derived from the other where absent (UCUM in either direction). An
      operation writes only the form it computed: cross-unit `+` and `-` in canonical
      space write the canonical form, and the value is derived where read. A quantity
      with no canonical form (not UCUM, or a calendar duration above seconds) must carry
      `value`. This would amend decision 150's rule that arithmetic takes its canonical
      form from the decimal.
    - **Dates, to consider:** the range cannot be the truth. It loses the offset and the
      absence of a timezone, and date arithmetic is not closed over ranges
      (`@2024-02 + 1 month`, and the clamping of Jan 31 + 1 month). A structured form,
      `{local timestamp, precision, offset}`, from which both the range and the text
      derive, is the candidate.
    - **Tests:** the ticket that builds the arithmetic adds a test-time check that every
      System value it produces has annotation fields equal to what its accessor would compute.

## 7. How the design is validated

Ticket 43's plan tests, run against today's code first as a baseline:

- An output-only date under a repeating parent, with no date computation in the
  optimised plan, and the same after `where()`.
- A merge of different shapes.
- `birthdate=ge2000` and `where(birthDate >= @2000)` over annotated Parquet, checked
  against the scan's pushed filters.

Ticket 42's evidence:

- The parse runs once per value, singular and repeating, inside a lambda, and in
  separate passes.
- A traced input fires once.
- Throughput against today's grouping with `bindOnce`, on the existing benchmark.

If A is markedly slower than B or C on these, those options are reconsidered.

## 8. Consequences

- **Spec:** FR-005 is rewritten as flat quantity fields, and decision 137 is superseded.
  FR-059's System types are amended by decision 150: System.Quantity is `{value, unit,
code, system}`, its `value` a `DECIMAL(38,6)` with no `_value` group, its flat canonical
  annotations available or computed on demand rather than always filled, and with no `id`
  or `comparator`; System.Coding has no `id`. In code, `QuantityEncoding` changes its value
  type, and the canonical accessor is emitted on the FHIR operand. Decision 135 is kept
  and refined by §4.1–4.4.
- **Code, dates:** `SystemDateTime`'s eager `range`, the struct-returning `date_range`,
  `resolveFieldsOrElse`, and `bindOnce` in `TemporalComparator` and `DateMatcher` are
  replaced by accessors and memoised `date_start` and `date_end`.
- **Code, decimals:** the element keeps its text; `__numeric` becomes an accessor.
- **Code, implicit conversion:** every operation that accepts System types applies the
  FHIR → System conversion through one shared step. For dates the step replaces today's
  eager `SystemDateTime`. For decimals it is new, because traversal currently yields the
  number, and each place that uses `DecimalCollection`'s column directly gains it. A test
  runs the cases for each annotated type over annotated and unannotated data and checks
  the results are the same, including values whose text and number order differently
  (`"10"` against `"9"`, `1.0` against `1.00`).
- **Code, quantities:** `QuantityCanonicalKind` gets flat fields over one memoised
  canonicalisation, and `QuantityEncoding.compareCanonical` reads plain fields.
- **Code, views:** the accessors need no change to `UnnestingSelection`,
  `RepeatSelection` or `ProjectionClause`. They emit deferred expressions, so they need
  nothing beyond the column that `copyOf(Column)` already provides. L2's compute-first
  would change where views generate, but it is deferred (below).
- **Code, switch (D14, decision 141):** a configuration option, off by default. Traversal
  puts `id` and `extension` into the element only when it is on. With it off, `x.extension(…)`
  and `x.id` on a primitive are empty, with no error. Built in ticket 52 as
  `FhirpathConfiguration.readPrimitiveMetadata`, set for views and `PathlingContext` by
  `PathlingContext.Builder.readPrimitiveMetadata`, and not on `QueryConfiguration`, so that the
  server cannot set it (owner, 2026-11-13). With it on, the engine resolves every resource under definitions that wrap
  each primitive's (`PrimitiveMetadata`), which give a primitive the children `id` and
  `extension` and travel with a collection wherever its definition does; traversal pairs every
  primitive with its group by position (`StoredPrimitive`, `SystemDateTime`, `StoredDecimal`),
  and the one conversion step, `Collection.toEngineForm()`, drops `id` and `extension` (D8).
  Comparison operands, typed function arguments, `castAs`, Boolean and string coercion and
  output all take that step, except a date compared, whose comparator reads only its text and
  bounds, so that a filter on a stored bound is still pushed down; a merge of FHIR primitives
  unions the two fields by name (D9), and compares and deduplicates by value (decision 151).
- **Code, emission shapes (L2, decision 143):** compute first, then generate (deferred,
  below); existence
  tests (`exists()`, `count()`, multi-column `where`) are rewritten into the checked
  forms; a repeating primitive is paired as
  `arrays_zip(x AS value, _x.__start AS __start, _x.__end AS __end)`, its inputs aliased
  so the fields match the singular form (§4.1), with `coalesce(x, array())` guards on
  extracted arrays and never around `transform`. Tests assert the plan's shape and equal
  results, that the zipped fields carry those names, and that the aliases add no
  projection that blocks pruning.
  **Compute-first is not emitted for now** (owner, 2026-11-12, ticket 51). Once a view's
  generator reads an attribute, Spark's `InferFiltersFromGenerate` adds
  `size(e) > 0 AND isnotnull(e)` beneath the projection, so the view's whole result is
  evaluated three times a row, and on Spark 4.0.2, which Pathling builds on, the shape
  prunes nothing in return. It is to be emitted when Pathling builds on a Spark that
  prunes through it (4.3 in the evidence), as a select of the result under an alias
  followed by `inline` of that column in `Projection.execute`, with the cost of the
  inferred filter measured then. The existence forms and the pairing are emitted.
- **Code, decimal detection (ticket 41):** a decimal is classed as stored or computed
  from the collection's definition, as Quantity is (`QuantityCollection.holdsStoredQuantities`).
  A union is stored only if every operand is.
- **Code, merges:** the deferred reconciler (`MergeCast`, `UnresolvedMergeCombination`)
  intersects annotation fields at every depth, leaving out any structure emptied by it (ticket
  43), and drops `id` and `extension` for System results (ticket 17, with the switch).
- **Code, comparison keys (decision 151):** the whole-struct `array_distinct` and
  `array_union` in `CombiningLogic` and `Collection` are replaced by deduplication on a
  key computed once per element. Primitives compare by System value, ignoring their annotation fields.
  Complex values other than Quantity and Coding strip another producer's `__` fields by
  a schema-planned projection. `QuantityComparator` and `CodingEquality` keep their
  semantics.
- **Code, new expression:** `ResolveOrNone`, a `RuntimeReplaceable` beside `ResolveOrElse`
  and `ResolveOrNull`, used to convert FHIR to System and in merges.

### Order of work

1. Record the decisions in tickets 42 and 43, and open the FR-005 review. Done (2026-11-10): ticket 42 writes the baseline plan tests (step 2), memoises the shared computation (step 5) and changes quantities (step 7); ticket 43 builds the emission shapes (step 4) and the accessor model (step 6); the switch (step 3) moves to ticket 17. Ticket 43 was split (owner, 2026-11-11): it built the accessor model for dates and the comparison key; decimals and System.Quantity are ticket 50, and the emission shapes, the level tests and the by-example tests are ticket 51.
2. Write ticket 43's plan tests against today's code.
3. Add the primitive-extensions switch (D14).
4. Emit the L2 shapes, with their plan-shape tests.
5. Prototype memoised `date_start` and `date_end`, and measure.
6. Prototype the accessor model for dates, and rerun step 2.
7. Change quantities after the FR-005 review.

## Amendment, 2026-11-13 (decision 154): primitive metadata is always on

The switch of D14 (decision 141) is removed. Wherever this document speaks of the switch (§2, §4.1 and
its switch table, §6, §8 and the code list that names `FhirpathConfiguration.readPrimitiveMetadata` and
`PathlingContext.Builder.readPrimitiveMetadata`), read it as the single mode that was "on": every
primitive reached by traversal is `struct(value, id, extension, <annotation fields>)`, and
`id` and `extension` are read from `_x` by name wherever the element is read. A primitive leaves the
engine as its bare value, by `toEngineForm()`, unless the expression ends in `id` or `extension`.
Search converts a wrapped primitive and leaves a stored quantity as held (ticket 54). The "switch off"
rows of §4.1 and the exceptions to the §2 pruning constraint that they covered are no longer met; an
optional switch is ticket 55 (Optional switch to skip reading primitive metadata), to triage in stage 5.

_Built (ticket 54, 2026-11-13)._ Three consequences surfaced in the build, each kept to what the
existing tests required:

- **Pushdown through the element's guard.** With metadata read, a singular primitive's guard is
  `isnotnull(value) OR isnotnull(_x.id) OR isnotnull(_x.extension)`, which the annotation accessor
  (`AnnotationOrElse`) did not see through, so a filter on a stored date bound stopped reaching the
  scan. The accessor now sees through a disjunction of presence tests where one of them tests the
  value: the guard is then false only where the value is absent, and the annotation is null there
  too (ticket 31's trust contract).
- **Search keeps a date as held.** `SearchColumnBuilder.matchedColumn` converts a wrapped primitive
  to its System value, except a date, whose matcher reads only its text and bounds, as a comparison
  does (§8); converting it would keep the filter on a stored bound from being pushed down.
- **A null decimal item stays one when converted.** Conversion leaves out a decimal element without
  a value, a structure whose value is null, but keeps every null item as it is: a decimal whose
  text does not decode, which §4.1 and ticket 50 make a null item under a repeating parent, and
  equally an element absent at a position of a repeating parent, wherever one reaches the
  conversion.
