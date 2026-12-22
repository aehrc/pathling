# Feature Specification: Check schemas early, and read invalid values as empty

**Feature**: `2884-schema-check-invalid-as-empty`
**Created**: 2026-11-24
**Revised**: 2026-12-02 (owner grilling session: schema check, invalid values as elements, safe
conversions; then the decisions on the critical review and the plan, research.md R17 to R30); 2026-12-03
(null positions are dropped on traversal, R31, reversing R27; column values, R32; then the owner's
decisions on the readiness review, reversing R21, amending R26 and R28, and R33; then the owner's
decisions on the second review, amending R29 and adding R34 and R35); 2026-12-04 to 2026-12-08 (R36 to
R39); 2026-12-09 (an element the definitions do not describe is dropped from an inferred schema with a
warning, a name that matches an element's only when case is ignored included, R40)
**Status**: Ready
**Rescopes**: [#2921](https://github.com/aehrc/pathling/issues/2921) (Run the engine in trust mode so
conformant data gives correct answers) and [#2884](https://github.com/aehrc/pathling/issues/2884) (Handle
non-conformant data beyond trust: modes, validate and schema checks).
**Delivers for**: [#2881](https://github.com/aehrc/pathling/issues/2881) (Load FHIR resources with a
schema defined up front), whose FR-006b and FR-006c are met by the schema check of this specification.

## Background

`specs/001-parquet-on-fhir` left ingest and the engine in `trust`: on data that does not conform, behaviour
is undefined, which may mean an error or a wrong answer (FR-063 there). #2884 planned a ladder of modes
(`strict`, `tolerate`, `repair`), a reporting dimension, a `validate` operation and ingest presets on top of
it, following `specs/001-parquet-on-fhir/evidence/ingress-strictness/README.md`.

This specification replaces both with **one behaviour and no modes** (owner, 2026-11-24, revised
2026-12-02):

- **Conformant data gives correct results.** The property "No loss on conformant input" holds: for input
  that conforms at levels 1 to 4 (container format, FHIR encoding, structure, value), ingest and the engine
  lose nothing and give correct answers, apart from a closed list of exceptions. Level 5 (bindings, minimum
  cardinality, invariants, profiles) is not part of conformance: data breaking only level 5 is conformant.
- **A schema that does not comply fails early.** Before any row of a resource type is stored or queried,
  the schema it is read with is checked against the schema the definitions derive. This covers the schema
  Spark infers from a JSON or XML batch, a defined schema given by the user, and the schema of stored
  Parquet or Delta data. A schema that does not comply fails that resource type, with an error naming
  where, whatever made it so. For an inferred schema, that includes a single value whose JSON form changed
  the type Spark inferred.
- **A batch read with a defined schema is checked as one without.** Its input is inferred and checked
  before any row is stored, and the defined schema gives the shape it is stored in. A stream with a defined
  schema cannot be inferred. In both, a value that does not fit its field is absent (FR-008, amended
  2026-12-10).
- **The engine never fails on a value.** Once data is stored, no value makes a query fail.
- **Invalid values of parsed-text types are elements.** A `date`, `dateTime`, `instant`, `time` or
  `decimal` value outside its lexical space is still an element: it exists, is counted and keeps its
  position. It becomes empty only where it is converted to a FHIRPath System type. A native value that its
  Spark type cannot hold, such as an integer out of range, is absent.
- **Conversions are safe.** Every conversion uses `try_cast` semantics, or a parse that gives null on
  failure, whatever `spark.sql.ansi.enabled` is set to. Nothing checks a value against its FHIR regex.
- **Silent.** There are no findings, warnings, modes or validation. Validation up to level 5 is expected to
  be a separate product.

The conformance levels, the kinds of primitive and the properties referred to throughout are those of
[`docs/conformance.md`](../../docs/conformance.md).

## User Scenarios & Testing _(mandatory)_

### User Story 1 - A schema that does not comply fails early (Priority: P1)

A data engineer loads FHIR JSON, XML, or Parquet and Delta written by another tool, with or without a
defined schema. Where the schema the data will be read with does not comply with the definitions, the read
of that resource type fails before any row is stored or queried, with an error that names the resource
type, the path, the type expected and the type found. For an inferred schema the type expected is the
FHIR type with the type, or types, a valid value is inferred as, such as `integer (inferred as bigint or a decimal of scale 0)`;
for a layout it is the FHIR type with its stored type. Other resource types of the same source stay
readable.

**Why this priority**: A mismatch in the schema affects every row, so it is cheaper and clearer to refuse it
once than to make each value absent. It is also the check #2881 depends on for defined schemas.

**Independent Test**: For each kind of schema (inferred from JSON, inferred from XML, defined, stored), read
datasets whose schema has a primitive of the wrong type, a cardinality that contradicts the definitions, an
undescribed field and a known annotation of the wrong type, and check which fail, with what error, and that
no Spark job beyond inference runs before the failure.

**Acceptance Scenarios**:

1. **Given** a JSON batch where one Patient has `"multipleBirthInteger": "5"`, **When** Patient is read
   without a defined schema, **Then** the read fails before any row is stored, naming `Patient`,
   `multipleBirthInteger`, the expected FHIR type with the type a valid value is inferred as, and the
   `string` found: `expected integer (inferred as bigint or a decimal of scale 0), found string`.
2. **Given** a JSON batch where `"family": 123` is the only form of `family`, **When** it is read, **Then**
   it fails as in scenario 1: a number is not accepted where a string is declared.
3. **Given** a JSON batch where one integer is written `1.0`, or is beyond the range of `long`, or where
   one decimal is the JSON string `"abc"`, **When** it is read, **Then** it fails: the column is inferred
   as `double`, a decimal type or `string`, which the declared type does not accept.
4. **Given** a JSON batch where every occurrence of `active` is `null`, of `given` is `[]`, or of
   `maritalStatus` is `{}`, **When** it is read, **Then** it passes, and the element is absent: inference
   leaves the field out.
5. **Given** a JSON batch where `name` is `[]` in some rows and holds names in others, **When** it is read,
   **Then** it passes, and the `[]` rows have no name.
6. **Given** a JSON batch where every `MolecularSequence.quality.roc.score` is `[null]` beside a `_score`
   holding an extension, **When** it is read, **Then** it passes. With primitive metadata stored, each item
   is kept as an item with no value and its extension (FR-013); without it, the field is absent.
7. **Given** XML where a repeating element occurs once, a singular element occurs twice, or a complex
   element holds only text, **When** it is read, **Then** the first passes and the other two fail (R33).
8. **Given** a JSON batch, or XML, with an element the definitions do not describe, **When** it is read
   without a defined schema, **Then** the element is dropped, the read passes, and one warning is logged
   for the resource type naming the paths dropped:
   `Patient: dropped fields not defined by FHIR R4: favouriteColour` (FR-006, FR-018, R40).
9. **Given** a defined schema with a field the definitions do not describe, or with
   `multipleBirthInteger` as `long` where the layout stores `int`, **When** it is used for any read,
   `encodeWithSchema` or `encodeBundleWithSchema`, **Then** it fails with no Spark job.
10. **Given** stored Parquet with `Patient.multipleBirthInteger` stored as `long`, a decimal stored as a
    Parquet decimal, or a top-level column `_rescued_data`, **When** Patient is read, **Then** the read
    fails.
11. **Given** stored Parquet that holds only some of the fields the layout defines, **When** it is read,
    **Then** it passes, and the missing elements are absent.
12. **Given** stored Parquet with a `__numeric` of type `string`, and another with an unknown field `__foo`,
    **When** each is read, **Then** both pass, the `__numeric` being left out with a warning (amended
    2026-12-22, #3042) and `__foo` being ignored.
13. **Given** an NDJSON source holding Patient and Observation where only Patient's schema fails, **When**
    Observation is read, **Then** it succeeds.
14. **Given** a JSON batch, or XML, with a field whose name matches an element's only when case is ignored
    (`Gender` beside or instead of `gender`, before or after it, or `name.Family`), in the same resource or
    in another, **When** it is read without a defined schema, from files, documents or bundles, whatever
    the session's `spark.sql.caseSensitive`, **Then** the read succeeds, the variant is dropped and named
    in the warning, and `gender` and `name.family` hold exactly their own values, absent where only the
    variant is present (FR-006, R40).

---

### User Story 2 - Conformant data gives correct answers, and the behaviour is documented (Priority: P1)

An analyst loads FHIR data that conforms at levels 1 to 4 and queries it. Every answer is correct, apart
from the documented exceptions. The documentation states the rule for conformant and non-conformant data,
so the analyst knows what to expect from data of uncertain quality without reading the code.

**Why this priority**: It is the guarantee every other story is measured against, and the part of #2921
that remains.

**Independent Test**: Run the full test suite over conformant data, and the new timezone tests; read the
documentation page.

**Acceptance Scenarios**:

1. **Given** a `dateTime` and an `instant` with a time but no timezone, **When** they are ingested and
   compared, **Then** both are stored unchanged and compared as today, as valid values.
2. **Given** conformant data in every test suite, **When** the suites run, **Then** they pass, and no
   conformant schema fails the check of US1.
3. **Given** the documentation, **When** a user reads it, **Then** it states that conformant data gives
   correct results except for the listed exceptions; that a schema which does not comply fails early,
   including an inferred schema changed by one value; that no value fails a read, with a defined schema or without; that
   the engine never fails on a value; that invalid values of parsed-text types are elements that convert to
   empty; that a null position of an array is dropped unless stored metadata backs it, with the worked
   examples of FR-021; that level 1 still fails the read; and that validation is not provided.

---

### User Story 3 - Values the schema check cannot see do not fail a load (Priority: P1)

A data engineer ingests an extract whose schema complies, but some of whose values are wrong: an integer out
of range for its field, an impossible date, an XML decimal that is not a number, an empty string, an XML
integer that is not a number. Without a defined schema the load succeeds, and no query over the stored data
fails.

**Why this priority**: Within a compliant schema, a load that fails on one bad value in millions blocks all
analysis of an extract.

**Independent Test**: Ingest fixtures holding each value-level case, in JSON, in XML and as stored Parquet,
and check the stored data; repeat with a defined schema and check that it fails where FR-008 says.

**Acceptance Scenarios**:

1. **Given** JSON with `"valueInteger": 99999999999`, inferred as `long` where an integer is declared,
   **When** it is ingested without a defined schema, **Then** the load succeeds and the value is absent.
2. **Given** XML `<multipleBirthInteger value="abc"/>`, **When** it is ingested, **Then** the load succeeds
   and the value is absent.
3. **Given** JSON `"birthDate": "2020-02-30"`, or XML `<valueDecimal value="abc"/>`, **When** it is
   ingested with annotations enabled, **Then** the load succeeds, the text is stored as received, and its
   annotations are null.
4. **Given** `"family": ""` or `"birthDate": ""`, **When** it is ingested, **Then** it is absent, whether
   or not the field has string content in other rows (ADR-0012, amended 2026-12-10; formerly stored as
   `""` beside string content, R36). Where the other rows hold a number or a boolean, the field is inferred as `bigint`, `double` or
   `boolean`, which neither element accepts, so the check fails before any job (FR-004). For an element
   that accepts that type, such as `"multipleBirthInteger": ""` beside `5` or `"active": ""` beside
   `true`, the check passes and the value is absent (FR-008, amended 2026-12-10; formerly the read failed
   while it ran, R36).
5. **Given** a resource that is not well-formed JSON or XML, **When** it is ingested, **Then** the read
   fails, as today.
6. **Given** a defined schema and a document with `"multipleBirthInteger": "5"` or `1.5`, **When** it is
   read in a batch, **Then** the check fails before any row is stored, as it does without a defined schema;
   with `99999999999`, the value is absent. In a stream, each fails the read as it runs (amended
   2026-12-10).
7. **Given** a defined schema and a document with `"family": ["A", "B"]` where `family` is singular,
   **When** it is read in a batch, **Then** the check fails before any row is stored with
   `Patient: name.family: expected string, found an array of string`, as it does without a defined
   schema; in a stream, or a batch that skips the input check, `family` is stored as the text `["A","B"]`
   (a documented divergence; amended 2026-12-10, formerly stored as text in a batch too).
8. **Given** the same conformant content in JSON and in XML, **When** each is ingested, **Then** the stored
   data is equal, with decimals equal in value rather than in text.
9. **Given** stored decimals with the text `1.50`, `1e400`, `+1`, ` 1.5`, `1.`, `007`, `+.5`, `+-1`, `1d`
   and `abc`, **When** the resources, or the elements, are written to JSON, **Then** no write fails, the
   first seven are written as the JSON numbers `1.50`, `1e400`, `1`, `1.5`, `1`, `7` and `0.5`, and the
   last three are left out, while their ids and extensions are written (FR-010a).

---

### User Story 4 - Null positions are dropped unless metadata backs them (Priority: P1)

A repeating element holds items, some of them null. A null position is dropped on traversal, primitive or
complex, at every level, as Pathling 10.x does at the top level and under a singular parent, so the items
after it move up. A primitive whose value is null but whose metadata holds an id or extensions is valid
FHIR: where that metadata is stored, it stays an item with no value. Where it is not stored, the element
has nothing left and is dropped like any other null, so positions in such an array depend on the metadata
option, and the documentation says so.

**Why this priority**: Today the engine keeps a null position under a repeating parent and drops it under a
singular parent or at the top level, so the same array counts differently depending on where it sits. A
bare `null` in an array is not valid FHIR JSON, and keeping every position would need a change to the
engine's representation of items out of proportion to the benefit (research.md R31). A primitive with
extensions and no value is valid FHIR, and must keep its extensions where they are stored.

**Independent Test**: Query arrays mixing values and nulls, primitive and complex, at the top level and
under singular and repeating parents, with and without metadata backing the nulls, with the metadata option
on and off, after ingest and when stored directly.

**Acceptance Scenarios**:

1. **Given** `given: ["Ann", null, "Peter"]`, **When** it is queried with the metadata option on or off,
   **Then** `given.count()` is 2, `given[1]` is `"Peter"` and `given[2].exists()` is false.
2. **Given** a complex array `name: [{"family": "A"}, null]`, **When** it is traversed, **Then**
   `name.count()` is 1. The same holds for a null position under a singular parent
   (`maritalStatus.coding`) and under a repeating parent (`contact.telecom`).
3. **Given** `given: [null, "Bob"]` with `_given: [{"extension": [...]}, null]` and the metadata option on,
   **When** it is queried, **Then** `given.count()` is 2, `given[1]` is `"Bob"`, `given[0].exists()` is
   true, `given[0].extension.count()` is 1, and `given[0] = 'x'` is empty.
4. **Given** the same data with the metadata option off, **When** it is ingested and queried, **Then**
   `given.count()` is 1 and `given[0]` is `"Bob"`.
5. **Given** more `_given` groups than `given` values, or `given: []` beside a `_given` holding groups, with
   the metadata option on, **When** it is ingested, **Then** every group holding an id or extensions is kept
   as an item with no value at its position.
6. **Given** an array of dates `["2020-01-01", "2020-02-30"]`, **When** it is queried, **Then** `count()`
   is 2: invalid items are items (US5).
7. **Given** a `forEach` over `given: ["Ann", null, "Peter"]` in a view, **When** it runs, **Then** it gives
   two rows. Over the data of scenario 3 with the metadata option on, it gives two rows, the first with a
   null column.

---

### User Story 5 - Invalid values are elements that convert to empty (Priority: P1)

An analyst queries data, ingested or stored by any writer, holding values outside their datatype's lexical
space: an impossible date, a decimal that is not a number. Such a value exists and is counted. Any operation
that needs its System type treats it as empty. No query fails.

**Why this priority**: Today an invalid stored date fails every comparison with an error naming neither the
resource nor the path, and an invalid decimal silently disappears. The two must agree, and match FHIRPath's
type model.

**Independent Test**: Write PoF data directly with invalid values of every parsed-text type, with and
without annotations, and run existence, counting, type tests, comparison, equality, arithmetic, conversion
functions, collection operations, search and SQL on FHIR columns over it.

**Acceptance Scenarios**:

1. **Given** a stored `birthDate` of `2020-02-30`, **When** `birthDate.exists()`, `birthDate.count()` and
   `birthDate.is(date)` are evaluated, **Then** they are true, 1 and true.
2. **Given** the same value, **When** `birthDate > @2000-01-01`, `birthDate = birthDate`,
   `birthDate.toString()` or `birthDate.toDate()` is evaluated, **Then** the result is empty and
   `birthDate.convertsToDate()` is false. `'2020-02-30' in birthDate.toString()` is false, because the
   collection side is empty, and `birthDate.toString() in ('a' | 'b')` is empty, because the item side is
   empty (FR-015.3). The query succeeds.
3. **Given** a stored decimal `abc`, **When** `value.exists()` is evaluated, **Then** it is true, and
   comparison and arithmetic over it give empty.
4. **Given** a stored `time` that does not parse, **When** it is compared, **Then** the result is empty.
5. **Given** the same invalid values with annotations computed by Pathling and without annotations,
   **When** the same queries run, **Then** the answers are identical.
6. **Given** a SQL on FHIR column selecting the invalid `birthDate` or decimal, with or without an
   `sqlType`, or selecting `birthDate.toString()`, **When** the view runs, **Then** it holds NULL: an
   invalid value has no System value. A `collection: true` column over the decimals `1.5` and `abc` holds
   `["1.5"]` (FR-017, FR-017a).
7. **Given** a FHIR search on `birthdate` over the invalid value, **When** it runs, **Then** the resource
   does not match and the search succeeds.
8. **Given** a valid decimal written directly with the stored text `1.50`, **When** `value.toString()` is
   evaluated, **Then** the result is `1.5`, the representation of the engine's System Decimal, as for a
   computed `1.50`; a column selecting `value` gives `1.50` (FR-017).

### Edge Cases

- **Mixed batches.** Spark widens a column whose rows disagree, and the check sees only the widened type.
  Clashing primitives widen to `string`. Where a string is declared, wrong rows beside right ones therefore
  pass: `["Smith"]` beside `"Smith"` stores the array as its JSON text. Where another type is declared,
  the widened `string` fails: `5` beside `"5"` for an integer. This is a documented divergence (FR-022).
- **Empty content.** Inference leaves out a field that holds only `null`, only `[]`, or only `{}` across
  the batch, so it is absent. In a batch where the field has content in other rows, a singular `null` and
  `[]` are absent, a `null` inside an array is dropped unless stored metadata backs it (FR-013), `{}` is
  stored as a structure with every field null, so it exists, and `""` beside string content is absent
  (ADR-0012). Beside a number or a boolean, `""` gives the field the other rows' type. Where the
  element accepts that type (an integer, decimal or boolean element, such as `multipleBirthInteger` or
  `active`), the check passes and the value is absent, as a wrong JSON type for a native field is (FR-008,
  amended 2026-12-10); where it does not (a text or date element, such as `family` or `birthDate`), the
  check fails before any job (FR-004). A field holding only `""` across the batch is absent (R36); for a parsed-text type `""` is an invalid value
  (FR-012). Whether `{}` exists therefore depends on the rest of the batch (FR-022).
  In XML, a complex element with content in no row of the batch (`<meta/>`) is inferred as text and
  fails the check (FR-005, R33); it breaks FHIR's invariant ele-1. Beside content in another row it
  passes.
- **Structures are left as stored.** A structure whose fields are all null, or all hold invalid values, is
  present. No emptiness is computed from the leaves up.
- **Text-only types** (`string`, `code`, `id`, `uri` and the like) are not checked against their regex and
  are kept as received.
- **Native values within range.** A `positiveInt` of `0` or an `unsignedInt` of `-1` fits its Spark type, so
  it is stored and compared as a number. Only a value its Spark type cannot hold is absent.
- **Decimal and integer forms.** `" 1.5"`, `"+1"` and `"1."` convert as decimals, and XML integers such as
  `" 2"` and `"+2"` convert, because the safe cast trims and accepts a sign (documented divergences,
  FR-022). An XML boolean is read only from `true` or `false`, as today.
- **XML carries every value as text**, so XML has no JSON-type mismatches. `<multipleBirthInteger
value="5"/>` is conformant, and `value="abc"` for an integer is absent.
- **Defined schemas and value mismatches.** A batch read with a defined schema infers and checks its input
  as one without does (amended 2026-12-10). A stream cannot be inferred, so the check sees only its defined
  schema: a value of the wrong JSON type or shape for a native field, or a number its field cannot hold,
  is absent, as in a batch. Any JSON in a text-stored field is kept as its JSON text.
- **Choice types side by side.** Two or more choice columns of one choice element, non-null in the same row,
  pass the check, because each column is described. The engine reads such a row as it does today, which is
  a documented divergence (FR-022).
- **Stored annotations are trusted.** A `__start` that is null beside a valid date, or that disagrees with
  it, gives empty or wrong answers (FR-016).
- **Columns from other tools.** A stored table with columns the definitions do not describe, such as
  Databricks Auto Loader's `_rescued_data`, Delta's change data feed columns (`_change_type`,
  `_commit_version`), a `contained` column, or user-added partition or audit columns, fails the check. The
  user selects the FHIR columns, for example through a view, before reading it through Pathling (FR-006).
- **Sinks and partial output.** A failure of the check happens when a resource type's dataset is built, and
  a sink builds the dataset of every type it writes before it writes any, so a failure of the check writes
  nothing. Building it also infers the input, which fails on input that is not well-formed, so no batch
  read fails once a sink has started writing (amended 2026-12-10; formerly a value could fail a read as
  it ran, R23, R36).
- **Canonicalising a schema set** (#2881 FR-027) drops fields the definitions do not describe, while a read
  with a defined or stored schema holding them fails the check. Canonicalising first is how a user removes
  them from a defined schema.
- **Decimals under a defined schema** are parsed as text. In a batch, the JSON string `"abc"` fails the
  check, as in an inferred read (FR-004, amended 2026-12-10); in a stream it is stored as an invalid value.
  On every route `library-api` uses, a JSON number
  is still rendered from its parsed value, so `1.50` is stored as `1.5` under a defined schema too. The
  exception is `io`'s read of a file path under a defined schema, which keeps `1.50` (FR-017, R28).
- **Legacy-layout data that bypasses layout detection** fails the check with its generic message rather
  than the legacy-layout message. This stands: #2922 identifies the layout by a layout column rather than
  a marker. _Amended 2026-12-17_: #2922 also removed the per-source opt-out (001 FR-040), so only a
  dataset given to `datasets()` bypasses detection. _Amended 2026-12-18_: and only where no schema set
  names its type; under one that does, it is classified and refused with `UnsupportedLayoutException`
  (001 FR-037).
- **Arrays of nulls only.** A field that is `[null]` in every row of a batch is left out by inference, and
  its nulls would be dropped anyway (FR-013). With primitive metadata stored, a metadata array holding
  content rebuilds an item with no value for each group with an id or extensions (FR-014).
- **Null positions and the metadata option.** A null value backed by metadata is an item only where the
  metadata is stored, so `given[0]` names a different value with the option on and off for
  `given: [null, "Bob"]` beside `_given: [{"extension": [...]}, null]` (FR-013, FR-021).
- An element the definitions do not describe is dropped from an inferred load, with one warning for the
  resource type naming the paths dropped (R40). FHIR names are case-sensitive, so one whose name matches
  an element's only when case is ignored is such an element. A stream with a defined schema drops keys the schema has no field for without a warning,
  because it cannot be inferred; a batch read with one warns of them (amended 2026-12-10).
- `contained` and `Bundle` are exceptions, not non-conformant content (FR-002).
- A decimal beyond `DECIMAL(38,8)` is valid FHIR but cannot be held by the System decimal, as FR-035 of spec
  001 records. Like an invalid value, it is an element: it exists and is counted, and it is empty wherever
  it is converted to a System type, and a SQL on FHIR column leaves it out as it does an invalid value
  (FR-017). Today it is removed with invalid decimals, so `exists()` changes from false to true.
- The fixture `fhirpath-js/resources/quantity-example.json` carries `QuestionnaireResponse.item.answer` as
  an object where an array is declared. Its schema fails the check of US1, so the cases over it stay
  excluded, with the reason updated to the schema check (FR-019).

## Requirements _(mandatory)_

### Conformant data

- **FR-001**: For input conforming at levels 1 to 4, ingest MUST store, and the engine MUST answer, as
  FR-016 of spec 001 requires, apart from the exceptions of FR-002. Data breaking only level 5 constraints
  is conformant. No schema of conformant data MUST fail the check of FR-003. A `dateTime` or `instant` with
  a time but no timezone MUST be accepted as valid, by ingest and the engine, and compared as today.
- **FR-002**: The exceptions MUST be a closed list, kept in one place in the documentation: `contained`
  resources and `Bundle`; an inline resource held by an element declared as the abstract `Resource`;
  content that a defined schema has no field for (#2881); the ids and extensions of primitives when
  primitive metadata is not stored (spec 001, FR-016 exception 3); `base64Binary` whitespace; byte identity
  (key order, whitespace, escaping and number formatting); the decimal precision losses spec 001's OQ-1
  lists until it is answered; and a valid decimal beyond `DECIMAL(38,8)`, which is an element but is empty
  wherever it is converted to a System type (R29).

### Schema check

- **FR-003**: Before any row of a resource type is stored or queried, the schema it is read with MUST be
  checked against the schema the definitions derive, with no Spark job beyond any inference the read
  already runs. The check runs when the resource type's dataset is built. A schema that fails MUST fail the
  read of that resource type, and only that type, with an error naming the resource type, the path, the
  type expected and the type found. "Only that type" concerns data whose schema fails as it is read. A
  dataset handed to a source of datasets (`DatasetSource.dataset`, Python `pc.read.datasets`) with a
  schema that fails MUST fail as it is added, so that the source is not created, because the remedy is to
  remove or fix that dataset (R8). A sink MUST NOT add a check of its own beyond its existing check of the
  target's layout.
- **FR-004**: Inference from JSON MUST use Spark's `dropFieldIfAllNull` option, so that a field holding
  only `null`, only `[]`, only `{}` or only `""` (R36) across the batch is left out of the inferred
  schema, and is absent. A schema inferred from JSON MUST then pass only where each field's type is one
  that correctly encoded FHIR could give it: for example `long` for an integer type, or a decimal type of
  scale 0 for one beyond the range of `long` (R20, amended), `long`, `double` or
  a decimal type for `decimal`, `string` for a date or a text-only type, and an array exactly where the
  definitions give one. Any other type MUST fail, whatever caused it: a wrong JSON type (`"5"` for an
  integer, `123` for a string), or a value whose JSON form changes the inferred type (`1.0` for an
  integer gives `double`, the JSON string `"abc"` for a
  decimal gives `string`). No widening is accepted, except that Spark's own widening of clashing
  primitives to `string` cannot be seen where a string is declared (FR-022).
- **FR-005**: A schema inferred from XML MUST be checked for structure only, every value being text. A
  repeating element MUST pass whether it occurs once or more, and a singular element that occurs more than
  once MUST fail, as MUST text where the definitions give a structure, like any other structural mismatch
  (R33). An element, including one in another namespace, or an attribute the definitions do not
  describe MUST be dropped with the warning of FR-006. XML-level content MUST be dropped with no error and
  no warning: namespace declarations, attributes in another namespace such as `xsi:schemaLocation`,
  comments and whitespace. A read of XML with a defined schema is checked by FR-007 and otherwise handled
  as a read of XML without one.
- **FR-006**: An element the definitions do not describe MUST be dropped from a schema inferred from JSON
  or XML, and one warning MUST be logged for each resource type in each read, naming the paths dropped
  (R40, [ADR 0010](../../docs/adr/0010-pathling-is-not-a-fhir-validator.md)). FHIR names are
  case-sensitive in JSON and XML, whatever the session's `spark.sql.caseSensitive`: a field whose name
  matches a defined name only when case is ignored is such an element, at any depth, and MUST be dropped
  and named in the warning, and the defined element MUST hold exactly its own value, whether the variant
  is beside it, in another resource of the batch, or alone. In an inferred schema
  the exceptions of FR-002 that the layout does not store, `contained` and an inline resource held by an
  element declared as the abstract `Resource`, and XML-level content (FR-005), MUST be dropped with no
  error and no warning. In a defined schema or a stored schema an undescribed field MUST fail the check,
  until #2925 decides the place of such fields. This includes columns other tools add to stored tables,
  and a stored `contained` column; the documentation MUST say so and show how to select the FHIR
  columns. A stream with a defined schema drops keys the schema has no field for without a warning,
  because it cannot be inferred; a batch read with one warns of them (amended 2026-12-10).
- **FR-007**: A stored schema (Parquet, Delta, catalog tables and datasets) and a defined schema MUST give
  each primitive exactly the Spark data type the layout stores, ignoring nullability and field metadata,
  and each element the layout's cardinality and structure; any other type fails, including one that a cast
  could read. Either MAY hold any subset of the fields the layout defines; a field it omits is absent. A
  stored schema MUST also accept `bigint` for `unsignedInt` and `positiveInt`, the type Spark reads the
  unsigned logical type `INT(32, false)` as, which the Parquet on FHIR specification requires a consumer
  to accept; another producer may write it. It is read as `int` (amended 2026-12-22, #3042). In a stored
  schema, a known annotation field of the wrong type MUST be left out, with a warning, and computed from its
  element (amended 2026-12-22, #3042; it failed before, except a `__numeric` at the legacy `DECIMAL(38,6)`,
  which was widened, R35), and a field whose name starts with
  `__` but that no annotation defines MUST be ignored. A defined schema's annotation fields MUST be ignored,
  as #2881's FR-007 requires; a stored source read with a defined schema checks its stored schema as a read
  without one does.

### Values

- **FR-008**: _Amended 2026-12-10_: a batch read with a defined schema MUST infer its input and check it as
  FR-004 to FR-006 check a read without one, with the same errors and warning, before any row is stored, and
  then parse it with the shape of the defined schema. The one exception is a JSON batch read whose caller
  asks it to skip the input check (`FhirJsonReader.withoutInputCheck()`), for input that is not FHIR JSON by
  design: it is read as a stream is, with only its defined schema checked and the content that schema does
  not describe dropped without a warning (ADR-0010; D30 of decisions-at-review.md). Every parse of JSON data, with a defined schema or
  without, in a batch or a stream, MUST read a value whose JSON type or shape does not match a native field,
  or a number its field cannot hold (`"5"`, `1.5` or `99999999999` for an integer, or `""`), as absent, and
  keep the rest of its resource; only a document that is not well-formed JSON fails it. A field stored as
  text holds any JSON value as its JSON text, which is documented (FR-022).
- **FR-009**: Apart from the failures of FR-003 to FR-007, no value MUST fail ingest, and no value MUST ever fail the engine. In JSON, a singular `null`
  and `[]` MUST be read as absent; a `null` inside an array is handled as FR-013 says. `{}` MUST be stored
  as received, where the field has content in other rows, and `""` beside string content MUST be read
  as absent (ADR-0012). Beside
  numeric or boolean content, where the element accepts the inferred type, `""` is absent, as FR-008 says
  of a wrong JSON type for a native field; where the element does not accept it, the check fails first
  (FR-004). A field holding only `""` across the batch is absent
  (R36). XML content that FHIR XML forbids is handled as decided in spec 001 (the XML rows of its
  conformance levels).
- **FR-010**: Every conversion, at ingest and in the engine, MUST use `try_cast` semantics: a value a safe
  Spark cast does not read is null, and the result MUST NOT depend on `spark.sql.ansi.enabled`. Without a
  defined schema, a native value out of range for its Spark type, such as `99999999999` for an integer,
  MUST be absent.
- **FR-010a**: A stored decimal MUST be written to JSON by one rule, when a whole resource is written
  and when an element is written, and MUST NOT be written as a JSON string (R39):
    - text that is a JSON number exactly as stored, with no spaces or sign to take off, MUST be written as
      stored, so `1.50` stays `1.50` and `1e400` stays `1e400`;
    - other text that the safe cast of FR-010 to `DECIMAL(38,8)` reads, the cast that computes the numeric
      annotation, MUST be written as the number it reads without trailing zeros, so `+1`, ` 1.5`, `1.`,
      `007` and `+.5` give `1`, `1.5`, `1`, `7` and `0.5`;
    - any other text, such as `+-1`, `1d` or `abc`, MUST be left out. Its id and extensions are still
      written in the `_` element, and in an array its position is written by FR-010b: `[0.5, abc, 1.]`
      is written as `"precision": [0.5, 1]`, and with an extension on `abc` as
      `"precision": [0.5, null, 1]` beside `"_precision": [null, {"extension": [...]}, null]`.

    Output is illegal only where the input was. A number that is not written as stored is the one the
    cast reads, at the annotation's scale of 8 fractional digits with trailing zeros stripped, so
    `007.123456789012345678` gives `7.12345679`. No write MUST fail on a stored decimal. A decimal read from
    JSON passes through a double (FR-002's precision losses), so `1e400` read from JSON is stored as
    `Infinity`, which is then left out by the third rule, and `1e-400` is stored as `0.0`.

- **FR-010b**: Where a repeating primitive of any type is written to JSON, when a whole resource is written
  and when an element is written, a position with no value MUST be written as `null` only where the `_`
  array has an entry with content, an id or extensions, at that position, which keeps the two arrays
  aligned and which a read drops (FR-013). Elsewhere the position MUST be left out of both arrays
  together, since FHIR JSON allows a `null` only where the `_` array has content, and an array this leaves
  empty MUST be left out. This covers a null Pathling stored, such as an integer out of range or an invalid
  `base64Binary` that the safe conversion of FR-010 stored as null, and a decimal that FR-010a leaves out.
  So `"score": [1, 99999999999, 2]` is written as `"score": [1, 2]`, and with an extension on the second
  item as `"score": [1, null, 2]` beside `"_score": [null, {"extension": [...]}, null]` where the metadata
  is stored. Queries are unaffected, because a read drops such a position anyway (FR-013).
- **FR-010c**: Where a value stored as text is written to JSON or XML, an empty string MUST be left out, as
  both forbid it; in a JSON array its position is then written by FR-010b ([ADR
  0011](../../docs/adr/0011-pathling-writes-structurally-valid-fhir.md)).

- **FR-011**: Dates, dateTimes and instants MUST be parsed with Pathling's own grammar (`FhirDateTime`), by
  ingest and the engine alike, and times with Pathling's time grammar (`FhirPathTime`), by the engine only,
  as ingest computes no annotation for a time. Both keep the precision of partial values. A value that does not parse MUST give null and MUST NOT throw. Decimals MUST
  be parsed with `try_cast` to the System decimal type. No value MUST be checked against its FHIR regex
  beyond what these parses need.
- **FR-012**: A value of a parsed-text type (`date`, `dateTime`, `instant`, `time`, `decimal`) that does
  not parse under FR-011 is an **invalid value**. It MUST be stored as received and MUST be an element: it
  exists, is counted, and keeps its position in an array. It counts towards the cardinality of a
  collection of its FHIR type, so:
    1. The implicit conversion of a single FHIR item to its System type (comparison, equality,
       arithmetic, `toString()`, every `toX()`) checks that cardinality first: a collection holding an
       invalid and a valid value is two items, and fails as any two items would. Only a single invalid
       item converts, and it is empty (FR-015).
    2. Where a collection of its FHIR type is converted to a collection of System values, the invalid
       value has no System value and is left out, whether singular or repeating. This holds where it is
       combined with a computed value (`|`, `combine`, R38) and where it is output in its external form
       (FR-017a).

    A native value that fits its Spark type, such as a `positiveInt` of `0`, is an ordinary value.

- **FR-013**: A null position of an array, primitive or complex, MUST be dropped on traversal at every
  level, at the top level and under a singular or a repeating parent, so that it is no item and the items
  after it move up. The one exception is a primitive whose value is null but whose metadata group at that
  position is stored and holds a non-null id or a non-empty extension array, which is valid FHIR. It MUST
  be kept as an item with no value: it exists, carries its id and extensions, has no value, and is empty wherever it is converted to a
  System type. Where the metadata is not stored, such a position has nothing left once its id and
  extensions are gone, and MUST be dropped like any other null, so positions in such an array depend on
  whether primitive metadata is stored. No other null MUST reach a collection as an item, including the
  null a choice traversal gives for a parent holding none of the selected types. Where the engine pairs a
  primitive's value with its metadata group, a position whose value is null, whose id is null and whose
  extension array is null or empty MUST be paired as a null, not as a structure with every field null, so
  that it is a null position and is dropped by the same rule as a complex one. An empty metadata group
  (`{}` or `{"extension": []}`) therefore backs nothing: `given: [null, "Bob"]` with
  `_given: [{"extension": []}, null]` gives `count()` 1, as it does with no metadata. A complex `{}` is
  unaffected and stays an item (FR-009, R13). This holds for data ingested and for data stored by any
  writer.
- **FR-014**: When primitive metadata is stored, pairing a primitive array with its `_x` metadata array MUST
  run over the longer of the two, so that a metadata group with no value at its position is kept as an
  item with no value and that metadata (FR-013). This includes a value array that inference left out (FR-004) beside a
  metadata array that holds content.

### Conversion to System types

- **FR-015**: An invalid value has no System value. Wherever the engine converts it to its FHIRPath System
  type it is empty, and the query MUST NOT fail. This covers comparison, equality and equivalence,
  arithmetic, date and time functions, `toString()`, every `toX()` (where `convertsToX()` is false),
  search, and any other operation that parses the stored text. A single item is converted only after the
  cardinality of its collection is checked (FR-012). The rules below follow from this and from FHIRPath's
  own definitions.
    1. `toString()` converts to a System type before it applies (FHIRPath §`toString`, and the FHIR
       binding's conversion of primitives). For a valid value it MUST give the representation of the
       engine's System value, not the stored text: a stored decimal `1.50` gives `1.5`, as a computed one
       does (R25). For an invalid value it is empty.
    2. Type tests (`is`, `as`, `ofType`) use the FHIR type, need no conversion, and treat an invalid value
       as a value of its type.
    3. Operations that compare items compare their System values (R26):
        - **Equality** (`=`, `!=`): a pair holding an invalid value compares as empty. A single pair gives
          empty; between collections of several items an empty pair counts as not equal, so the
          collections are not equal (FHIRPath §Equals). `birthDate = birthDate` is empty for an invalid
          `birthDate`.
        - **Equivalence** (`~`): an invalid value is equivalent to `{}` and to another invalid value, as
          `{} ~ {}` is true.
        - **Membership** (`in`, `contains`, `intersect`, `exclude`): an invalid value matches nothing. By
          side, as FHIRPath has it: on the item side (left of `in`, right of `contains`) it makes that
          operand empty, so the result is empty; on the collection side it matches nothing, so a
          collection of only invalid values gives false. `'2020-02-30' in birthDate.toString()` is false
          and `birthDate.toString() in ('a' | 'b')` is empty for an invalid `birthDate`.
        - **Deduplication** follows FHIRPath, by equality: `isDistinct()` is true where no two items are
          equal (`=` gives true), and `distinct()` and `union` remove an item only where it is equal to an
          item that is kept, so their result is distinct. An item that compares as empty is therefore
          never a duplicate, not even of an identical one: an invalid value, a null value backed by
          metadata (FR-013), and a quantity with a comparator alike. For the stored values `2020-13-45`,
          `2020-13-45`, `abc`, null, null and `2020-01-01`, where both nulls carry extensions and primitive
          metadata is stored, `distinct().count()` is 6; without the metadata the nulls are dropped
          (FR-013) and it is 4.
    4. Quantity canonicalisation of a unit UCUM does not know MUST give null annotations and MUST NOT
       throw.

- **FR-016**: Where annotations are computed by Pathling, an invalid value MUST have null annotations, and
  every query MUST give the same answer with those annotations stored and without them. A stored annotation
  MUST be trusted as given: a null or disagreeing annotation written by another producer gives the answer
  the annotation implies, and the documentation says so.
- **FR-017**: A SQL on FHIR column with no `sqlType` MUST output a valid stored date or time as its text,
  and a valid stored decimal that the System decimal can hold as its stored text; a computed decimal,
  such as a constant or a literal, has no stored text and gives the number (`123.450` gives `123.45`).
  Decimal columns are already strings (spec 001, decision 76), but rendered from the engine's number, so
  today a valid `1.50` gives `1.5`; it MUST give `1.50`. The stored text of a decimal ingested from JSON
  is what ingest stored. On every route `library-api` uses, with or without a defined schema, that is
  Spark's rendering of the parsed number: `1.50` is stored as `1.5`, `1e-7` as `1.0E-7`, and without a
  defined schema `123` as `123` or `123.0` depending on the batch. The exception is `io`'s read of a
  file path under a defined schema, which keeps the text. That text is taken to be the value. The loss
  of precision is a known divergence of JSON ingest from FHIR, listed in FR-022 and left to #2883
  (R28). An invalid value, and a valid decimal beyond `DECIMAL(38,8)` (R29), have no System value, so
  they are left out as FR-017a says: a singular column over either gives NULL, and a `collection: true`
  column over the decimals `1.5` and `abc` gives `["1.5"]`. Test expectations that change need the owner's
  approval. A column with an `sqlType` MUST convert with `try_cast`, so an invalid value is NULL. A column
  selecting `toString()` follows FR-015. For a date or time it agrees with a column selecting the element,
  the text where the value is valid and empty where it is invalid; for a decimal with trailing zeros it
  differs (`1.5` against `1.50`). This rule is provisional, and may be revisited.
- **FR-017a**: A column's value MUST be extracted by converting its expression's result to System values
  and leaving out every item that has no System value. Today `Collection.getOutputColumn` (decision 142
  D8) leaves out only items with no value that metadata backs; an item whose conversion gives null, such
  as an invalid date, would reach a `collection: true` column as a null, so array output MUST filter such
  items too. For `given: [null, "Bob"]` with `_given: [{"id": "g0", "extension": [...]}, {"id": "g1"}]`,
  `given.count()` is 2 but a `collection: true` column over `name.given` gives `["Bob"]`, so its array
  index can differ from the FHIRPath index and `%rowIndex` for items with no value. A singular column over
  such an item gives NULL. `forEach`, `forEachOrNull` and `repeat` MUST NOT convert: they pass the
  elements themselves, items with no value included, so a nested column can read an element's id and
  extensions, as they do today. `forEach: "name.given"` with columns `id`, `$this` and `%rowIndex` gives
  two rows, `("g0", NULL, 0)` and `("g1", "Bob", 1)`. The SQL on FHIR specification does not settle either
  point; its reference implementation gives `["Bob"]` for the column and one row, with no id, for the
  `forEach` (R32).

### Reporting and tests

- **FR-018**: Ingest and the engine MUST NOT report non-conformant content beyond the failures of FR-003
  to FR-008: no findings, warnings, or log lines about it. The single exception is the warning of FR-006,
  naming the fields an inferred read drops because the definitions do not describe them (R40,
  [ADR 0010](../../docs/adr/0010-pathling-is-not-a-fhir-validator.md)). Amended 2026-12-22 by #3042: there
  is a second exception, the warning of FR-007 naming the stored annotations that cannot be used and are
  left out.
- **FR-019**: Tests MUST pin the behaviour of FR-003 to FR-017 over a shared corpus of non-conformant JSON,
  XML and directly written Parquet, replacing #2921's requirement that no test pin behaviour on
  non-conformant data. The conformance cases over `quantity-example.json` stay excluded, with their reason
  changed to the schema check.

### Specification and documentation

- **FR-020**: Spec 001's FR-063 MUST be rewritten to this rule. Its FR-016 exception 3 (primitive metadata
  behind an ingest option) stays. The option decides whether ids and extensions are kept, and with them
  whether a null value that they back is an item, so it can change positions in an array (FR-013).
- **FR-021**: The documentation MUST state the rule of FR-001 to FR-017 for users, with an example of each
  kind of non-conformant content and what it reads as, and MUST say that a failure of the check writes
  nothing through a sink, while any failure of a read at run time can leave other resource types written
  (R23). It MUST
  state the three rules of FR-013 for null positions, each with its worked example:
    1. a null position is dropped, primitive or complex, at every level: for `given: ["Ann", null, "Peter"]`,
       `given.count()` is 2 and `given[1]` is `"Peter"`, and for `name: [{"family": "A"}, null]`,
       `name.count()` is 1;
    2. a null value backed by stored metadata stays an item with no value: for `given: [null, "Bob"]` with
       `_given: [{"extension": [...]}, null]`, `given.count()` is 2 and `given[1]` is `"Bob"`. This
       depends on the stored data, not on the option alone: it holds wherever the stored table carries the
       metadata, which Pathling's ingest writes when `storePrimitiveMetadata` is on and another writer may
       write too. A SQL on FHIR column leaves such an item out, and `forEach` gives it a row (FR-017a);
    3. without primitive metadata stored, the same data gives `given.count()` 1 and `given[0]` `"Bob"`, so
       positions in such an array depend on whether the stored data carries the metadata.
- **FR-022**: The documentation MUST list, as divergences from the FHIR specification, the places where
  non-conformant content is read as a value, or as absent, rather than refused:
    1. a decimal is valid where the safe cast reads it, so forms FHIR's regex forbids, such as `" 1.5"`,
       `"+1"` and `"1."`, are read as numbers, and XML integers with surrounding whitespace or a `+` sign
       are read as integers;
    2. in a batch where some rows conform and others do not, a mismatch hidden by the column type the batch
       infers is read as that type: where a string is declared, an array or a number beside strings is
       stored as its JSON text. The outcome then depends on the rest of the batch, which the property "Same
       input, same outcome" of `docs/conformance.md` forbids for conformant input only;
    3. a field holding only `null`, `[]`, `{}` or `""` across a batch is absent (R36), while `{}` beside
       content in other rows is a present structure (#3118), and beside numeric or boolean content `""` is absent where the element accepts the inferred type, and
       fails the check before any job where it does not (FR-004);
    4. under a defined schema, any JSON value in a field stored as text is kept as its JSON text;
    5. stored annotations are trusted, whether or not they agree with their values;
    6. two or more choice columns of one choice element, non-null in the same row, are read as today rather
       than refused;
    7. a `null` inside an array that no stored metadata backs is dropped, so the items after it move up,
       though FHIR JSON allows such a `null` only as padding beside metadata.

    It MUST also list one divergence on conformant content: the decimal precision lost by JSON ingest,
    one of the losses of spec 001's OQ-1 that FR-002 lists as exceptions. On every route `library-api`
    uses, defined schema or not, `1.50` is stored as `1.5`; `io`'s read of a file path under a defined
    schema keeps it (R28). Lossless decimals are #2883's.

### Out of scope

- Validation, at ingest or over stored data, and the `validate` operation.
- Findings, warnings and any reporting of non-conformant content.
- Modes (`strict`, `tolerate`, `repair`, `trust`), repair levels and invalid-value policies.
- Wrapping a single value into an array or unwrapping a one-item array.
- Casting a column whose inferred type contradicts the definitions (research.md R3, dropped).
- Emptiness of structures computed from their content (the former US5 and OQ-A).
- Recomputing or checking stored annotations against their values.
- Storing content the definitions do not describe (ticket 36's D1 and D2).
- Level 4 validation of text-only types.
- Level 5 constraints.

### Key Entities

- **Conformance level**: the first rule a piece of content breaks, from 1 (container format) to 5 (valid
  FHIR), as `docs/conformance.md` defines them.
- **Exception**: conformant content the layout does not store, dropped silently, from the closed list of
  FR-002.
- **Schema check**: the comparison of the schema a resource type is read with against the schema the
  definitions derive, run when its dataset is built (FR-003 to FR-007).
- **Invalid value**: a value of a parsed-text type that does not parse; an element that is empty once
  converted to a System type (FR-012, FR-015).
- **Null position**: a null item of an array. It is dropped on traversal, unless it is a primitive whose
  stored metadata holds an id or extensions, which is kept as an item with no value (FR-013).

## Success Criteria _(mandatory)_

### Measurable Outcomes

- **SC-001**: Every test suite passes over conformant data, and no conformant schema fails the check.
- **SC-002**: Every schema in the corpus that does not comply fails before any row is stored or queried,
  with an error naming the resource type, path, expected type and found type.
- **SC-003**: Every value-level case in the corpus whose schema complies loads without an error when read
  without a defined schema, in JSON, XML and directly written Parquet, and no query over any stored corpus
  data fails.
- **SC-004**: For every invalid value, the answers with Pathling's annotations stored and without them are
  identical.
- **SC-005**: The same conformant content ingested from JSON and from XML stores equal data, with decimals
  equal in value.
- **SC-006**: Ingest throughput on conformant input, and query time on the benchmark, are within the
  benchmark's noise of the build before this feature.

## Assumptions

- The conformance levels of `docs/conformance.md`, and the exceptions and XML rules of
  `specs/001-parquet-on-fhir`, stand except where this specification overrides them.
- Pathling's ingest stores primitive metadata only when `storePrimitiveMetadata` is on, which defaults to
  off, and another writer may store it too. No rule here depends on whether the stored data carries the
  metadata, except that ids and extensions are kept, and with them a null value they back (FR-013,
  FR-014).
- The interim ingest of decision 134 remains the mechanism. If #2883 replaces it, the replacement meets
  these requirements too.
- `SchemaCanonicalisation` already checks a stored-layout schema's primitive types, cardinality and
  metadata groups, and is the starting point for the check of stored and defined schemas. It needs to
  change: it drops undescribed fields where FR-006 fails them, and its errors do not name the expected
  type.
- The Spark behaviour FR-004 and FR-008 rely on is recorded in `evidence/spark-json-probe.md`, including
  `dropFieldIfAllNull` leaving out arrays of nulls at every depth and keeping a batch of one resource.
- Data written by Pathling 9.9.0 or the legacy layout is out of scope: the legacy layout is refused at read
  time (spec 001, FR-037).
- Users who need to know what was dropped will use a separate validation product.
