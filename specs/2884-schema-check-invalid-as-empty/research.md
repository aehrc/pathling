# Research: Check schemas early, and read invalid values as empty

Decisions taken with the owner on 2026-11-24 unless stated otherwise. The grilling session of 2026-12-02
revised R0, dropped R3, and settled OQ-A, OQ-B and OQ-C (R8 to R16). Decisions on the critical review
that followed are R17 to R26, and decisions on the plan are R27 to R30. R31 (2026-12-03) supersedes R27,
and R32 (2026-12-03) settles column values. The owner's decisions on the readiness review of 2026-12-03
reverse R21 and amend R26 and R28, each marked "(owner, 2026-12-03)". R33 was confirmed by the owner on
the same review. The owner's decisions on the second review of 2026-12-03 amend R29 and add R34 and R35.
R36 to R40 are the owner's decisions of 2026-12-04 to 2026-12-09: R39 supersedes R34 for JSON output, and
R40 keeps R8's drop of an undescribed element from an inferred schema and adds a warning; a name that
matches an element's only when case is ignored is such an element.

## R0. One behaviour, no modes

- **Decision**: Conformant data at levels 1 to 4 gives correct results apart from the closed exceptions. Above
  level 1, non-conformant content never fails and is read as empty, silently. Level 1 still fails the read.
  Revised on 2026-12-02: a schema that contradicts the definitions fails early (R8), and a read with a
  defined schema fails on a value of the wrong type or shape (R9).
- **Rationale**: A load or query that fails on one bad value blocks all analysis. Validation up to level 5 is
  expected to be a separate product, so Pathling does not need to report.
- **Alternatives considered**: #2884's ladder (`strict`, `tolerate`, `repair`, `trust`) with a reporting
  dimension and `validate`; `strict` as an opt-in; findings for what was emptied. All rejected for this
  specification. Each could be added later without changing the default.

## R1. Conversions use the safe forms

- **Decision**: Every conversion, at ingest and in the engine, uses `try_cast`, the other `try_` functions and
  the null-returning parses. The result does not depend on `spark.sql.ansi.enabled`.
- **Rationale**: Spark 4 enables ANSI by default, under which a plain cast fails, contradicting FR-009. The
  harness already runs suites under both settings, so the settings must agree.
- **Alternatives considered**: following the session setting. Rejected because users with ANSI on would get
  failures.

## R2. The decimal grammar is the safe cast

- **Decision**: A decimal is valid where `try_cast` to `SystemDecimal` reads it, as `DecimalNumericKind` does
  today. Forms FHIR's regex forbids but the cast reads (`" 1.5"`, `"+1"`, `"1."`) are a documented divergence
  (FR-022).
- **Rationale**: This matches the cast-semantics rule, adds no per-value regex, and leaves one implementation
  shared by ingest and the engine (FR-011).
- **Alternatives considered**: FHIR regex plus the cast. Rejected as level 4 validation, which FR-011 rules
  out.

## R3. Dropped: ingest cast a mismatched column

- **Superseded** on 2026-12-02 by R8. The per-column cast or typed null, planned when Spark's inferred type
  differed from the declared one, is replaced by failing the schema check. It was never implemented: ticket 37
  removed the earlier shape check, and today the transform casts as though the input conformed.

## R4. Mismatches hidden by a widened column are a divergence

- **Decision**: When a batch mixes conformant and non-conformant rows, Spark widens the column, and the
  per-column plan cannot see individual rows: `["Smith"]` where a string is declared is stored as its JSON
  text. This is accepted and documented (FR-022). (The earlier example of `1.5` stored as `1` where an
  integer is declared no longer holds: the batch infers `double`, which fails the check of R8.)
- **Rationale**: Preventing it needs reading with a schema derived from the definitions, which changes the
  interim ingest of decision 134. Revised on 2026-12-02: the schema check of R8 sees only the widened type, so
  `"Smith"` beside `["Smith"]` passes as `string`, while `5` beside `"5"` for an integer fails.
- **Alternatives considered**: schema-driven reading now; an open question with a spike. Both deferred. If
  #2883 replaces the interim ingest, it may remove the divergence.

## R5. A shared non-conformant corpus

- **Decision**: One corpus of non-conformant JSON and XML in `io/src/test/resources/nonconformant/`, with a
  test-side writer for directly written PoF Parquet. `io` tests pin what is stored, and `fhirpath` tests pin
  the answers from the same fixtures. `fhirpath` depends on `io`'s main jar at test scope, but `io` publishes no
  test-jar, so `io` gains the `test-jar` goal and `fhirpath` a test-jar dependency on it, as `fhirpath` already
  does for its own tests. Annotated types run with and without annotations.
- **Rationale**: The two modules must agree on every case. Separate fixtures would drift.
- **Alternatives considered**: per-module inline fixtures.

## R6. Tracking

- **Decision**: #2884 is rescoped to this specification, and #2921 is closed as folded into it. Branch
  `issue/2884`, one PR per story or small group of stories, into `release/11.0.0`.
- **Alternatives considered**: a new umbrella issue; keeping both issues.

## R7. The array rule is mostly in place in the engine

- **Finding**: `DefaultRepresentation.isElement` already treats a position of a primitive array as an element
  only where the value or its id or extensions are present, and leaves out the others. FR-013 in the engine
  therefore needs tests that pin it, not new code. On the ingest side, `Annotator.repeatingGroup` pairs over
  the values' length, and FR-014 changes it to the longer array. R31 returns to this rule for primitives, and
  adds the complex null positions that some traversals keep today.
- **Superseded** in part by R31 (2026-12-03): the engine does need new code. R31 removes `isElement` in
  favour of pairing an empty group as a null, and makes dropping consistent at every level.

## R8. A schema that contradicts the definitions fails early (2026-12-02)

- **Decision**: Before any row of a resource type is stored or queried, its schema is checked against the schema the
  definitions derive: the schema inferred from JSON or XML, a defined schema, and a stored schema. A failure
  stops that resource type only, naming the type, path, expected type and found type.
    - Inferred from JSON: a type passes only where correctly encoded FHIR could give it. No widening, so `123`
      for a string fails. A column inferred only from empty content (`null`, `[]`, `{}`) failed under this
      decision as first taken; R18 reverses that.
    - Inferred from XML: structure only, every value being text. A repeating element seen once passes.
    - Undescribed elements: dropped from inferred loads, as today; a defined or stored schema with one fails.
      R40 (owner, 2026-12-09) adds one warning per resource type naming what is dropped, a field whose
      name matches an element's only when case is ignored included.
    - Stored: each primitive has exactly the layout's type. A known annotation of the wrong type fails; an
      unknown `__` field is ignored. Defined schemas' annotation fields are ignored (#2881 FR-007). R17 makes
      a defined schema follow the stored rule.
- **Rationale**: A mismatch in the schema affects every row, so refusing it once is cheaper and clearer than
  emptying each value. It delivers #2881's FR-006b and FR-006c, and settles OQ-B for schemas.
- **Alternatives considered**: checking defined and stored schemas only, with inferred loads still casting
  each column (R3); failing only where no safe cast fixes the mismatch; accepting lossless widening such as a
  number for a string; accepting the types Spark infers from empty content, or dropping those columns with
  `dropFieldIfAllNull`; accepting safe widening of stored types; ignoring every `__` field; failing the whole
  source rather than the one resource type. All rejected.
- **Consequence**: an inferred load of a million Patients fails when one has `"multipleBirthInteger": "5"`,
  as does one with `1.0` for an integer or the JSON string `"abc"` for a decimal (R20).
- **Amendment (owner, 2026-12-09)**: "that resource type only" concerns data whose schema fails as it is
  read. A source of datasets (`DatasetSource.dataset`, Python `pc.read.datasets`) checks each dataset's
  schema as it is added, so a dataset that fails stops the source being created, and `pc.read.datasets`
  raises for the whole call. The remedy is to remove or fix that dataset before the source is made, so
  failing eagerly loses nothing. FR-003 says so.
- **Alternatives considered (amendment)**: checking in `read(resourceType)`, the smallest change meeting
  FR-003 as first written; checking as the dataset is added but rethrowing for that type from `read`.

## R9. A read with a defined schema stays fail-fast (2026-12-02; superseded 2026-12-10)

_Superseded by FR-008 as amended 2026-12-10_: every parse of JSON data, with a defined schema or without,
is permissive, so a value of the wrong JSON type or shape, or a number its field cannot hold, is absent
and the rest of its resource kept; only a document that is not well-formed JSON fails the read. A batch
read with a defined schema infers and checks its input first, so a wrong JSON type fails the check there
before any row is stored, as it does without a defined schema. The record below is kept as it was decided.

- **Finding**: `FhirJsonReader` reads with a defined schema by parsing with a shape derived from it
  (`observedShape`), in `FAILFAST` mode, with no inference. From Spark's JSON parser, as confirmed by probe 2
  of `evidence/spark-json-probe.md`: a string, a float or an out-of-range number for an `int` field fails,
  as does a string for a `boolean` and a wrong shape for an array or struct; any JSON value in a `string`
  field is kept as its JSON text.
- **Decision**: Keep fail-fast. A value of the wrong JSON type or shape fails the read; text-stored fields
  keep the JSON-text divergence, documented.
- **Rationale**: It agrees with inferred loads, where `"5"` and `"abc"` for an integer both fail the check.
- **Alternatives considered**: parsing native fields as text and converting with `try_cast`; `PERMISSIVE`
  with partial results, making mismatched values null. Both rejected.

## R10. Invalid values are elements, empty on conversion to System types (2026-12-02)

- **Decision**: OQ-C is settled as option (c). A parsed-text value that does not parse is an element: it
  exists, is counted and keeps its position. It is empty wherever the engine converts it to a System type:
  comparison, equality, arithmetic, date functions, `toString()`, `toX()` and search; `convertsToX()` is
  false.
- **Evidence**: FHIRPath §`toString()` is defined on System types only, and the FHIR R4 binding converts
  primitives to System types automatically when they are used in expressions. fhirpath.js 5.1.0 converts the
  FHIR value before stringifying (`misc.js:423`, `util.valDataConverted`).
- **Finding**: today an invalid date with no stored annotation makes `DateRangeKind`'s UDFs throw on
  comparison, and at ingest when annotating; `time` boundaries throw likewise. An invalid decimal is removed
  during traversal by `StoredDecimal.decodable`. Both change. `toString()` of a date or decimal returns the
  stored text today, and changes to empty for an invalid value.
- **Alternatives considered**: (a) empty only for operations that parse it, with `toString()` returning the
  text; (b) absent everywhere.
- **Status**: the finding records the code before this change. T026 to T029 changed it: the date and time
  bounds give null rather than throw, and `StoredDecimal.decodable` is removed. R25 supersedes the
  `toString()` clause for valid values, which render the System value, so a stored `1.50` gives `1.5`.

## R11. Dates parse with Pathling's grammar, null on failure (2026-12-02)

- **Decision**: "`try_cast` semantics" for dates and times means `FhirDateTime`'s grammar, giving null where
  it does not parse, never throwing. Decimals use `try_cast` (R2).
- **Rationale**: Spark's own cast reads `"2020"` as 2020-01-01 and `"2020-01-01T10:00"` as a date alone,
  losing the precision of conformant partial values.

## R12. Stored annotations are trusted as given (2026-12-02)

- **Decision**: The engine uses a stored annotation where the schema carries it, as today. A null or
  disagreeing annotation written by another producer gives the answer the annotation implies, documented.
  The rule that answers are the same with and without annotations holds for annotations Pathling computes.
- **Alternatives considered**: recomputing a null annotation row by row; always recomputing. Rejected.

## R13. Structures are left as stored (2026-12-02)

- **Decision**: OQ-A and the former US5 are dropped. A structure whose fields are all null, or all invalid,
  is present. `{}` is stored as a structure with every field null, and `""` as `""` (where the field
  has string content in other rows of the batch; beside numeric or boolean content the check or the read
  fails, R36); both are documented.
- **Alternatives considered**: a spike on bottom-up emptiness; shallow emptiness of a literal `{}`; `""`
  made absent at ingest. Rejected.

## R14. SQL on FHIR columns output the stored text (2026-12-02, provisional)

- **Decision** (amended, see below): A column with no `sqlType` outputs a date, time or decimal as its
  stored text, invalid or not.
  Decimal columns are already strings (spec 001, decision 76), rendered from the engine's number, so the
  change is that an invalid decimal gives its stored text rather than NULL. A column with an `sqlType`
  converts with `try_cast`.
- **Rationale**: Direct extraction is not a FHIRPath conversion. The rule is to be revisited.
- **Alternatives considered**: keeping an invalid decimal NULL in a decimal column.
- **Amended** by R28, which extends the stored text to valid decimals, and by R28's owner decision of
  2026-12-03, under which an invalid value is NULL or left out of a column rather than given as its stored
  text.

## R15. Retitled and restructured (2026-12-02)

- **Decision**: The specification is retitled "Check schemas early, and read invalid values as empty" and
  moved to `specs/2884-schema-check-invalid-as-empty`. A new P1 story covers the schema check and absorbs the
  former US6; US4 becomes "Invalid values are elements that convert to empty". #2881's specification is
  updated in the same change.

## R16. The `quantity-example.json` cases stay excluded (2026-12-02)

- **Finding**: the fixture holds `QuestionnaireResponse.item.answer` as an object where an array is
  declared, so its inferred schema fails the check of R8. Its conformance cases stay excluded, with the
  reason changed to the schema check.

## Decisions on the critical review (2026-12-02)

R25 and R26 were revised by the owner on 2026-12-03, as their rationales record.

An independent review of the revised specification and the Spark probe in `evidence/spark-json-probe.md`
led to these decisions.

## R17. A defined schema is checked by the exact layout rule

- **Decision**: A defined schema is checked as a stored one is (FR-007): exactly the layout's Spark types,
  any subset of fields, annotation fields ignored. #2881's FR-006b is reworded to match.
- **Rationale**: With the inferred-JSON rule, a defined schema with `multipleBirthInteger: long` would pass,
  and #2881 would write a table that is not a Parquet on FHIR table.

## R18. Fields holding only empty content are left out by inference

- **Finding**: Spark infers a field that is `null` in every row as `string` and `[]` in every row as
  `array<string>`, at every depth, and leaves out a field that is `{}` in every row, with any struct left
  empty by that (`evidence/spark-json-probe.md`). A `string` from nulls cannot be told from a `string` from
  real strings. Conformant JSON can be null-only: `MolecularSequence.quality.roc.score: [null]` beside a
  `_score` holding an extension.
- **Decision**: Inference uses `dropFieldIfAllNull`, so fields holding only `null`, `[]` or `{}` are left out
  and absent. This reverses the earlier answer that such columns fail (R8 as first taken). A field left out
  beside a metadata array that holds content is rebuilt by the pairing rule (FR-014), as items with no value where its groups hold content (R31).
- **Alternatives considered**: a separate job counting non-null values in the suspect columns; failing the
  null-only conformant case as an exception to FR-001.
- **Confirmed** (probe 3 of `evidence/spark-json-probe.md`): `dropFieldIfAllNull` also leaves out a field
  that is `[null]` in every row, at every depth, keeps a metadata array that holds content, and keeps the row
  and `resourceType` of a batch of one resource.

## R19. Ingest may fail early; the engine never fails on a value

- **Decision**: The rule "a value never fails" is about the engine. Ingest fails early whenever the schema
  it reads with does not comply, whatever caused it, and a read with a defined schema fails fast. Once data
  is stored, no value makes a query fail.

## R20. JSON values that change the inferred type fail the check

- **Decision**: Following R19, a JSON value whose form changes the inferred type fails the check: `1.0` for
  an integer (`double`), an integer beyond `long` (a decimal type), the JSON string `"abc"` for a decimal
  (`string`). `99999999999` infers `long`, passes, and is absent after `try_cast` to `int`.
- **Alternatives considered**: accepting `double` and decimal types for integers, and `string` for
  decimals, converting each value with `try_cast`; splitting by conformance level.
- **Amended** (owner, 2026-12-10): an integer beyond `long` is inferred as a decimal type of scale 0
  (SPARK-14189). It is a correctly encoded FHIR JSON integer, a JSON number with no decimal point, that
  is out of range for its type, which is level 4. So the check accepts a decimal type of scale 0 for an
  integer type, and the value is absent after `try_cast` to `int`, as `99999999999` already is. `1.0`
  and `1e0` still fail: FHIR gives an integer's JSON representation as "JSON number (with no decimal
  point)", so they break its form. A number of more than 38 digits is inferred as `double` and fails.

## R21. Two choice types side by side make the choice element empty

- **Decision**: Where more than one choice column of a choice element is non-null in a row, the element is
  empty in that row, silently. The schema check cannot see it, and the engine must not fail.
- **Alternatives considered**: leaving it undefined; giving both as items; taking the first in definition
  order.
- **Reversed** (owner, 2026-12-03): FR-016a is dropped. A choice element with more than one non-null variant
  column in a row is left as the engine reads it today, and is documented as a divergence (FR-022). The
  guard, its tests and its fixture go (T025 and T032 removed).

## R22. XML native casts keep `try_cast`

- **Decision**: XML integers convert with `try_cast`, which trims whitespace and accepts a `+` sign; this is
  listed as a divergence. XML booleans are already read only from `true` or `false`.
- **Alternatives considered**: restricting integer parses to FHIR's lexical form.

## R23. Sinks add no check; only a failure at run time leaves partial output across types

- **Decision**: The check runs when each resource type's dataset is built, and a sink builds the dataset of
  every type it writes before it writes any, so a failure of the check writes nothing. Sinks add no check
  beyond today's layout check of the target. Any read that fails while it runs, as its type is written, can
  leave other types committed: a defined-schema read failing fast, `""` beside numeric or boolean content
  (R36), or an XML document failing as it is parsed. This is documented.
- **Alternatives considered**: a sink checking every type before writing any, which the sinks already do by
  building every dataset first.
- **Amended** (2026-12-08): amended to match the sinks, which build all datasets before writing, so only a
  failure while a read runs, of any kind, can leave earlier types written. The decision had said that a
  later type failing the check could too.

## R24. Columns from other tools fail the stored check

- **Decision**: Undescribed stored columns, including `_rescued_data`, Delta change data feed columns, a
  `contained` column and user-added columns, fail the check. The documentation shows how to select the FHIR
  columns first. #2925 may revisit it.
- **Alternatives considered**: ignoring top-level columns starting with `_`; ignoring every undescribed
  top-level column.

## R25. `toString()` renders the System value

- **Decision**: `toString()` gives the representation of the engine's System value, for valid values too,
  so a stored decimal `1.50` gives `1.5`, as a computed `1.50` does. The System value holds eight fractional
  digits, `DECIMAL(38,8)`, so a stored `0.1234567` gives `0.1234567` and a stored `0.123456789` gives
  `0.12345679`, rounded half up. An invalid value gives empty. This reverses the `toString()` clause of spec
  001's decision 147.
- **Rationale** (owner, 2026-12-03): the FHIRPath specification allows both `1.5` and `1.50`. Its normative
  System.Decimal has a range and a step of 10⁻⁸ but no required scale; `precision()` and `lowBoundary()`,
  which imply a scale, are STU; equality ignores trailing zeros; and the `toString()` format fits both.
  Rendering the number makes a stored and a computed value render alike (`value.toString()` and
  `(value + 0).toString()` agree) and matches fhirpath.js 5.1.0. The cost is accepted: a decimal column
  (R28) gives the stored text, so a column selecting `value` gives `1.50` and one selecting
  `value.toString()` gives `1.5`, documented.
- **Alternatives considered**: keeping the stored text for valid values, as today, which keeps a column and
  `toString()` alike but makes stored and computed values differ.

## R26. Other operations over invalid values

- **Decision**: Type tests (`is`, `as`, `ofType`) use the FHIR type and treat an invalid value as a value of
  its type. Equality and membership (`=`, `intersect`, `exclude`, `in`,
  `contains`) and equivalence convert to the System type first, as every primitive comparison does, so an
  invalid value is empty there: it matches nothing, and `~` finds it equivalent to `{}` and to another
  invalid value. Deduplication (`distinct()`, `isDistinct()`, `union`) is defined by equality, as FHIRPath
  defines it: an item is removed only where it is equal (`=` gives true) to an item kept, so an invalid
  value, and a null value backed by metadata (R31), which compare as empty, are never duplicates (owner,
  2026-12-08, below). Quantity canonicalisation of a unit UCUM does not know gives null annotations and
  does not throw.
- **Rationale** (owner, 2026-12-03): the rules for non-conformant data are Pathling's own. Equality excludes
  primitive metadata today (decisions 142 and 151: `CombiningLogic` strips ids and extensions, and the date
  key reads text or range only), so items without a value, which differ only in their metadata, are equal for
  deduplication.
- **Deduplication by equality** (owner, 2026-12-08): replaces keying an invalid value by its stored text,
  and null values backed by metadata by one shared key, decided on 2026-12-03. Keys are an
  implementation device, and FHIRPath defines `distinct()` and `isDistinct()` by `=`; stated that way,
  with an empty comparison counting as not equal, as it does between collections, one rule covers every
  value with no System value. Keyed by text, invalid decimals, dates and times deduplicated while
  invalid quantities and quantities with a comparator did not. The objection recorded below, that every
  invalid value distinct needs a key unique to each element, does not hold: pairwise comparison gives it
  without a key. A key remains a valid optimisation only where it agrees with `=`. fhirpath.js 5.1.0
  differs: it deduplicates identical invalid values by their text, and quantities with no System form by
  their structure.
- **Alternatives considered**: keying an invalid value by its stored text (the 2026-12-03 decision,
  replaced above); every invalid value one key (loses distinct texts); `~` by stored text, or false.
- **Membership by side** (owner, 2026-12-03): `in` and `contains` follow FHIRPath for each operand. An
  invalid value on the item side (left of `in`, right of `contains`) converts to empty, so the result is
  empty. On the collection side (right of `in`, left of `contains`) it matches nothing, so a collection of
  only invalid values is empty and the result is false. For an invalid `birthDate`,
  `'2020-02-30' in birthDate.toString()` is false and `birthDate.toString() in ('a' | 'b')` is empty. This
  replaces the earlier reading that membership gives false whichever side holds the invalid value.

## Decisions on the plan (2026-12-02)

Regenerating the plan against the code raised these points.

## R27. Every array position is an item, whatever the metadata option

**Superseded by R31** (owner, 2026-12-03). The text below is kept as the record of the reversed decision.

- **Finding**: `SchemaConfiguration.storePrimitiveMetadata` defaults to false, so the specification's
  assumption that primitive metadata is always stored was wrong. Under today's rule a null position counts
  only when its metadata is stored and carries content, so `given[2]` would name a different value with the
  option on and off. fhirpath.js 5.1.0 makes every position of a JSON array a node, nulls included, and adds
  metadata groups beyond the end (`utilities.js`, `makeChildResNodes`; from reading the code).
- **Decision**: Every position of an array, primitive or complex, is an item. A null position is an item
  with no value: it exists, `hasValue()` is false, it has no children, and it is empty on conversion to a
  System type. The metadata option affects only whether ids and extensions are kept, and spec 001's
  exception 3 stays. For `given: ["Ann", null, "Peter"]`, `count()` is 3 and `given[2]` is `"Peter"`.
- **Consequences**: US4 scenario 2 of the earlier revision (a stored `[null, "Ann"]` counting 1) is reversed.
  A bare `null` in an array is non-conformant FHIR JSON but is kept, documented. A field that is `[null]` in
  every row of a batch is left out by inference (R18), so its positions depend on the batch, documented.
- **Alternatives considered**: conditioning the positional rules on the option; making metadata always
  stored; removing null structures from complex arrays.

## R28. SQL on FHIR decimal columns give the stored text for valid values too

- **Finding**: decimal columns are strings (decision 76) but rendered from the engine's number, so a valid
  `1.50` gives `1.5` today.
- **Decision** (amended, see below): A decimal column with no `sqlType` gives the stored text for every
  stored value: `1.50` and
  an invalid `abc` alike, which is what decision 76 intended. A computed decimal, such as a ViewDefinition
  constant, a FHIRPath literal or the result of arithmetic, has no stored text and gives the number, as
  decision 147 has it: a constant `valueDecimal: 123.450` gives `123.45` (owner, 2026-12-03;
  `AnsiTypeHintingTest`'s constant case is unchanged). Changed expectations need owner approval.
- **Alternatives considered**: the number for valid values and the text for invalid ones; keeping today's
  output; keeping the written text of constants, or of constants and literals.
- **JSON ingest** (owner, 2026-12-03): R28 is kept. The stored text of a decimal ingested from JSON is
  what ingest stored, and that text is taken to be the value. Every JSON route in use parses a dataset of
  documents, and Spark renders a number from its parsed value there whatever the type it is read as
  (probe, 2026-12-03, Spark 4.1):

    | Read                                     | `1.50` | `123`   | `1e-7`   | `100.10` |
    | ---------------------------------------- | ------ | ------- | -------- | -------- |
    | Dataset, inferred (no defined schema)    | `1.5`  | `123.0` | `1.0E-7` | `100.1`  |
    | Dataset or `from_json`, read as `string` | `1.5`  | `123`   | `1.0E-7` | `100.1`  |
    | File path, read as `string`              | `1.50` | `123`   | `1e-7`   | `100.10` |

    The last row is `io`'s read of a file path under a defined schema,
    `FhirJsonReader.read(type, path, schema)` (`FhirJsonReader.java:133-139`), which parses with
    `spark.read.schema(..).json(path)` and so keeps the text. The inferred `read(type, path)` infers
    `double` and gives `1.5`, as the first row does. Nothing in `library-api` or the server calls either
    path overload: NDJSON sources and `encode` pass a dataset of lines, defined schemas are read from a
    dataset of documents with `from_json` (`DefinedSchemaReads`), and bundles are parsed with `from_json`.
    So no JSON ingest route that `library-api` uses keeps a decimal's precision, defined schema or not;
    the `io` read of a path under a defined schema is the one exception. This is a divergence from FHIR,
    listed in FR-022, and ingest does not change here: lossless decimals are #2883's ("Rework the ingest
    mechanism for per-value validation and lossless decimals"). Spec 2881's R3 ("neither keeps the lexical
    form") holds for the routes `library-api` uses.

- **Invalid values are left out** (owner, 2026-12-03): FR-017a decides over FR-017. An invalid value has no
  System value, so a column gives NULL for a singular one and leaves it out of a `collection: true` one: an
  invalid `birthDate` of `2020-02-30` gives NULL, and the decimals `1.5` and `abc` give `["1.5"]`, the
  valid decimal as its stored text. FR-017's clause giving the stored text of an invalid value goes. For
  dates and times, a column and `toString()` then agree: the text where the value is valid, empty where it
  is invalid. Only decimals need `toString()`, which renders the number (R25), kept apart from the column
  output, which gives the stored text. A valid decimal beyond the engine's range is left out likewise
  (R29, owner, 2026-12-03).

## R29. Decimals beyond DECIMAL(38,8) are elements

- **Decision**: With `StoredDecimal.decodable` no longer removing values (FR-012), a valid decimal the System
  decimal cannot hold is an element that is empty on conversion, like an invalid value. `exists()` changes
  from false to true. Since release 11.0.0 the System decimal is `DECIMAL(38,8)`, so a decimal is beyond it
  where it has more than 30 integer digits, such as `1e30`; one with more than eight fractional digits is
  rounded half up to eight, and is not beyond it.
- **Alternatives considered**: keeping a filter for the out-of-range case only.
- **SQL on FHIR columns** (owner, 2026-12-03): such a decimal has no System value, so a column leaves it
  out as it does an invalid value: NULL in a singular column, and left out of a `collection: true` one.
  One rule covers both: an item with no System value is not in the column (R28, R32). The stored text a
  column gives (R28) is therefore the text of a valid decimal the System decimal can hold, not of every
  valid stored decimal.

## R30. Legacy-layout recognition belongs to #2922

- **Finding**: `LayoutDetector` runs only when layout detection is on, so with it off, legacy-layout data
  fails the new check with its generic message.
- **Decision**: Accepted for now. Recognising the layout by its marker is #2922's, once the Parquet on FHIR
  specification approves the marker.

## R31. Null positions are dropped on traversal (2026-12-03)

- **Decision**: A null position of an array, primitive or complex, is no item, at every level. This returns to
  Pathling 10.x, which drops such positions at the top level and under a singular parent, and makes the places
  where it keeps them (below) drop them too. For `given: ["Ann", null, "Peter"]`, `given.count()` is 2 and
  `given[1]` is `"Peter"`; for `name: [{"family": "A"}, null]`, `name.count()` is 1. The one exception is a
  primitive whose value is null but whose metadata group at that position holds an id or extensions, which is
  valid FHIR (a primitive with extensions and no value). Where the stored data carries that metadata
  (`storePrimitiveMetadata` on at ingest, or another writer storing the group), the position is an item: it
  exists, has no value, and is empty on conversion to a System type. For `given: [null, "Bob"]` with
  `_given: [{"extension": [...]}, null]`, `count()` is 2 and `given[1]` is `"Bob"`. Where the metadata is
  not stored, the element has nothing left once its id and extensions are gone, and is removed like any
  null: the same data gives `count()` 1 and `given[0]` `"Bob"`.
- **Representation** (owner, 2026-12-03): where traversal pairs a primitive's value with its metadata group,
  a position with a null value, a null id and a null or empty extension array is paired as a null, not as
  a structure with every field null. It is then a null position, dropped by the same rule as a complex
  one, and primitives need no filter of their own (`DefaultRepresentation.isElement` goes). Once paired,
  such a position cannot be told from a bare `null` in the array, so this is the only consistent reading:
  an empty group (`{}` or `{"extension": []}`) backs nothing, also for a writer that stores an empty
  extension array. A complex `{}` stays an item (R13), because it is a structure that was written.
- **Rationale** (owner, 2026-12-03): return to 10.x behaviour. Keeping positions needed a change to the
  engine's representation of items (see `design/null-positions.md`) out of proportion to the benefit for
  non-conformant data. A bare `null` in an array is not valid FHIR JSON, and a valueless primitive with
  metadata is already an item today (decision 141, D14).
- **Consequences**:
    - Positions depend on the metadata option where a null value is backed by metadata. Spec 001's
      exception 3 stays, and both behaviours are documented with the examples above (FR-021).
    - Today's engine, and 10.0.0, are inconsistent. Read without primitive metadata, a null position of a
      repeating child under a repeating parent survives as a null item. Every field that
      `DefaultRepresentation.traverse` reaches at `DefaultRepresentation.java:162`, complex or primitive,
      keeps it, because `removeNulls()` runs before `flatten()` and so acts only on the per-parent arrays
      (the same shape at `v10.0.0`). Decimals and dates, which `:152-153` send to `traverseStored`, keep it
      through its `keepAbsent` path, the only place `keepAbsent` is true. Read with primitive metadata,
      primitives are filtered by `isElement` instead. Under a singular parent `:162` filters the child's
      positions, and at the top level `ResourceRepresentation.java:227` does, and `traverseStored`
      (`ResourceRepresentation.java:241-255`) relies on the `isElement` filter of `storedValues`. The
      extension traversals (`ColumnRepresentation.java:261`, `ResourceRepresentation.java:292`) follow the
      same pattern. `count()` counts the surviving null items, while indexing one gives empty. Making
      dropping consistent at every level is a fix (T042).
    - `ColumnRepresentation.traverseChoice` (`ColumnRepresentation.java:852-864`) maps each parent with
      `transform` and does not remove the null it gives for a parent holding none of the selected
      variants, so that null can be counted as an item. It is fixed with the rest (T043).
    - The `keepAbsent` path of `traverseStored` (`DefaultRepresentation.java:212`) goes too, with the
      decimal-only branch beside it (`:214-230`).
    - FR-014's pairing over the longer of the values and the groups stays: a group with content beyond
      the end of the values is a metadata-backed null and is kept.
    - `forEach` gives no row for a dropped position, and a row with a null column for a metadata-backed
      one. No change to `UnnestingSelection` or `RepeatSelection` is needed.
    - US4's earlier scenarios, and the expectation changes R27 implied for `count()`, indexing and
      `forEach` rows, are withdrawn.
- **Alternatives considered**: R27, every position an item whatever the metadata option, which needs an
  item without a value to be represented apart from a null that means "no item"; and option C of
  `design/null-positions.md`, a null position held as a non-null structure with every field null, the
  recommended way to implement R27. Both rejected.

## R32. Column values are converted and filtered; forEach passes elements (2026-12-03)

- **Finding**: The SQL on FHIR algorithm binds a column to `fhirpath(col.path, f)`: `null` for the empty
  set, the element for one, the collection where `collection` is true. It does not say how an item with no
  value is represented, and no test in the suite has a null in an array or primitive metadata (submodule
  `238d9b2`). Its reference implementation, `sof-js` with fhirpath.js 4.10.1, run on `given: [null, "Bob"]`
  with `_given: [{"id": "g0", "extension": [...]}, {"id": "g1"}]`, gives `name.given.count()` 2,
  `name.given` `["Bob"]` and `name.given.id` `["g0", "g1"]`, but `forEach: "name.given"` gives one row,
  for `"Bob"`, with a null `id`: its `forEach` evaluates to plain JSON values and evaluates the nested
  columns against those, so it loses every primitive's id and extensions, valued or not.
- **Decision** (owner, 2026-12-03): a column converts its result to System values and leaves out items with
  no System value, as Pathling does today, so the column gives `["Bob"]`. `forEach`, `forEachOrNull` and
  `repeat` do not convert: they pass the elements, items with no value included, so the example gives two
  rows with ids `g0` and `g1`. This is Pathling's behaviour today, checked on 2026-12-03 at `62c81e0155`
  with metadata stored: `UnnestingSelection` passes each element unconverted, nested expressions resolve
  `id` and `extension` on it, and the conversion to a value happens only at column output
  (`Collection.getOutputColumn`). Today that output leaves out only items with no value that metadata
  backs. An item whose conversion gives null, such as an invalid date once T029 lands, would reach a
  `collection: true` column as a null, because `ProjectedColumn.java:79` passes the output on
  unfiltered, so T029 and T031 filter such items out of array output. With metadata off, the null
  position is dropped and one row, `(NULL, "Bob", 0)`, is given. No change to the view layer is needed;
  T037 pins it. Rule 2 of R31 depends on the stored data: it holds wherever the table carries the
  metadata, whoever wrote it.
- **Follow-up**: HL7/sql-on-fhir#444 asks the specification to state both points, with this example as a
  test case and the inconsistencies of the reference implementation.
- **Alternatives considered**: a column keeping a null for an item with no value (`[null, "Bob"]`), which
  matches indexes but needs output apart from the shared conversion.

## R33. XML text where a structure is expected fails (2026-12-03)

- **Decision** (owner, 2026-12-03): where the schema Spark infers from XML
  holds text at a path the definitions give a complex type, the structural check of FR-005 fails, like any
  other structural mismatch (T013).
- **Consequence** (owner, 2026-12-05): Spark's XML reader infers an empty element (`<meta/>`) as text
  when it has no content in any row of the batch, so a complex element empty in every row fails the
  check (`Patient: meta: expected Meta, found text`). Telling it apart from real text would need a job
  before the check. Such an element breaks FHIR's invariant ele-1 ("All FHIR elements must have a
  @value or children"). Beside content in another row it is inferred as a structure and passes. The
  JSON `{}` of US1 scenario 4 differs only because inference leaves that field out.

## R34. JSON egress of a stored decimal (owner, 2026-12-03)

Superseded by R39 for text the cast does not read, and for text that is a JSON number only once trimmed.

- **Finding**: Writing a whole resource to JSON passes each decimal through its converter's egress
  (`ResourceTransformer.java:822-825`, with `forElement` false at `:356`), which is
  `cast(DataTypes.DoubleType)` (`PrimitiveConverters.java:54`): the precision of the stored text is
  lost, and a plain cast of `abc` fails under ANSI. Only writing an element marks the decimal's text
  (`markedDecimal`) and replaces the marker with a bare number (`MARKED_DECIMAL`,
  `ResourceTransformer.java:100`). That pattern, `-?[0-9][0-9.eE+-]*`, misses texts the safe cast reads,
  such as `+1` and ` 1.5`, and texts it does not, such as `abc`, so the marker
  `{"$decimal$": "…"}` is left in the output.
- **Decision**: A stored decimal is written to JSON by one rule, for whole resources and elements alike.
  Text the safe cast reads is written as a JSON number: text that is already a legal JSON number is
  written as stored, so `1.50` stays `1.50`, and other text is written as the number the cast reads, so
  `+1` gives `1` and ` 1.5` gives `1.5`. Text the cast does not read is written as a JSON string
  holding the text, so `abc` gives `"valueDecimal": "abc"`, as XML writes `value="abc"`. No write
  fails on a stored decimal (FR-009, FR-010). This is FR-010a, implemented by T040 and tested by T034.

## R35. The tolerant decode of a numeric annotation goes (owner, 2026-12-03)

- **Decision**: `DecimalNumericKind.read` no longer decodes a `__numeric` stored at another type, and the
  test `DecimalCollectionTest.anAnnotationStoredAtAnotherTypeIsDecodedToSystemDecimal`, which pins that
  decode, is removed with it (T054).
- **Rationale**: The stored check refuses a known annotation of the wrong type (FR-007), so the decode
  could only serve data the check has already refused. Pathling 10.x had no tolerance for wrongly typed
  columns either: the engine assumed the encoders' schema, and Spark's coercion decided what happened.
  No production table carries annotations at another type. Detecting and refusing data that 10.x
  encoded is its own issue, #2922 (Identify the Parquet on FHIR layout with a versioned layout column).
- **Exception** (owner, 2026-12-08): a stored annotation is trusted as stored, except a legacy
  `__numeric` at `DECIMAL(38,6)`, which pre-release 11.0.0 builds wrote and internal test environments
  still hold. The stored check accepts it beside `DECIMAL(38,8)`, naming both in its message, and
  `DecimalNumericKind.read` widens it to `DECIMAL(38,8)`, null where it has more than 30 integer digits
  (R29). `DecimalCollectionTest.anAnnotationStoredAtTheLegacyTypeIsWidenedToSystemDecimal` pins this. A
  versioned layout marker (#2922) could later restrict it to data that marks itself as pre-release.

## R36. A field holding only `""` across a batch is absent (owner, 2026-12-04)

- **Finding**: Spark infers a field that is `""` in every row of a batch as `NullType`, so with
  `dropFieldIfAllNull` (R18) it is left out, as `null`, `[]` and `{}` are. Beside content in other rows
  the field is inferred from that content. Beside string content `""` is stored as `""`
  (`nonconformant/values/empty-strings.ndjson` and `empty-strings-only.ndjson`). Beside numeric or
  boolean content the field takes that type, `bigint`, `double` or `boolean`. Where the element accepts
  it (an integer, decimal or boolean element, such as `multipleBirthInteger` or `active`), the check
  passes, and the `FAILFAST` read then fails on the `""` row while it runs, with `EMPTY_JSON_FIELD_VALUE`,
  as a wrong JSON type for a native field does (FR-008). Where it does not (a text or date element, such
  as `family` or `birthDate`), the check fails before any job (FR-004, T006). Measured in
  `evidence/spark-json-probe.md`, Probe 3: `""` in every row gives `string` by default and is left out
  with `dropFieldIfAllNull`; `""` beside `"x"` gives `string` and stores `""`; `""` beside `5` gives
  `bigint`, beside `1.5` `double` and beside `true` `boolean`, and each read fails; each the same with
  and without `dropFieldIfAllNull`.
- **Decision**: `""` is stored as `""` only where the field has string content in other rows of the batch.
  A field holding only `""` across the batch is absent, and the documentation lists it with the other
  empty content (FR-022.3). Beside numeric or boolean content, `""` fails the read while it runs where
  the element accepts the inferred type, and fails the check where it does not, and the documentation
  lists it in the same item (FR-022.3); this case was recorded on the owner's decision of 2026-12-04.
  **Amended 2026-12-10**: `""` is absent wherever it appears, beside string content too, and beside
  numeric or boolean content the read no longer fails while it runs: every parse is permissive, so the
  value is absent where the element accepts the inferred type (ADR-0012, FR-008). The check still fails
  where the element does not.
- **Alternatives considered**: an inference pre-pass that keeps a `""` that is the only content. Rejected:
  it adds a pass over the data for content that is invalid for every parsed-text type.

## R37. A leap second in a time is the second before it (owner, 2026-12-07)

- **Finding**: FHIR's `time` grammar allows second `60`, which Java's time parser rejects, so once invalid
  times are elements (R10), `23:59:60` would be one: empty on conversion, and left out of output. A
  `dateTime` with a leap second is already taken as the second before it.
- **Decision**: `FhirPathTime` takes a leap second as the second before it, as a `dateTime` does, so
  `23:59:60` is a valid time. It compares equal to `23:59:59`, and so is its duplicate, so the
  stored times `23:59:59` and `23:59:60` give `distinct().count()` 1, and `@T23:59:60` is accepted as a
  literal. `toString()` and its output still give the stored text, `23:59:60`. This changes one
  FHIRPath-layer expectation, approved by the owner: `FhirPathTimeTest` moves `12:30:60` from the invalid
  times to the valid ones, read as `12:30:59`.
- **Alternative**: keeping the two times distinct while they compare equal, which deduplication by
  equality (R26) rules out.

## R38. A value with no System form is dropped where it is combined with a computed one (owner, 2026-12-07)

- **Finding**: combining a stored value with a computed one converts the stored one to engine form, as a
  union is stored only if every operand is (spec 001, decision 147). An invalid stored decimal, or a
  stored quantity whose value is invalid or which has no System form, such as one with a comparator,
  converts to null. A singular one was then dropped, while a repeating one stayed as a counted null item,
  so `(value.ofType(Quantity).value | 2.0).count()` left it out and
  `(component.value.ofType(Quantity).value | 2.0).count()` counted it.
- **Decision**: such a value is dropped where it is combined with a computed value (`|`, `combine`),
  whatever its cardinality. The stored decimals `1.5` and `abc` combined with `2.0` give 2 items, as `abc`
  alone combined with `2.0` gives 1, and a repeating quantity with a comparator is left out of `| 1 'g'`
  as a singular one is, as it is left out of output (FR-017a). Where a single item is converted to its
  System type, it stays an item, so cardinality is checked on what is stored (owner, 2026-12-08): `[abc, 1.5]` is two items to
  `toString()`, `+` and `>`, which fail as they would for any two items, and is not equal to `1.5`.
- **Rationale**: converting a collection to System values yields no item for a value that converts to
  empty (FR-015), and the singular and repeating forms of one expression must agree. FR-012's "is counted" holds for the value on its own and where
  stored values are combined only with stored values, which keeps them stored (FR-015.3); it does not survive a combination that leaves the value with no System value.
  Dropping it at every conversion was tried and rejected: whether `toString()` or `+` failed for want of
  a single item then depended on how many of the stored items were valid.
- **Alternatives considered**: keeping the converted value as a counted element in both forms, which needs
  a singular collection to carry a null item; and keeping a combination with a computed value stored,
  which amends decision 147.

## R39. JSON output leaves out a decimal the cast does not read (owner, 2026-12-08)

- **Finding**: R34 wrote a decimal the safe cast does not read, such as `abc`, as a JSON string. FHIR
  JSON requires a decimal to be a JSON number, and Pathling's own reader rejects a JSON string for a
  decimal when it infers the schema (FR-004), so Pathling could not read back what it wrote. R34 also
  decided "readable" with a double cast, which accepts Java suffixes such as `1d` and loses precision.
- **Decision**: a stored decimal is written to JSON by three rules (FR-010a). Text that is a JSON number
  exactly as stored is written as stored (`1.50`, `1e400`). Other text that `try_cast` to
  `DECIMAL(38,8)` reads, the cast that computes the numeric annotation and that the engine uses, is
  written as that number without trailing zeros (`+1`, ` 1.5`, `1.`, `007` and `+.5` give `1`, `1.5`,
  `1`, `7` and `0.5`). Any other text (`+-1`, `1d`, `abc`) is left out: Spark's `to_json` omits the
  field, the `_` element with the id and extensions is still written, and in an array the position is
  written as `null`, aligned with the `_` array, which a read drops (FR-013). Where no `_` entry with
  content, an id or extensions, is written at that position, the position is left out of both arrays
  instead.
- **Amendment (owner, 2026-12-09)**: after the SonarCloud review of #3109, the owner decided that a null
  position is written only where the `_` array has content at that position. FHIR JSON allows a `null` in
  a primitive's array only there, so `"precision": [0.5, null, 1]` with no `_precision`, which a reader
  without primitive metadata or an invalid value with no id or extensions produced, broke ADR 0010's
  promise that Pathling's output is valid FHIR JSON whatever it reads. The position is now left out of
  the value array and the `_` array together, so that they stay aligned.
  The same day the owner generalised the rule to every repeating primitive (FR-010b): a null position
  that no `_` entry with content backs is left out on write whatever its type, including a null that
  ingest's safe conversion stored for an invalid integer, positiveInt, unsignedInt, integer64, boolean or
  base64Binary, so that ADR 0010's promise holds for all types. Reads already drop such a position
  (FR-013), so query results do not change.
- **Rationale**: Pathling must not write what FHIR JSON forbids and what its own reader rejects. Output
  may be illegal only where the input was. A number that is not written as stored is the one the cast
  reads, at the annotation's scale of 8 fractional digits with trailing zeros stripped, which is the
  number the engine holds. The FHIR and FHIRPath
  specifications say nothing about writing an invalid stored value, so this is Pathling's choice.
- **Alternatives considered**: (A) accepting a JSON string for a decimal at inference, which would let
  the round trip work but accept input FHIR JSON forbids; (C) writing a string and documenting that the
  round trip needs a defined schema, which keeps writing output that FHIR JSON forbids.

## R40. Undescribed fields, case variants included, are dropped with a warning (owner, 2026-12-09)

- **Finding**: a JSON key that differs only in case from an element, such as `Gender` beside `gender`,
  was undescribed and so dropped from the inferred schema, and the read then failed with Spark's
  `AMBIGUOUS_REFERENCE` rather than an error naming the field. Under Spark's default case-insensitive
  analysis, its JSON inference also merges a nested key such as `name.Family` in one resource into
  `name.family` in another, and its XML inference merges such elements at any depth, keeping one
  spelling and losing the other's values without an error; its file sources refuse such keys within one
  structure with `COLUMN_ALREADY_EXISTS`. And dropping an undescribed element lost content without a
  word.
- **Decision**: a schema inferred from JSON or XML drops a field the definitions do not describe, and one
  warning is logged (WARN) for each resource type in each read, naming the paths dropped:
  `Patient: dropped fields not defined by FHIR R4: favouriteColour, name.nickname`. An unknown XML
  element, including one in another namespace, and an unknown attribute are dropped with the warning; an
  element in another namespace is named with its prefix, or with `ns` where it has none, and its content is
  never read. FHIR names are case-sensitive in JSON and in XML, whatever the session's
  `spark.sql.caseSensitive`, and Pathling does not guess: a field whose name matches a defined name only
  when case is ignored, such as `Gender`, `name.Family` or `Contained`, is an undescribed field like any
  other, dropped and named in the warning, at any depth, and the defined element holds exactly its own
  value, whether the variant is alone, before it or after it. Two undescribed names that differ only in
  case from each other, such as `color` and `Color`, are both dropped and named. Spark infers the
  schema with `spark.sql.caseSensitive` true, in a session of its own made from the caller's
  (`newSession`, with every runtime setting of the caller copied, file system settings included) and made the inferring thread's active session for the
  inference alone, so that both spellings reach the check whether they are in one structure, in different
  resources of the batch, or the defined one is absent. The caller's session is never changed; the data is
  then read in it with the schema the check keeps, without the fields it drops. Spark's JSON parser
  matches a key to a field of that schema by its exact name, so JSON needs nothing more. Spark's XML
  parser matches names case-insensitively unless `spark.sql.caseSensitive` is true, so each XML
  document is passed, before it is parsed, through one streaming pass that checks each element and
  attribute against the names its parent holds in the parse schema, as Spark matches it, and takes out
  one that is not exactly one of those names but equals one when case is ignored, with its content
  (owner, 2026-12-09). It uses the parse schema alone, not the definitions. Every other element,
  attribute and text is kept, and the root, which is the resource, is never taken out. The inference
  reads the documents before that pass, so the warning still names every variant. Dropped without a warning, as conformant content:
    - the exceptions of FR-002 that the layout does not store, `contained` and an inline resource beneath
      an element declared as the abstract `Resource`;
    - XML-level content: namespace declarations, attributes in another namespace such as
      `xsi:schemaLocation`, comments and whitespace;
    - a field whose name starts with `__`, taken as an annotation's.
- **Unchanged**: stored and defined schemas, where an undescribed column fails (FR-006, FR-007), until
  #2925. A JSON read with a defined schema drops keys the schema lacks without a warning, because Spark
  never sees them; detecting them is [#3099](https://github.com/aehrc/pathling/issues/3099)'s.
- **Rationale**: Pathling is not a FHIR JSON validator
  ([ADR 0010](../../docs/adr/0010-pathling-is-not-a-fhir-validator.md)). Data that is otherwise valid
  should be usable now for its known fields, and fully once #2925 supports such fields; requiring users to
  edit their source data first is a hindrance. The warning keeps the loss visible, as the single exception
  to FR-018. FHIR names are case-sensitive, so a case variant is not the element, and reading it as the
  element would be a guess that can store the wrong value; failing the read for it would refuse data
  whose known fields are usable.
- **Upstream**: Spark's `JsonInferSchema` compares field names exactly when it merges the schemas of
  records; SPARK-32431 (fixed in 3.1.0) made the file sources check for duplicate column names at every
  depth, case-insensitively unless `spark.sql.caseSensitive` is true, which is the `COLUMN_ALREADY_EXISTS`
  above. Neither documents the merge of nested keys under case-insensitive analysis that the probe shows.
  Probed on 2026-12-09 with Spark 4.1.0: with the setting true for the inference, JSON documents, JSON
  files and XML documents each keep both spellings as separate fields at the top level and nested, in one
  structure or across records; with it false, the nested and XML spellings are merged. On per-session
  settings, Spark's `SparkSession.newSession` is documented to return a session with separate SQLConf,
  temporary views and UDFs, sharing the SparkContext and table cache; it starts from the context's
  configuration, not the caller's, so the caller's settings are copied: every entry of the caller's
  runtime configuration (`spark.conf().getAll`) that the new session does not already hold with the same
  value. That includes entries Spark does not register, such as `fs.s3a.*`, `fs.azure.account.key.*` and
  `fs.<scheme>.impl`: Spark's `SessionState.newHadoopConf` builds the Hadoop configuration of a file read
  from the context's Hadoop configuration with every SQLConf entry (`getAllConfs`) set over it, so a
  file system setting made with `spark.conf().set` reaches the read, and must reach the inference over
  the same path. Copying only the entries `isModifiable` accepts, which are the registered non-static
  SQL settings, left these out, and an inference over a path on such a file system failed. The entries a
  session refuses to set (static SQL settings and Spark core settings, rejected by
  `RuntimeConfig.requireNonStaticConf`) usually hold the same value in both sessions, and the
  same-value test skips them. A Spark core setting can differ: Spark's session builder, given one
  for a session that already exists, writes it into that session's configuration, where it has no
  effect (SPARK-31532, fixed in 3.0.0, stopped this for static SQL settings only). Such an entry is
  left as the new session holds it, as the refusal is an `AnalysisException`. Which session Spark takes the
  setting for inference from is not documented: probed, an inference made through the isolated session's
  reader over a dataset of the caller's session still merges nested JSON and XML spellings, and an XML
  inference over a dataset of the isolated session merges them unless that session is also active on the
  thread (`XmlInferSchema` receives the setting as a constructor argument). So documents are re-created in
  the isolated session, and that session is made active on the inferring thread, which Spark holds per
  thread. No per-read case-sensitivity option exists for
  the JSON or XML source: the JSON source documentation lists none, and SPARK-45346 (fixed in 3.5.1 and
  4.0.0) concerns Parquet schema merging honouring the session setting. On the parse, Spark's
  `JacksonParser` looks a key up in the schema by its exact name, while `StaxXmlParser` has looked names up
  case-insensitively unless `spark.sql.caseSensitive` is true since SPARK-45844 (4.0.0); probed on
  2026-12-09 with Spark 4.1.0, the JSON reader, `from_json` and the JSON file source each read the exact
  key with the kept schema in a case-insensitive session, and `from_xml` and the XML reader read a case
  variant as the defined element unless the session is case-sensitive. SPARK-32431's duplicate check
  applies to the schema a read is given, which holds no two names that differ only in case once the
  dropped fields are left out, so the JSON files route reads `color` beside `Color`.
- **Alternatives considered**: (A) failing every undescribed field in an inferred schema, as in a defined
  one, which the owner took first on 2026-12-09 and then rejected: HL7's own fhirpath.js test resources
  carry four kinds of undescribed content, so conformance data itself would fail to read; (B) keeping the
  silent drop and documenting `AMBIGUOUS_REFERENCE` for case-differing keys, which loses data without a
  word; (C) failing the read where a name matches a defined name only when case is ignored, taken on
  2026-12-09 and reversed by the owner the same day: FHIR names are case-sensitive, so such a field is an
  ordinary undescribed one; (D) taking the names the parse schema keeps together across levels in the
  XML pass, which the owner chose first on 2026-12-09 and rejected the same day: FHIR R4 defines names
  that differ only in case within one resource type, `ClaimResponse.addItem.subdetailSequence` beside
  `ClaimResponse.error.subDetailSequence`, and `Contract.term.asset.subtype` beside `Contract.subType`
  and `Contract.term.subType`, so a spelling defined in one place is kept where it is a variant. Probed
  on 2026-12-09, a misplaced `error.subdetailSequence` was named in the warning and still read as
  `error.subDetailSequence` in a case-insensitive session. The only other names in R4 that differ from
  another only in case are resource types, the wrappers of contained and inline resources, which the
  parse schema never holds (FR-002), and pairs that never meet within one resource type.
