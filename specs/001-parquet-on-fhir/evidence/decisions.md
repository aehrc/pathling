# Decisions — Parquet on FHIR spec (issue #2367)

Settled during the spec interview. Supplements the earlier draft design for
this programme; where they conflict, this file wins.

## Scope

1. **Engine migration is schema-only.** The FHIRPath execution engine migrates to
   the Parquet on FHIR layout — sparse schemas, absent elements, annotation-free
   files, new decimal/quantity/coding/reference/extension conventions. The
   query-time Catalyst toolkit (`StructProduct`, `IfArray`, `TransformTree`,
   `RowIndexCounter`, `TraceExpression`) is relocated, not rewritten. Decision 1
   of the design register stands.
2. **This spec supersedes the OpenSpec changes** for this programme. It restates
   everything, including the five already-proposed changes; those directories
   are abandoned.
3. **Downstream boundary is `library-runtime` plus the Python and R bindings**,
   and the docs under `site/docs/libraries`. The server catches up separately per
   the pin strategy.
4. **Server pin is capped at library 10.0.0.** The convention changes are
   breaking for data at rest, so the library takes a major bump at the first
   convention change; the server pins at the last 9.x and must reach 10.x before
   the 9.x line stops receiving fixes.

## Absent elements and result typing

5. **Simplest approach first: a missing field yields a static `EmptyCollection`.**
   Untyped, `void` in SQL. Accepted knowingly, with the consequences documented.
6. **Shareable views carry an explicit `type`,** and a view column that declares
   a FHIR type must be cast to that type on output. This does **not** work today:
   `ProjectedColumn.getValue()` casts only at precedence level 1 (an explicit
   `sqlType` tag), never at level 2 (the declared FHIR type). It becomes a
   functional requirement.
7. **`getSqlType()` keeps throwing** when no type information is available, with
   a better message naming the column, the path and the remedy. Reached only via
   `RepeatSelection`; `FhirViewExecutor` uses `getSqlTypeHint`, level 1 only.
   Consequence: an undeclared column over an absent element fails on sparse data
   where it works on dense.
8. **A void column can escape through `fhirPathToColumn`** and
   `CollectionDataset.getValueColumn()`/`toIdValueDataset()`. Documented in Java,
   Python and R: unwritable to Parquet and ORC, omitted in JSON.
9. **Sibling column combination through `StructProduct` must tolerate a void
   column** — the hazard `RepeatSelection`'s `expectedElement` was introduced to
   avoid. Needs test coverage.
10. **Follow-up issue after the initial implementation:** typed absent elements —
    definition-derived typing at the boundary, `struct<id:string>` for complex
    results, and the resulting cross-mode type guarantee.

## Schema

11. **No minimum-field floor.** Prune to populated elements only: a complex
    element appears only if some descendant leaf is populated, so a fieldless
    struct never arises and the Parquet/JSON empty-schema failure is unreachable.
12. **Egress prunes all-null structs and null-only arrays.** Any struct whose
    fields are all null in a row serialises as `{}`, and an array of nulls as
    `[null]`; both break the round trip. Derived from the losslessness contract,
    not a new decision.

## Nested schema pruning row drop

13. **Not a defect for Pathling's engine, and no mitigation machinery.**
    Reproduced on raw Parquet and Delta, but Pathling never calls `explode`;
    `UnnestingSelection` uses a whole-element `transform` lambda and defers a
    single `inline` to the end of the projection, which blocks the leaf pruning.
14. **It becomes a design constraint**: unnesting uses whole-element lambdas and
    must never be reshaped into leaf-level pushdown. Pinned by a regression test
    over a deliberately divergent fixture, confirmed against the real engine
    rather than the SQL emulation.
15. **Documented for direct-SQL consumers** of Pathling-written tables, who are
    still exposed if they write their own `explode`.

## Decimals

16. **Query-time precision stays `DECIMAL(32,6)`.** Storage becomes lexical
    `STRING`, so the FHIR-motivated cap now applies only to computation.
    `__x_numeric` is a decode fast path, not a semantic change.
17. **Ingest: approach (a) for the initial implementation** — JSON reader,
    SQL-transformed into the PoF schema. Lexical decimal preservation on the
    `Dataset<String>` path is a **documented limitation**.
18. **File the Spark issue** — a SPARK-48148 follow-up with the repro in
    `scratchpad/decimals.py`: the exact-string-parsing fix covers only byte-array
    and `PositionedReadable` content references, so `json(Dataset[String])` and
    `from_json` still re-serialise, routing numbers through a double.
19. **Follow-up issue: the quoting pre-pass.** Quote number tokens at
    decimal-typed paths before parsing, which is unconditionally exact. Requires
    a definition-derived path matcher; a blanket "quote every number" does not
    work, because Spark rejects a quoted number against an `INT` target.
20. **Approach (b) stays on the table and is benchmarked.** Direct
    `String -> PoF variant` parsing with `VariantBuilder` is logically better —
    lossless on every route, one parse pass, detects non-conformant content in
    the same pass, and decouples parsing from schema determination — but its
    performance is unknown. After the initial implementation, compare (a) and (b)
    on performance and make the final decision then.

**Addendum — 17, 18 and 19 are moot, and 16 and 20 stand (decision 68).** The
lexical form of a decimal is no longer preserved on any path: ingest routes a
number through a double and stores its text, so the file path and the
`Dataset<String>` path now agree. 17's documented limitation therefore has
nothing to describe, 18's Spark issue no longer affects this layout, and 19's
quoting pre-pass has nothing to preserve. **16 stands unchanged** — storage is
still text and query-time precision is still `DECIMAL(32,6)` — and is called out
because a first reading of decision 68 appeared to overturn it. 20 stands, with
one of approach (b)'s advantages, losslessness on every route, no longer
distinguishing it.

## Annotations

21. **Decimal, date and quantity annotations are emitted by default,** each
    individually disableable through the annotation processor registry. The
    engine must compute correctly with any or all absent, asserted by running the
    suite over annotation-free files.

## Primitive extensions

22. **FHIRPath navigation of `_field { id, extension }` is in scope** — a new
    engine capability with its own user story and tests.

## Done criteria for the engine migration

23. The `fhirpath` suite, both YAML conformance baselines and the SQL-on-FHIR
    compliance suite pass in sparse mode, with the curated dense subset green;
    the exclusion baselines gain no new entries and obsolete entries are removed;
    the driver-2 round-trip harness passes over the R4 spec examples and a
    Synthea corpus. HAPI fixtures reach Spark through the category-C path, so the
    fluent builders survive unchanged.

## Corrections to the design document

24. Storage today is `DECIMAL(32,6)` (`DecimalCustomCoder`), not `DECIMAL(38,6)`.
    38 is `FlexiDecimal.MAX_PRECISION`, the unscaled quantity type.
25. The nested-pruning open risk does not apply to Pathling's engine, and the
    anchor-leaf mitigation as written was insufficient anyway — a retained but
    unrequested leaf is never read.
26. The first argument against schema inference — a repeating element inferring
    as struct versus array of structs — does not hold for FHIR JSON, which always
    represents a repeating element as an array. The other two arguments stand.

## Late additions

27. **Read with an inferred schema, then SQL-transform to the definition-derived
    target.** Inference never determines the stored schema, so decision 4 holds:
    types, cardinality and conventions are imposed by the transform. Presence for
    pruning falls out of the inferred schema.
28. **Reference keys are computed at query time** from the conformant `id` and
    `meta.versionId`. The old `id_versioned` existed for join performance; if the
    join benchmark shows it is needed, it returns as a PoF **annotation** under
    the annotation naming convention — a fast path the engine can do without —
    never as a bare synthetic column.
29. **`mergeSchema` on by default.** `DeltaSink` appends with it, or a divergent
    second batch fails with `DELTA_FAILED_TO_MERGE_FIELDS`. `ParquetSource` reads
    with it, with an opt-out, because without it the lexicographically first
    file's schema wins and the rest are silently null-filled. The driver-4 gate
    (mergeSchema cost over a realistic file count on object storage) can force a
    fallback.
30. **Sibling resolution is one mechanism for both primitive extensions and
    annotations.** A collection traversed to a primitive retains a handle on its
    parent struct and element name; `.id` and `.extension` resolve `_<field>`,
    and the annotation fast paths resolve `__<field>_numeric`,
    `__<field>_start` / `__<field>_end` and the quantity canonical annotation
    (`__<field>_canonical_exact`, per decision 46) the same way. Primitives never
    asked for either are untouched. Because absence is decided by the schema
    rather than the data, the fast-path-versus-compute choice is made at plan
    time.
31. **Assumption (not grilled, routine):** `EncodingConfiguration` gains the
    schema mode, the non-conformant-content switch (ignore/fail) and the
    per-annotation toggles. `max_nesting_level`, `enable_extensions` and
    `enabled_open_types` keep their current semantics for the dense schema and do
    not apply to the pruned one, per design decision 9.

## Structure (revised — supersedes the module plan in the design document)

32. **The `encoders` split is deferred and the existing encoders stay intact.**
    Separating the query toolkit from the HAPI bridge, and retiring the bridge,
    is not part of this work. What becomes of `encoders` depends on what the
    data-migration tooling needs, since that tooling may have to use it. The
    query toolkit stays where it is; `spark-toolkit` is not created.
33. **The definition abstraction still moves down** into a new low module, which
    also holds schema derivation. Moving definitions out of `fhirpath` was never
    the part being deferred.
34. **The new encoding goes into its own new `io` module**, beside `encoders`.
    Build order: `utilities -> fhir-schema -> {encoders, io} -> terminology ->
fhirpath -> library-api`, with `fhirpath` depending on all three. Nothing is
    retired and nothing is split — only additions plus one package move.
35. **Catalyst enforcement is two mechanisms.** `fhir-schema` resolves
    `spark-sql-api` only, with a build rule banning `spark-catalyst` and
    `spark-sql`. The `io` module needs `spark-sql` for column expressions, which
    pulls Catalyst in transitively, so it gets a build rule failing on any
    `org.apache.spark.sql.catalyst` import instead.
36. **Flag day, not dual-layout.** On completion the engine reads only the new
    layout. The old encoders remain for migration tooling but the engine does not
    read what they write. The test estate therefore moves in one step, via the
    category-C path (object -> JSON -> read with the derived schema), so the
    fluent builders survive unchanged.

## 37. Absent-element representation — supersedes decision 9

Decision 9 recorded "statically return `EmptyCollection` on missing fields", with
an untyped column as the accepted consequence. **Superseded.** A statically pruned
column is valid only for the schema it was built against and returns empty on a
wider dataset that does carry the element, which breaks the contract that an
expression becomes a column with no dataset in hand.

Replaced by a tolerant traversal expression resolving after the input schema is
known, with absent elements typed per finding 15. Recorded as R-005 in
`../research.md`, with the two rejected bindings —
evaluation-time binding, and an unbound column representation — recorded as
future options in R-017 at the user's direction.

Consequences: typed absence for primitives, so the untyped-column problem narrows
to absent _complex_ elements only; and shape reconciliation becomes a requirement
in its own right (findings 16–17, R-016), because two collections of one FHIR type
reached by different paths have different fitted shapes.

## 38. Milestone sequencing — the public API switches with the engine, not before

The task list is organised into four milestones: the layout (M1), bundles and XML
(M2), the engine (M3), polish (M4). M1 and M2 change nothing a user can observe.

This **fixes a defect in the earlier sequencing.** T070, T081 and T082 rewire
`PathlingContext.encode`, `PathlingContext.decode` and `NdjsonSink` to the new
layout, and they sat in US1 and US2 — before US3 moved the engine. The Phase 4
checkpoint said in as many words that the engine could not yet read what had just
been written, while the Implementation Strategy called Setup + Foundational + US1

- US2 "a complete, defensible increment". Both cannot be true: with the public
  encoder writing the new layout and the engine reading the old one, every
  encode-then-query path is broken for the whole of that window. The three tasks
  move to M3 and land after US4, so the encoder never writes what the engine cannot
  read.

Consequences for the other blocks:

- **The definition abstraction (T010–T019) and schema derivation (T028–T033) stay
  in M1.** The ingest transform writes _into_ the derived schema, and FR-008 and
  FR-012 forbid taking types or cardinality from the data, so there is no encoding
  milestone without them.
- **The structure merge and canonical ordering (T038f–T038i) move to M1**, beside
  `SchemaBuilder`. They are pure structure mechanics over `spark-sql-api` types
  with no engine dependency, and keeping them there means derivation, reconciliation
  and file merging share one notion of canonical field order by construction rather
  than two that can drift. Only the two Catalyst expressions — `ResolveOrNull` and
  `MergeCast` — remain in M3.
- **US5 stays in M3** even though its merge dependency is now in M1: its subject is
  batches arriving over time through the public write path, which does not exist
  until T070.
- **The T038a gate is unchanged in substance but cheaper.** Nothing in M1 or M2
  depends on tolerant traversal, so a failure costs less than it did. It is still
  worth running as a spike during M1, being the programme's largest unknown.

Task IDs were frozen through the restructuring, so both traceability tables are
unaffected and the ID set is identical to the pre-restructuring one.

### Addendum to 38 — the milestone labels in this entry are superseded

The core finding stands: the public API must not write what the engine cannot
read, so T070, T081 and T082 land after the engine, never before it. Everything
below about where the definition abstraction, the derivation and the structure
merge belong stands too.

What has changed is the numbering and the placement of two blocks. There are now
six milestones — the layout (M1), the engine made layout-tolerant (M2), ingest
formats (M3), the flip (M4), the gaps (M5), completion (M6) — so every "M2",
"M3" and "M4" in this entry refers to the earlier four-milestone scheme. Two
statements above are also overtaken:

- **US5 no longer waits for the public write path.** It moves to M2, ahead of the
  flip, because divergent fitted schemas arise the moment the new layout is
  written; the batches are written through `io`'s own entry points until M4.
- **"Nothing in M1 or M2 depends on tolerant traversal"** was true of the old M2,
  which was bundles and XML. The new M2 is the engine, and it does depend on it.
  T009a resolved the gate in Phase 1 regardless, and it passed.

See the addendum to decision 40 for why the sequencing was revised.

### Addendum to 38 — layout detection moves with the flip, not ahead of it

US7 was first placed in M1, carrying the previous plan's rationale that it should
"exist before there is anything for it to catch". That rationale is wrong under the
milestone structure, and inverted. The detector rejects the layout an earlier
release wrote — which, until the public API switches, is the only layout anyone has
and the one the engine still reads. Wiring it in during M1 would reject every
existing user's data for being exactly what the M1 engine expects. Before the flip
there is nothing for it to catch _and_ it would catch the wrong thing.

US7 is therefore sequenced immediately before the public API switch. It still
depends only on Setup and can be built at any time; it must not be wired in
earlier. This also keeps M1 within the stated scope — the layout and the encoding
to and from JSON — since a read-path guard is neither.

## 39. `encoders` is extended, not unmodified — correcting an overstated claim

T128 asserted `git diff main -- encoders/` is empty. That could never have held:
T038e and T038l add `ResolveOrNull.scala` and `MergeCast.scala` under
`encoders/src/main/scala/au/csiro/pathling/sql/`, which is the whole point of
FR-052 permitting the query-time toolkit to be extended. The assertion is narrowed
to what FR-051 actually requires — the HAPI bridge, the schema converter and the
existing expressions unchanged, and the module still resolving at its coordinates.

`spec.md` was already correct: FR-051 scopes to the _encoding implementation_, and
FR-052 says the toolkit "MAY be extended". `plan.md` was not, describing `encoders`
as `UNCHANGED` and "neither renamed, split nor modified"; corrected to name the two
additions. This is a specification correction surfaced by the resequencing, not a
consequence of it.

## 40. M3 runs without a green build, and that is accepted

Two overlapping spans leave M3 red from Phase 8 to Phase 12.

T037 defaults the test framework to pruned in Phase 8, while T110 in Phase 10 is
what makes traversal to an absent element yield empty. A schema fitted to a small
fixture set omits most of each resource, so between those points the FHIRPath DSL
suite, both YAML conformance baselines and the SQL-on-FHIR compliance suite meet
Spark analysis failures rather than empty collections.

Phase 9 converts the engine by replacement, not addition: after T095 it cannot
read a previous-layout decimal, and after T097 it cannot reach an extension
through a field identifier. The public API keeps writing that layout until Phase
12, so every `library-api` test that encodes and then queries is broken across
Phases 9 to 11.

Two alternatives were put and not adopted. Running the migration in dense mode —
where the derivation is unpruned and so carries no absent elements beyond the
nesting and open-type bounds that already constrain the encoder — would have
allowed the public API to switch at the end of Phase 9 and given M3 a green,
releasable interior checkpoint. It was not adopted; the author accepted the red
window instead. Keeping the engine dual-layout across the window was ruled out
earlier, by the assumption that the engine reads only the new layout on completion
and the test estate therefore moves in one step.

_Consequence_: a Phase 9 failure cannot be distinguished from a Phase 10 failure
by the build. The programme still lands as several pull requests, as `plan.md`
says, but none of them falls inside Phases 8 to 12: that span is one unreleasable
piece.

### Addendum to 40 — reversed. The red window does not occur

**This decision no longer holds, and the sequencing it described has been
replaced.** Both spans are designed out rather than accepted.

The second alternative it records — keeping the engine dual-layout across the
window — was ruled out on the assumption that the engine reads only the new
layout on completion and the test estate must therefore move in one step. That
assumption was not wrong, but it was applied too early: FR-053 constrains the
_end state_, and nothing required the transition to reach it in a single step.
Dual-layout reading then turned out to be cheap, for the reasons in decisions 47
and 48, and FR-053 now states the transitional permission explicitly.

So the engine converts by addition, the test framework gains _two_ dimensions
rather than one, and every milestone ends green with none running red in the
middle. **This addendum originally named only the schema mode**, which was not
enough: it conflated two axes and left a third unstated. Decision 52 separates
them. M2 carries the engine rewrite behind a green build, and the
switch in M4 is a writer flip.

The author accepted the red window when the alternative looked expensive, and
revised that on evidence when it did not. The cost that replaces it is recorded
in decision 51.

## 41. The Delta upsert path widens the target, reversing a deliberate guarantee

`DeltaSink`'s upsert path refuses to widen the target schema today, and
`NarrowMergeTest` asserts it: a narrower source merges leaving the target's extra
columns null, and a wider source fails on the struct mismatch. The test's own note
says the refusal is what keeps the tolerance from becoming schema evolution the
caller did not ask for.

That reasoning assumed a schema derived from encoder configuration and therefore
stable between batches. Under a fitted schema it is derived from the data, so two
batches diverging is the steady state and the refusal would fire on ordinary use.
FR-041 and FR-042 cover read and append only, so without this decision append
would silently widen while upsert refused — two answers to the same question.

T117a enables schema auto-merge on the upsert path. T100d rewrites
`NarrowMergeTest` against the new behaviour.

## 42. There is no rollback after the switch, and none is possible

Phase 12 is described as the point of no return, and the question was raised of
shipping a configuration that kept the previous layout writable, since the old
encoder remains in the build.

There cannot be one. FR-053 has the engine reading only the new layout after the
switch, so a configuration that kept writing the previous layout would produce
data that same release could not query. The rollback mechanism is the one users
already have, which is pinning to the previous library version.

Recorded here so that the absence of a switch reads as a consequence of FR-053
rather than as an omission. It belongs in the release note.

### Addendum to 42 — reversed in part. There is a rollback until M6

The reasoning held only while the engine read exactly one layout. From M2 it
reads both, so data written in the previous layout remains queryable by the
release that switched, and pinning the writer back is a genuine escape hatch
rather than a way to produce data the release cannot read.

Two limits. The hatch closes at T100e, when the previous-layout reader is removed
and FR-053 reaches its end state. And what it protects is the _engine_, not the
data: a warehouse written after the flip carries no primitive ids or extensions
until M5 (decision 49) and no annotations until then either (decision 50), so
rolling the writer back does not recover content that was never stored.

Version pinning remains the coarser mechanism, and is still what the release note
should lead with.

## 43. Canonical order is a navigable structure, not a flat ordering

R-016 established that the canonical field ordering is an input to the structure
merge rather than something it derives, because two subsequences of a total order
do not determine that order. The shape of that input was left as "the field
ordering", which is wrong.

The merge recurses, so it needs the canonical order for whatever type it has
descended into, at a depth its operands determine rather than one known
statically. FHIR's definition graph is cyclic — extensions are self-recursive, and
a reference carries an identifier that carries a reference — so the expanded
schema tree is infinite. Dense mode bounds it by configuration and pruned mode by
data, but the merge must reach whatever depth the operands actually carry. A flat
list orders one level and leaves every level beneath it in discovery order, which
passes a single-level test and is wrong.

The input is therefore a lazily navigable canonical structure, answering two
questions at any node: the field order here, and the structure under a given field
name. Navigation on demand is what makes an infinite tree representable without
forcing an expansion the operands never ask for.

_Where it lives_: the interface is declared in `utilities` beside the merge, so
`encoders` sees the interface and never `fhir-schema`, so the rule that
`encoders/pom.xml` is not modified (T009, FR-051) is satisfied without a
trade-off. The
definition-backed implementation sits beside `SchemaBuilder` in `fhir-schema`,
which already walks the same cyclic graph and must decide the same positions, so
derivation and merging cannot drift into two notions of canonical order.

_Consequence for the specification_: FR-057 defined canonical order as definition
order restricted to the fields present, which leaves the layout's own fields —
the annotations, and the metadata group beside a primitive — without a position.
They have no definition element, so two implementations could both claim to be
canonical and still produce structs that compare positionally wrong, which is the
failure FR-057 exists to prevent. FR-057 now fixes their positions relative to the
element they accompany. FR-058 needed no change, since it only ever required a
recursive field-wise union.

## 44. Non-conformant content is ignored by default, and the mode is a flag

`contracts/library-api.md` left the default of the strictness switch to the
implementation and required it to be stated. It is **ignore**, with failing as
the opt-in.

The contract enumerates the behaviour changes a caller must be told about, and an
ingest that begins failing on content the previous implementation accepted is not
among them. The previous implementation parsed leniently, FR-043 preserves the
encoding signatures and SC-008 rules out an incompatible public API change, so a
fail-by-default switch would break working pipelines on upgrade under a
requirement set that promises the opposite. Ignoring is not silent: FR-018 forbids
silent truncation in either position, so ignored content is still detected.

The schema mode is carried as a flag defaulting to the fitted schema, rather than
as a type of its own. The derivation distinguishes the two by which of
`SchemaBuilder.dense` and `SchemaBuilder.pruned` is called, so the choice is
already binary there, and a parallel two-valued type would be a second
representation of the same thing. A top-level enumeration would not violate the
letter of the coding conventions — `TerminologyMode` is one — but it would add a
representation the derivation does not take.

_Consequence for the specification_: the Strictness row of
`contracts/library-api.md` now states the default. This also supersedes the
remainder of decision 31, which still reads as though `EncodingConfiguration`
gains these options; the Key Entities note in `spec.md` and T033 already place
them on a new surface beside it, because FR-051 forbids modifying the module that
class lives in.

### Addendum to 44 — reversed. There is no switch

Decision 68 removes the strictness switch entirely. Ignoring is not the default
any more, it is the only mode: content the definitions do not describe is nulled
and one warning names it. `SchemaConfiguration.failOnNonConformantContent` goes,
and with it the option T070 would have threaded onto `PathlingContext`, Python
and R. The reasoning for ignoring _by default_ survives intact — a fail-by-default
ingest would break working pipelines on upgrade — and what is withdrawn is only
the opt-in half. The schema-mode half of this decision is unaffected.

## 45. A choice expands to the types FHIR declares, not to the definition library's aliases

A choice that admits a reference is declared in FHIR as `Reference(X|Y|Z)`, one
type. The definition library accepts a name per target — `productMedication`,
`productSubstance` — and a further name for an untyped resource,
`productResource`, all of them aliases for the same reference. The expansion took
the full set of valid names, so `ActivityDefinition.product` became five fields
where FHIR declares two.

**The expansion is now the declared type list.** A declared class the library
reports as a reference target contributes one `<element>Reference` field, at the
position of the first such target; the targets that follow contribute nothing. A
class that is not a target takes the name the library gives it. The untyped
resource alias appears in no declaration and so is never emitted.

The alternative was to keep the aliases, which costs three dead columns per
reference-bearing choice in every stored structure, forever, and puts names into
the layout that no FHIR instance can populate. Field order is part of the type
(FR-057), so a column emitted once is emitted for the life of the layout. There
is no reading of the data that would fill them.

_Consequence beyond the layout_: `ofType()` and `as` over a reference-bearing
choice now see `Reference` once rather than the target resources. That is the
FHIR-declared surface, so it is the surface the engine should present.

_What holds the rule_: the sweep over every choice in every R4 resource computes
its oracle from the definition library alone — the valid names, less the target
aliases, less the untyped resource alias — rather than from the expansion under
test, so it fails if the collapse drops too much as readily as if it drops too
little. The name-building fallback that used to hide a type the library maps to
no name is gone; such a type is now an inconsistency in the definitions and
raises. Open types need no special handling: `Extension.value[x]` declares
`Reference` itself, reports no reference targets, and has no untyped-resource
alias, so the rule leaves all 59 of its variants in place.

## 46. Both canonical quantity annotations are emitted, under one toggle

Decision 21 settled that a quantity carries a canonical annotation. It was then
read as a choice between the specification's `__<field>_canonical` and a
magnitude-preserving one of Pathling's own, and the second was chosen, because
the specification types its value as a fixed-point decimal whose absolute
precision is constant regardless of magnitude: canonicalisation shifts magnitude
by arbitrary powers of ten, so a nanogram rounds to zero and quantities differing
by orders of magnitude compare equal. That reasoning is intact, but it only ever
argued that the specification's form cannot serve the engine. It never argued
that a file should not carry it.

**Both are emitted**: `__<field>_canonical`, the specification's, at the type the
specification gives it; then `__<field>_canonical_exact`, Pathling's, carrying
the same canonicalisation without the fixed scale. The engine reads the second.
An interchange consumer reading the specification's layout finds the first, under
the name the specification gives it, which it would not if Pathling emitted only
its own. The cost is one further column beside a quantity, which is small against
being unreadable to every other implementation of the layout.

**The order is spec form first**, and it is stated rather than left to fall out
of the code. Field order is part of the type (FR-057), so a consumer comparing
structures positionally depends on it, and interchange-first puts the
specification's annotation where a reader of the specification expects it.

**One toggle governs the pair.** Under FR-021 the individually disableable unit
is the annotation _kind_ — decimal, date, quantity — and these are one kind in two
representations, as the date range annotation is one kind in two fields. A caller
disabling the quantity annotation is saying it does not want the canonicalisation
stored, not choosing between two spellings of it. Splitting into two toggles
remains available additively if an interchange-only consumer ever asks for the
specification's form without the engine's.

_The shape of the exact form_: the previous Pathling layout carried
canonicalisation in two fields, `_value_canonicalized` and `_code_canonicalized`
— value and base unit code. A single `__<field>_canonical_exact` slot must
therefore carry the unit as well as the value; on the value alone, one metre and
one second compare equal. The Spark type is settled with the encoder (T066), but
that constraint is fixed here, not left to be rediscovered.

_Consequence for the specification_: FR-005 required the specification's
annotation to be absent and now requires both. The deviations table in
`contracts/storage-layout.md` records an addition rather than an omission, the
capability-regression rows in `evidence/encoder-scope.md` are resolved rather than
live, and `contracts/engine-semantics.md` says which of the two the engine reads.

## 47. The engine converts by dispatch, not by replacement

The migration of the engine was sequenced as a replacement: Phase 9 would move
decimal decoding, quantity handling, extension access and reference keys to the
new layout, losing the previous one as it went. That is what made the window in
decision 40 unavoidable.

It is not necessary. The tolerant traversal expression T009a proved is already a
dispatcher — its `replacement` is a `lazy val` matching on the resolved child's
`dataType`, choosing a field reference where the field is present and a typed
null where it is not. Branching on which _layout_ a column is in is the same
mechanism with a richer match, over discriminators that are all present in the
resolved schema: a `DECIMAL(32,6)` value with a `_scale` companion against a
lexical string, `_value_canonicalized` against `__<field>_canonical_exact`, a
`_fid` field and a root `_extension` map against inline extensions, a stored
versioned key against its absence.

_The rule that keeps this sound._ Every branch of a dispatching replacement MUST
yield the same `dataType`. That is what keeps T108's fitted-versus-dense
equality true and therefore FR-054. **This entry originally weakened the rule
across layouts**, requiring only agreement on the FHIRPath-visible type, because
the extension structures genuinely differ in shape and the difference was
absorbed as traversal continued. Decision 55 removes the need for that: the
previous layout is normalised to the new layout's shape inside the expression,
so the strong form holds everywhere. Two layouts never meet inside one query, so
FR-056 reconciliation is unaffected.

_Where the dispatch lives — superseded._ This entry placed it in the engine's
collection classes. Decision 55 moves it into the traversal expression, which is
the same mechanism applied at one site rather than six.

_The rule this inherits._ FR-023 requires an annotation's use to be decided from
the schema rather than per row. Layout dispatch is held to the same standard: it
resolves once per schema, at analysis time, never per row.

## 48. Old-layout extension access collapses into one expression

Supporting both layouts looked dearest for extensions, because the previous
mechanism is structurally unlike the new one: a `_fid` on each element and a
root-level `_extension` map, against inline nesting.

Inspection says otherwise. `_extension` is named in exactly one file in the whole
engine, `ResourceCollection`, and the access itself is one fixed shape in
`Collection.traverseExtension` — the root map, keyed by the element's own `_fid`.
There is nothing to keep alive beyond that one expression.

That the map is reached by ordinary traversal of the resource's own column,
rather than as a separate top-level column, is also what makes decision 55
possible: it puts the map within reach of the traversal expression's own child
chain, so normalisation needs no reference the expression cannot carry.

Better than that, supporting both is a net simplification. `extensionMapColumn`
is a constructor parameter on fourteen collection classes, carried for the single
reason `ResourceCollection`'s own javadoc gives: preserving the resource-level map
across copies with a different column representation, because the resource handle
is lost during traversal. T094 restores that handle — it was already required for
annotations and primitive metadata — so the map can be re-derived at the traversal
site and the parameter removed. T094a does this, and it is layout-independent: it
can land as soon as T094 does, and would be worth doing even if there were only
one layout.

## 49. Primitive ids and extensions are deferred past the flip, writing included

Both halves of FR-003's metadata group and all of FR-034 move to M5.

The reading half costs nothing to defer: the previous layout cannot represent
primitive ids or extensions at all, and the engine cannot navigate them today, so
there is no behaviour to regress. The spec already called this new capability
rather than migration.

The writing half is a real cost, and it is the author's decision taken with that
cost stated. FR-017 makes the pruned-schema round trip unconditional, and
`_birthDate: {id, extension}` is legal FHIR JSON, so not populating the group
means dropping content. The group itself is derived by `fhir-schema` from Phase 3
either way; it is T061, the transform, that is deferred — so on a pruned schema
the group prunes away for want of data, and on a dense one it is present and
null. FR-017 therefore carries a carve-out until T078c closes it.

_What bounds it._ FR-018 forbids silent truncation, so the carve-out requires the
loss to be **detectable**, on the same terms the dense-bounds clause already sets.
T057b asserts it and T067a implements it, both in M1. Without that pair the
carve-out would be an aspiration rather than a requirement.

_What makes it survivable._ Adding the metadata group in M5 changes struct shape
between files written before and after, which is exactly the divergence US5's
merge exists to handle, and US5 ships in M2, ahead of it. `MetadataGroupStructure`
is already built in `fhir-schema`, so nothing is wasted by the deferral — it is
simply not wired into the `io` transform until M5.

_What users should be told_: a warehouse written between the flip and M5 will
want re-importing at M5 if its sources carry primitive metadata. T042's remedy
already points at re-import; this adds a second occasion for it.

## 50. The flip lands annotation-free

The encoder emits no annotations at the switch. Each kind — the decimal numeric
annotation, the date bounds, the quantity canonical pair — lands afterwards in
M5, one at a time.

FR-022 is what makes this safe and is not weakened by it: an annotation is a fast
path and never required for correctness, so the engine computes every value from
the structure. That requirement was always going to be met; this decision only
means it is met _first_ rather than alongside.

_The consequence to plan around._ At the flip every annotated operation runs its
computed path — lexical decimal decoding, UCUM canonicalisation per row, computed
reference keys for joins — so the flip is where query performance is at its worst
and most honest. T136 therefore stops being a record and becomes the input that
orders M5. FR-033 already anticipates the specific case: if a precomputed
reference key proves necessary for join performance it is expressed as an
annotation, and that is a question T136 answers rather than guesses.

_What it stages._ FR-021 is met progressively and in full only at the end of M5,
and FR-023 lands with the first kind, since choosing a fast path presupposes one
exists. T089 changes character with it: the annotation-free suite is the ordinary
path at the flip rather than a special case, and the annotated case is what needs
per-kind coverage afterwards.

## 51. M2 builds code M6 deletes, deliberately

The dispatch arms decision 47 introduces are not a product feature by default.
Their purpose is to keep the build green while the engine is rewritten, and to
make the flip a writer flip rather than a migration. T100e removes them in M7.

This is the cost that replaces the red window, and it is worth naming rather than
discovering: some of the work in M2 exists to buy a green build and a safe flip,
not to ship. **Decision 55 shrinks it considerably**: the arms are now branches
of one expression rather than second paths through six files, so what M6 deletes
is a single site and the collection classes were only ever written once. What it buys in exchange is a true before-and-after over the same
data for T110 — the riskiest change in the programme — which the previous
sequencing could not offer, because under it there was no green baseline to
compare against.

_Open until T049a._ If the source boundary ends up routing earlier-layout data
rather than refusing it, the arms become a product feature, deserve product-grade
coverage, and T100e's scope shrinks accordingly. That is why T049a is a gate
rather than an ordinary task. **It has been moved to Phase 7**, at the head of
M2: it sets the coverage standard for the arms, so settling it in Phase 13 would
have decided in M4 how work written in M2 should have been tested. Its wiring
stays in Phase 13.

_Deferred (2026-09-26)._ The owner has moved T049a to the start of M7, to be
settled with the other migration questions. Until then the arms are treated as
transitional, which is the default above, and Phase 13 builds the check with a
provisional default. The earlier text of this decision placed T100e in M6; it is
in M7, since the dense schema became M6.

## 52. Three axes, not one, and the test framework carries two of them

Decision 40's addendum claimed the red window was designed out because the
schema mode became a dimension. That was right about the conclusion and wrong
about the reason, in a way that would have produced a red window anyway.

There are three independent axes, and an argument that covers one covers
neither of the others.

1. **Absence.** A field the definitions describe that the schema does not carry.
   Tolerant traversal (T110) is what makes it empty rather than an analysis
   failure.
2. **Conventions.** A field that is present _in a different shape_ — a lexical
   decimal against a fixed-precision numeric, an inline extension against a
   `_fid` and a root map, a quantity with or without its canonicalised
   companion. Tolerant traversal does nothing for these; the Phase 8 dispatch
   arms (T095–T098) do.
3. **Density.** How much of the layout a schema carries. This is the axis the
   addendum named, and the only one T037 addresses.

Two consequences, both now in the task list.

**Absence is not peculiar to the fitted schema, and T110 moves to Phase 7.** The
existing encoder already omits fields past its nesting bound, so the current
layout has absent fields too. The engine half-handles them today: the
`UnresolvedFallbackIfMissingField` trait is applied at the repeat directive and
the variant transform, but ordinary traversal calls `getField` bare, which is
why `FhirViewExtraTest` carries two excluded `forEach` cases under issue #2625.
Emitting the tolerant expression at every step closes that gap, so it is owed to
the current layout and belongs ahead of any fixture movement rather than two
phases behind it. T101–T107 and T110–T113 move with it.

**Conventions need their own dimension, T037a.** Routing the fixtures onto the
JSON path is what puts them on the new conventions, and the engine does not
learn those until Phase 8. Moving them first would not produce a loud failure;
it would produce a silent one, a decimal comparison comparing strings. So the
layout is a dimension defaulting to the previous conventions, opted into per
test as each dispatch arm lands, and flipped at T100g.

_Consequence_: T037 may keep pruned as its default, but only because T110 now
precedes it in the same phase. Under the previous ordering that default was the
unsafe one, and the addendum's own argument required the opposite.

## 53. Layout detection covers the write path, not only the read path

FR-037 and SC-006 as written name sources. The detector tasks followed them and
touched `FileSource` and `CatalogSource` only.

That leaves the write path open, and decision 41 is what makes it matter: with
auto-merge enabled on append and upsert, a write into a table holding an earlier
layout no longer fails cleanly. Where column types conflict it fails with a
storage-layer schema error rather than the actionable message FR-037 promises.
Where they do not — a resource type carrying no decimals, for instance — it
succeeds, and the merge leaves one table carrying marker fields from both
layouts.

That hybrid is the case decision 47's soundness argument assumes cannot arise,
since it holds that two layouts never meet inside one query. Nothing enforced
it. FR-037a now states the write-side obligation, T046a applies the check before
the merge is attempted, T042a asserts it, and T039a covers the mixed schema that
none of T039's four cases reached.

## 54. Two missing-field mechanisms, and a gate to choose between them

T038e adds a `RuntimeReplaceable` that resolves a traversal to a field reference
or a typed null. `UnresolvedFallbackIfMissingField` already does a similar job
in the same file, reached as `nullIfMissingField` and `emptyArrayIfMissingField`
from the repeat directive and the variant transform.

Keeping both without deciding which owns which site would leave two answers to
one question in the module FR-052 protects. The choice is also not cosmetic: the
existing mechanism works by catching an `AnalysisException` inside `mapChildren`,
which is precisely the analyzer-ordering fragility T038d exists to guard against,
whereas the new one is a declared replacement the analyzer resolves normally.

T110a settles it before T110 lands, and records which sites each mechanism owns.

## 55. The two layouts meet inside the traversal expression, and nowhere else

Decision 47 established that the engine converts by dispatch rather than
replacement. It placed the dispatch in the engine: the decimal collection, the
quantity collection and encoding, the base and resource collections, and the
reference machinery each learned to read both layouts. That is four sites, six
files, and a second path through each of them.

It does not have to be there. The traversal expression already resolves against
the input schema, so it can **normalise** the previous layout to the new one
instead of passing the difference upward. Above the expression the engine then
sees one layout, and every collection class is written once.

_What made this look impossible, and why it was wrong._ The objection was
extensions. The previous layout keys a resource-level map by each element's
field identifier, and that map is not the child being traversed, so reaching it
appeared to need a reference the expression cannot carry: the analyzer spike
found that `CheckAnalysis` rejects a `RuntimeReplaceable` whose replacement is
unresolved, which rules out naming a column from inside the replacement.

The map is not a separate column. `ResourceCollection` reaches it by ordinary
traversal of the resource's own column representation, so it is a field on the
resource struct. The expression can therefore walk its own child's extraction
chain down to the resource root and emit a struct-field access beside it — built
entirely from resolved leaves, which is exactly what the spike says is required.
The expression stays unary and no unresolved reference is introduced.

_What this buys._

- **One site instead of six.** T094b holds every normalisation branch. T095 to
  T098 become new-layout implementations with no second path.
- **A single-file removal.** T100e deletes those branches. Decision 51's
  trade — building in M2 what M6 deletes — shrinks to that one expression.
- **A rule restored.** Decision 47 had to weaken its own soundness rule across
  layouts, because the extension structures genuinely differ in shape, and lean
  on the dispatcher being reapplied at each step to absorb the difference. Under
  normalisation every branch yields the new layout's shape outright, so the
  strong form — every branch yields the same `dataType` — holds everywhere.
  T108's fitted-versus-dense equality and FR-054 rest on the strong form.

_What is not yet settled, and why T038m is a gate._ Two things. Inside the
`transform` that wraps every repeating element the child is an
`UnresolvedNamedLambdaVariable`, and the walk to the resource root terminates
there, so the map is not self-derivable; it must be supplied from the handle
T094 retains, which would make the extension branch binary and is a change to
the construction the spike validated. And normalisation is necessarily per level
rather than per subtree, since the extension type is self-recursive and its
expansion infinite — sufficient because T110 reapplies the expression at every
subsequent step, but worth proving rather than assuming. If either fails, the
design reverts to decision 47 as originally written.

_Amended by decision 74_: the premise that the map is a field on the resource
struct is false, so the extension branch takes the map as a second child, named
as the `_extension` column, and the extension struct keeps the previous layout's
type.

_The cost that stays._ A previous-layout decimal is normalised to its lexical
form and then parsed back, where dispatch in the decimal collection could have
read the stored numeric directly. The same holds for a stored canonicalised
quantity and a stored reference key. The previous layout is transitional and
T136 measures the computed paths, so this is recorded rather than treated as an
objection.

## 56. Type unification is one entry point, and it closes a defect that predates this work

Unification today is two mechanisms with disjoint callers.
`FhirPathBinaryOperator.reconcileTypes` promotes the FHIR type, by implicit cast
only, and is reached from equality, comparison and arithmetic.
`CombiningLogic.prepareArray` normalises a SQL shape, by an `instanceof` check
for exactly one type, and is reached from union and combine. No site does both.

**Neither unifies complex types.** `convertibleTo` reduces to
`typeEquivalentWith`, which compares the FHIR type and the FHIRPath type and
says nothing about structure. Two collections of one complex type whose SQL
shapes differ are therefore reported compatible and handed to the equivalent-type
path, which compares mismatched structs.

_This is already broken, before anything in this programme._ Under the previous
layout and a dense schema the exposure is bounded but real: the encoder truncates
a recursive expansion at its nesting bound, so the same recursive type met at two
depths — a `Questionnaire.item` at one level against one at the level below —
carries two different struct types. Comparing them fails although the FHIR types
are compatible.

The fitted schema does not introduce the problem, it widens it. Absence is no
longer confined to recursion depth, so two non-recursive elements of one type
reached by different branches can differ in shape too. **The solution is the same
for both**, which is why the fix belongs here rather than in a separate defect
change: by-name projection into the merged type, under the canonical order
(FR-056 to FR-058).

Two consequences for the tasks.

- **One entry point, and every site routed through it.** T113a builds it and
  deletes the decimal special case; T113b routes equality, comparison,
  arithmetic, union, combine, conditional selection, membership and choice
  traversal through it. Enumerating sites is what the layout dispatch did before
  decision 55, and the failure mode of a missed site is identical: a Spark
  analysis error rather than anything the engine can explain.
- **The defect is pinned before it is fixed.** T104b runs the recursive case
  against unmodified behaviour and records the failure, so the fix is
  demonstrable and the release note is accurate about what changed.

## 57. The strictness switch governs the definitions, and neither the JSON nor the values

The switch (FR-018, decision 44) asks one question: is this content something the
definition set describes? Two neighbouring questions are deliberately outside it,
and both are answered loudly regardless of how it is set.

**Malformed JSON fails the read.** The reader runs in `FAILFAST` mode. Spark's
permissive default substitutes a row of nulls for a document it cannot parse,
which is precisely the silent truncation FR-018 forbids — and it would be
governed by a switch whose default is to ignore. A document that is not JSON is
not content outside the definition set; it is not content.

**A malformed value fails at execution.** A primitive is stored by a plain
`cast`, not a `try_cast`, so `"abc"` in an integer element raises rather than
becoming null. This rests on ANSI mode, which is Spark 4's default and which
nothing in Pathling disables: the only switch is `pathling.test.ansiEnabled`,
an ad-hoc developer property in the `fhirpath` test harness that no build
profile sets. Were ANSI ever turned off by default, a malformed value would
become a silent null and this decision would have to be revisited — `try_cast`
plus a finding is the alternative.

The line between the two is the definitions. The switch is about a _schema_
disagreement, where ignoring is a coherent choice because the content simply has
nowhere to go. A value that contradicts its own declared type is not a
disagreement about the schema.

**Amended after M1's first review: the policy stands, and its mechanism did not.**
The review raised a malformed boolean as a defect, and probing it showed the
reasoning above was wrong in three ways, all measured.

- **ANSI mode is the caller's, not Pathling's.** "Nothing in Pathling disables
  it" was true and beside the point: a library runs in someone else's session.
  With it off, `"not-a-boolean"` and `99999999999` stored as null, and
  `"valueInteger": 1.5` stored as `1` — silent truncation, which FR-018 forbids
  outright, reached by a setting this decision assumed nobody would change.
- **With ANSI on, the cast still accepts what FHIR does not.** Spark casts `yes`,
  `y`, `t` and `1` to true. `"active": "yes"` was stored as `true`.
- **A decimal is stored as text, so no cast ever sees it.** `"value": "abc"` was
  stored, and egress then emitted it with its marks leaked into the string.

None of this touches the policy. A value contradicting its own declared type
still fails regardless of the switch, for the reason given above: it is not a
schema disagreement, so ignoring it has nowhere coherent to put it. What changed
is how the failure is reached. `PrimitiveValues` checks each value against the
lexical form the R4 definitions declare for its type — the `regex` extension on
the `boolean`, `integer`, `unsignedInt`, `positiveInt` and `decimal` profiles,
taken from the specification's own files rather than written from memory — and
casts with `try_cast`, which does not depend on ANSI mode. A value failing either
raises an error naming the element and its declared type. It does not name the
value, which is patient data and is headed for a log.

The review proposed the other remedy this decision named: `try_cast` plus a
finding, so the switch could ignore a malformed value. That was not taken, because
it would reverse the policy rather than repair it; a user who wants it is asking
for a different decision, and this one should be overturned explicitly if so.

Types stored as text other than decimal — dates, codes, identifiers — are not
checked. Storing them changes nothing about them, and validating FHIR content is
not this layout's job; a decimal is the exception because the layout's own egress
depends on it being one.

T057c and T059a. The cost was not measurable: `io`'s round-trip classes ran no
slower with the check than without it.

### Addendum to 57 — reversed, on the terms this decision set

This decision closed by naming its own reversal condition: the alternative remedy
of `try_cast` plus a finding "would reverse the policy rather than repair it; a
user who wants it is asking for a different decision, and this one should be
overturned explicitly if so." Decision 68 is that overturning, taken explicitly.

A value contradicting its declared type no longer fails. Validation is deferred
along with everything else in decision 68's first scope point, and the mechanism
that replaces it is narrower than `try_cast` plus a finding: the converter
compares the column's inferred type against what the element's encoding admits,
and nulls the element where they disagree. `LEXICAL_FORMS` and the `raise_error`
path go with it, so the three measured defects this decision recorded — ANSI mode
being the caller's, the cast accepting `yes`, and a decimal no cast ever sees —
are addressed by the class check rather than by a lexical guard. Two things this
decision protected are consequently lost and are recorded as accepted: value-range
validation, so `positiveInt` of `0` is stored; and per-value granularity, so one
non-conformant value voids its element for the whole file.

**Malformed JSON still fails the read.** The `FAILFAST` reader mode is untouched:
a document that is not JSON is not content outside the definition set, it is not
content.

## 58. Shape mismatch is detected in both directions, not just the one named

T057a names one case: a repeating element supplied as a single object. The
reverse — a singular element supplied as an array — is the more dangerous of the
two and is detected on the same terms.

Spark will not refuse it. Asked to store `["male"]` where the definitions declare
a singular `code`, it renders the array as its own text and stores the string
`[male]`, which is neither an error nor the input. That is a silent corruption
where the case T057a names is merely a loss, so a check that covered only the
named direction would leave the worse half open.

Both are therefore one finding kind, reported through the switch and never
coerced. Leaf-against-structure travels with them, because the target type
derived from the definitions is the authority on all three questions at once.

## 59. Conformance is judged against the canonical structure, not the derived schema

The obvious check — compare the observed keys against the fields of the schema
the derivation produced — is wrong in the dense mode, and wrong in a way that
would hide the very loss FR-017 asks about.

A dense schema omits fields for two unrelated reasons. Some elements the
definitions do not describe, which is what the strictness switch is for. Others
the definitions do describe, but the configured nesting depth, extension switch
or open types bound them away. Judging against the derived schema conflates the
two and reports the second as undescribed content, which is both untrue and the
wrong remedy: the caller's recourse is to raise the bound, not to fix the data.

The check therefore runs against the canonical structure, which is the
definitions and nothing else. The bounded loss is a separate question with a
separate answer, `BoundsCheck` at T078b.

Name resolution is not an alternative to either. The definition library resolves
`valuePatient` and `valueResource`, names decision 45 establishes that no FHIR
instance can populate and the layout has no column for, so a check built on it
would accept content that is then silently dropped. Verified: with detection
against the canonical structure, `Observation.valuePatient` is reported.

### Addendum to 59 — moot while the check is absent

Decision 68 removes `BoundsCheck` from M1. The distinction this decision drew is
still the right one and is not withdrawn: a bound is not a disagreement with the
definitions, and reporting one as undescribed content would point the caller at
the wrong remedy. There is simply nothing to keep separate while the bounds go
unreported. Reinstate this decision with the check.

## 60. The metadata group is stripped before the schema is fitted, until M5

A fitted schema is fitted to the data, and the transform reads that as _the data
as stored_ rather than the data as supplied. Primitive id and extension keys are
therefore removed from the observed schema before it is handed to the pruner.

Without this, a source carrying `_birthDate` produces a stored schema with a
metadata group in it that every row leaves null, because the transform does not
populate the group until T061. A column that is null by construction is worse
than an absent one: it reads as capability the layout does not yet have.

The content is reported rather than dropped in silence, which is what FR-017's
carve-out requires of it and what T057b pins.

**This has a consequence at T061.** When the metadata group is populated, the
strip must come out, or the group will be written into rows of a schema fitted
not to carry it. The strip and the population are one change in two milestones,
and T078c is where the carve-out closes.

### Addendum to 60 — the strip disappears with the separate pruning step

Decision 68 collapses derivation into the transform, so there is no observed
schema handed to a pruner and therefore nothing to strip beforehand.
`ResourceTransformer.stored()` deletes. The behaviour this decision wanted is
unchanged and is now structural: a metadata group is a node the single traversal
declines to emit while nothing populates it, so no column that is null by
construction can arise.

The consequence at T061 survives in a different form. When the group is
populated, what changes is the traversal's decision to emit it rather than a
strip that has to be removed — one place either way, and still the same change
in two milestones.

## 61. An extension needs no case of its own

The layout stores an extension inline, meaning as the structure the definitions
describe, on the structure carrying it, recursing as far as the source does.
That is what the ordinary structural mapping does, so there is no
extension-specific path in the transform and the task that called for one
(T062) has no implementation.

This was measured rather than assumed. An extension component was written, and
hard-wiring its predicate to false left every test green — the branch returned
exactly what the branch beside it returned. It was removed.

The result belongs to the layout rather than to the transform. The previous
encoding needed extension-specific code because it had nowhere to put an
extension: a scalar column cannot carry one, so extensions were hoisted into a
map at the root of the resource and keyed by an identifier added to every
composite. Neither the map nor the identifier exists here, and with them gone an
extension is an ordinary element. T052 is where inline storage is stated, since
there is no component for it to point at.

Extensions on _primitive_ elements are the other half of FR-003 and are
unaffected: they belong in the metadata group beside the element, which is
`PrimitiveMetadataTransform` at T061.

## 62. A decimal is marked into the document and unquoted out of it

A decimal is stored as text so that its lexical form survives (FR-002), and it
must appear in the document as a number. The JSON writer quotes text and offers
no way to say otherwise, per column or at all, so egress marks the value and
unmarks the document: the stored text is wrapped in U+0001 on the way in, and
one `regexp_replace` over the finished document removes the marks and the quotes
around them together.

This is a deliberate ugliness in an otherwise declarative path, and it is
recorded because it is exactly the kind of thing a later reader tidies away.
Tidying it away silently re-quotes every decimal, and a round trip that compares
text to text stays green while doing it.

_Why the mark is safe._ The writer escapes a control character, so a value
carrying the six characters of the escape sequence is escaped again and cannot
match a pattern that requires one backslash. Only a raw control character in the
data could collide, and only where the whole value is a mark, the characters a
decimal is written with, and the other mark.

_Why it is only decimals._ Every other primitive is stored as text the document
also quotes, or as an integer, long or boolean the writer renders as itself.
There is no second class of value with this problem.

_How it is held._ `DecimalRoundTripTest` asserts on the raw document that a
decimal and a string carrying identical characters come out as `1.50` and
`"1.50"` respectively, so the discrimination is proven to be by definition
rather than by content. The comparator refuses a number matched against its
text, so the round trip cannot pass by comparing strings to strings.

### Addendum to 62 — reversed. There are no marks

Decision 68 removes lexical decimal storage, and with it the reason this
decision existed. A decimal is stored as the text of a double and written by
casting that text back to a double, so the JSON writer emits a bare number
without help. The U+0001 mark, `markedValue`, the `MARKED` pattern and the
document-wide `regexp_replace` in `unmarkedDocument` all delete, which also
removes a regular expression pass over every serialised document. The warning
this decision carried — that a round trip comparing text to text stays green
while the marks leak — no longer applies, because there is nothing to leak.

## 63. An array drops its null elements, which collides with primitive metadata

FR-019 requires that an array whose elements are all null be omitted rather than
written as an array of nulls. The implementation drops null elements
individually and omits the array when none survive, because an array of three
values one of which pruned away is an array of two, not an absent element.

**That is right for M1 and wrong from M5.** FHIR's primitive metadata mechanism
is positional: `"given": ["Jane", null]` beside `"_given": [null, {...}]` uses
the null in `given` to hold the place of a value whose id or extensions live in
the parallel array. Dropping it shifts every position after it, and the two
arrays no longer describe the same element.

Nothing is broken today, because the metadata group is neither written (decision 60) nor read back, so a positional null carries no information and the Synthea
corpus does not exercise one. The collision arrives with T061.

Two consequences.

- **T061 must revisit this**, together with the strip in decision 60. Populating
  the metadata group without changing the pruning writes a group whose positions
  do not line up with the element beside it, which is worse than not writing it
  at all. T078c is where the carve-out closes and where both are settled.
- **T076's corpus does not expose it, which was measured rather than assumed.**
  The expectation recorded here was that the R4 examples would carry a value
  array with a positional null and so round-trip one element short. They do not.
  Of the 2,911 example resources the specification publishes, 81 carry primitive
  metadata and **none** carries a null inside a value array; the single null in
  the entire corpus sits inside `_given`, which the harness's exclusion removes
  wholesale, leaving the `given` beside it untouched. T076's exclusion therefore
  did not need widening, and the narrower assertion is correct rather than
  lucky.

    **This does not discharge the hazard, and T061 must still revisit it.** What
    was measured is a property of the corpus, not of the layout: no published
    example happens to place a value beside metadata in a way that requires the
    placeholder. The moment Pathling _writes_ the metadata group it must write
    those placeholders itself, and the pruning above would drop them. The
    collision arrives with T061 exactly as stated; what has changed is only that
    no existing test will catch it first, so T061 has to bring its own.

### Second addendum to 63 — the pruning that dropped the placeholder is gone

Decision 71 deletes the filter this decision is about. A positional null in a
value array now survives the round trip: measured on
`"given":["Ann",null,"Bee"]`, the document comes back with the null in place,
where before it came back two values long. What T061 has to solve is therefore
only the half that remains — Pathling does not yet write the metadata group, so
there is nothing to align the placeholder with — and not the collision between
that group and a filter. Should the pruning return, as a custom serde or as an
ingest-side invariant (T134h), the placeholder is the case that must be carried
with it, and this decision is why.

## 64. An inline resource is dropped for want of a type, and mis-reported as undescribed

Three elements in R4 hold an inline arbitrary resource: `DomainResource.contained`,
`Parameters.parameter.resource` and `Bundle.entry.resource`. The layout represents
none of them, which is right. It accounts for them in two different ways, and only
one of those is correct.

`DefinitionCanonicalStructure.addElement` omits `contained` by name, with a comment
saying why, and `StrictnessCheck` reports its presence as a `containedResource`
finding. That is FR-006 working exactly as written.

The next branch of the same method returns early when `ElementDefinition.getFhirType()`
is empty — "an element the definitions do not give a type cannot be represented".
An element declared as the abstract `Resource` has no `FhirType`, so it takes that
branch and never reaches the structure. `StrictnessCheck` then finds observed
content with no matching entry and reports `undescribedContent`: _the definitions
describe no element of this name_.

**That sentence is false.** The definitions do describe `Parameters.parameter.resource`
— it is declared, 0..1, of type `Resource`. What is true is that the layout cannot
represent its type. The outcome is right and the diagnosis is wrong, which is worse
than it sounds: a finding is the only thing a user gets, and this one sends them
looking for a typo in their data.

Measured by T076, over `parameters-example.json` in the specification's own examples.

Two consequences.

- **`Bundle.entry.resource` takes the same branch**, and M3's explode path (T058,
  T068) goes through it. Whoever writes that will meet this as "the definitions
  describe no element of this name" for an element the definitions plainly describe.
- **The remedy is not T076's.** It spans the definition abstraction, the kinds
  `NonConformantContent` offers, and `StrictnessCheck`'s dispatch, and the right
  shape is probably a fourth kind naming an inline resource rather than widening
  `containedResource`. T134e raises it. T076's job was to find it.

## 65. Each milestone is its own issue and its own pull request, against a spec-only baseline

`ssh:build` delivers a spec bundle as one pull request. This programme is too
large for that: M1 alone is 64 tasks and 44 commits, and the six milestones
together are 203. A reviewer given all of it at once cannot hold the contract and
the diff in mind together, which is the failure the adversarial review exists to
prevent.

So the delivery is restructured, and the branch topology carries the structure:

- **`issue/2367` holds the specification and nothing else.** It is reset to
  `b5fe0679d6`, the last commit that touched only `specs/`. It is the baseline
  every milestone targets, and it never carries implementation.
- **Each milestone is a sub-issue of #2367** — #2761 M1, #2762 M2, #2763 M3,
  #2764 M4, #2765 M5, #2766 M6 — on its own `issue/<n>` branch, with its own
  pull request against `issue/2367`. The milestone table records the numbers.
- **Each pull request gets its own adversarial review**, scoped to that
  milestone's phases.

**The spec bundle is not split.** The milestone table is already the partition,
and the functional requirements cut across milestones — FR-016's round trip is
proved in M1 and extended in M3, M5 and M6; FR-017's carve-out is opened in M1
and closed in M5. A reviewer needs the whole contract to judge any part of it.
What is scoped is the review, not the specification.

**This makes the reviewer prompt a deviation from `ssh:build`'s.** An adversarial
reviewer handed the full spec and one milestone will correctly report every
later-milestone requirement as unmet, and be useless. The scoped prompt therefore
adds three constraints: judge only the phases this milestone names; treat a
requirement another milestone owns as out of scope rather than as a failure; but
**a milestone that forecloses or contradicts a later requirement is in scope**,
because that is the one failure the scoping would otherwise hide.

CI needs no change. `.github/workflows/test.yml` triggers on a bare
`pull_request:` with no branch filter, so a pull request against `issue/2367`
gets the same checks as one against `main`.

## 66. Ignoring undescribed content can shorten an array

Found by M1's first review, and not a defect.

With the switch set to ignore, an occurrence of a repeating element whose only
content is undescribed has nothing left once that content is dropped, and FR-019
omits it: `Patient.name = [{"family":"Keep"},{"bogusField":"onlyThis"}]` stores one
name, not two. The dropped field is reported as a finding; the change in the
array's length is not reported separately.

That is what ignoring means. Nothing conformant was left in the second
occurrence, and FR-019 forbids storing an empty object in its place. It is the
same cascade the metadata exclusion needed in the round-trip harness (decisions
60 and 63), arising from content the definitions do not describe rather than from
content the layout does not yet write. It is recorded because no decision said
so, and because a caller reading positions across the source and the stored
data needs to know that ignoring can move them. Setting the switch to fail is
the remedy for a caller who cannot accept that.

### Addendum to 66 — the remedy this decision named no longer exists

Decision 68 removes the strictness switch, and this decision's closing sentence —
"Setting the switch to fail is the remedy for a caller who cannot accept that" —
goes with it. Array shortening is now unconditional. Because the round trip
treats array order as significant, it joins the exception list in decision 68
rather than remaining a documented behaviour with an escape hatch. The finding
that reports the dropped field is still raised, as a warning.

### Second addendum to 66 — the shortening itself no longer happens

Decision 71 defers the pruning that shortened the array. An occurrence whose only
content is undescribed now keeps its position and is written as an empty object,
so the array's length is preserved and the document that carries it is not
conformant FHIR. The input that produces it is outside what the layout accepts,
and `PrunedSchemaGuaranteeTest` asserts the empty object rather than the shorter
array so that the cost is visible. What this decision found is unchanged — that
ignoring content can leave an occurrence with nothing in it — and only the
treatment moved.

## 67. The definitions report R4 types, and the engine is left alone

FR-015 had the definition abstraction report a type as a module-local value
rather than as the R4 enumeration, so that a type code R4 does not contain would
be representable. T018 introduced that value as `FhirType`, and T019 converted
the engine to it. The requirement is withdrawn and both are undone: the
abstraction reports `FHIRDefinedType`, and `fhirpath` differs from the baseline only
in the imports T010–T011 changed and its dependency on `fhir-schema`.

**Nothing in this programme needed it.** A provider for another version or for
profiles is a non-goal, so every type the abstraction reports comes from HAPI's R4
model. That was checked rather than assumed: walking every element reachable from
every R4 resource, 825 element definitions including each type a choice can take,
finds no `@DatatypeDef` name the enumeration does not contain. The only use of a
code outside R4 was the test that proved FR-015 held. `FhirTypeCoverageTest` now
pins the opposite property through the abstraction itself, because a dense schema
visits every element and would fail derivation outright if R4's model ever
declared a type its own enumeration lacks.

**The cost was out of proportion to that.** T019 touched about fifty files in the
engine: the collection hierarchy, the type system, search, the view executor and
the YAML and DSL test support. Its dispatch on a non-enum value also cost the
compiler's help, turning `TokenMatcher`'s `switch` into an equality chain and
admitting a misspelt `FhirType.of(...)`. A milestone that is meant to leave the
engine's behaviour unchanged is easier to review when the engine's diff is
visibly only motion.

**One semantic difference, unreachable here.** `FHIRDefinedType.NULL.toCode()`
returns Java `null`, where `FhirType.NULL.toCode()` returned `"null"`, so
`PrimitiveTypes.isPrimitive` would throw rather than answer for that sentinel.
Nothing reaches it: the HAPI-backed definitions report an absent type as an empty
`Optional` and never as the sentinel, and the sentinel's only users are in the
engine, which does not derive schemas. A provider that reports it would have to
be written to say "no type" the way the abstraction already does.

**What it defers.** Whatever delivers a non-R4 or profile-backed provider will
have to introduce a version-neutral type then, and by then `fhir-schema` and `io`
consume the reported type as well as `fhirpath`. That is accepted: the change is
mechanical, and it will be made against a real second provider rather than a
hypothetical one.

**The engine's dependency on `io` is removed with it.** T009 added `io` to
`fhirpath` ahead of any use, on the grounds that the engine's tests must
eventually write data in the new layout (R-002). Nothing in M1 does, so the
dependency is added by the milestone whose tests first need it.

## 68. M1 is narrowed, and schema derivation collapses into the transform

The scope of M1 is narrowed to the value layer, and the derivation of the stored
schema stops being a step of its own. Eight scope points were settled, and three
structural consequences followed from them.

**The scope points.** Annotations, the primitive metadata group, `contained`
resources and support for non-FHIR fields are deferred to later phases. Non-FHIR
fields, and FHIR fields whose JSON encoding type contradicts the definitions, are
ignored: the field is nulled and one warning names what was dropped, with no
failing mode and no switch. Decimals need not preserve precision or lexical form,
only numeric equivalence, so standard Spark JSON read and write are used with a
double as the serde intermediate at both ends; storage remains `StringType`, as
the Parquet on FHIR specification requires. The round-trip invariant holds
subject to the exceptions these create. The schema continues to be derived
through the `fhir-schema` abstraction. Conversion follows the spike's
converter-table idiom, with a converter named for every primitive type.
Conversion is unit tested on specialised cases. Large-scale round-trip testing
over synthetic resources is limited.

**The structural consequences.** Every primitive gets its own named converter
rather than a default branch. The bounded and unbounded traversals of the
definition graph become two implementations of one strategy. Schema derivation
collapses into the transform, so there is no derived `StructType` and the stored
schema is the result of the columns the transform builds.

Every deferred item is additive: none changes the shape of what is stored, only
what is stored beside it or what is reported about it.

### The decimal path

A decimal is read with standard JSON inference — no `primitivesAsString` — which
yields `DoubleType`, or `LongType` where every value in a file is integral. The
converter casts that to `StringType`. At egress the stored text is cast back to
`DoubleType` and the JSON writer emits a bare number. The stored text is
therefore what a double round trip produces, not the source's lexical form:
`1.50` stores as `1.5`, and a forty-digit decimal stores at the double's
precision. Both remain numerically equal to the source.

Storage stays conformant, because `PrimitiveTypes` keeps `decimal -> StringType`.
Query-time precision is unaffected, because the engine still reads text and
decodes to `DECIMAL(32,6)`: decision 16 and FR-035 stand exactly as written. An
earlier reading of this change, in which a decimal was _stored_ as a double,
would have broken both; that is not what was decided.

`DecimalTransform` is deleted in full — the `primitivesAsString` read option, the
U+0001 mark, `markedValue`, and the document-wide `regexp_replace` in
`unmarkedDocument`, which was a regular expression pass over every serialised
document. With both ingest paths now routing through a double, the file path and
the `Dataset<String>` path agree, so the documented per-path limitation has
nothing left to describe and FR-020 is withdrawn rather than reworded.

`DoubleType` is used at egress rather than the spike's `DECIMAL(38,6)`, which
quantises a second time at a different precision, renders every decimal at six
decimal places, underflows magnitudes below `1e-6` to zero and overflows above
about `10^32` to null.

Measured on PySpark 4.0.1, script `evidence/scripts/double_serde.py`. The stored
text is Java's `Double.toString`, and the JSON writer renders the same form:
`1.50` stores and writes as `1.5`, `100` in a mixed file as `100.0`, `0.0000001`
as `1.0E-7`, `1e20` as `1.0E20`, `1.5e2` as `150.0`, and forty digits as
`1.2345678901234568E39`. Every one satisfies FHIR R4's decimal regex, which
permits an exponent and an optional sign in it, so the stored text stays
conformant at both ends.

Two observations follow. The stored text depends on the file's other values: a
file whose decimals are all integral infers `LongType` and stores `100` as `100`,
where the same value in a file containing any fraction stores as `100.0`. Both
parse to the same decimal, so nothing downstream is affected, but the stored
bytes for one resource are not a function of that resource alone. And egress
never writes a bare integer, because the cast is to a double.

### The converter table

A map from FHIR primitive type to a converter, in the spike's idiom but total
over the primitives rather than covering the five the spike had. What is not
taken from the spike is its walk: it iterates the inferred columns and passes
unknown ones through unaltered, which is the opposite of the ignoring rule, and
it takes cardinality from the data, which FR-008 and FR-012 forbid.

The acceptance rule is per column, by shape and class. Inference types a column
from every value in a file, so one value can re-type the column; the converter
compares the inferred type against what the element's encoding admits, and where
they disagree the element is nulled and logged, for the whole column. Shape is
unchanged by this decision: `shapeMatches` already nulls an element whose
cardinality contradicts the definitions, and one given as a structure where the
definitions declare a leaf or the other way about.

`decimal` accepts `DoubleType` and `LongType` and stores `StringType`. `integer`,
`unsignedInt` and `positiveInt` accept `LongType` and store `IntegerType`.
`integer64` accepts and stores `LongType`. `boolean` accepts and stores
`BooleanType`. `base64Binary` accepts `StringType` and stores `BinaryType`. The
remaining fifteen accept and store `StringType`, and each is a named entry rather
than a default branch, because the types they carry diverge as soon as anything
is added beside one of them and a table with a default branch has to be
restructured before that addition can land. A totality test asserts the table
covers whatever the definitions can report.

Every cast is a `try_cast`. Inference never produces `IntegerType`, so an
`integer` element always arrives as `LongType` and a value beyond 2^31 would
raise under ANSI and be silently wrong without it. Measured:
`try_cast(3000000000L AS INT)` is null and `try_cast(7L AS INT)` is 7.

`decimal` accepting `LongType` is not leniency. `"value": 100` is conformant FHIR
for a decimal element, and inference gives `LongType` whenever no value in the
file carries a fraction, so rejecting it would reject correct input. The
asymmetry with `integer` is deliberate: a `DoubleType` column against an integer
element means some value in that file carried a fraction, which is not
conformant.

Two consequences are stated rather than left to be discovered. A single bad value
can void an element for a file: one `1.5` among integers re-types the column and
the rule then drops that element for every resource in the file. This is the cost
of a per-column check, and it is accepted, because casting per value turns `1.5`
into `1` and `"yes"` into `true`, which is a plausible wrong answer rather than an
absence. And value-range validation goes: `positiveInt` of `0` and `unsignedInt`
of `-1` pass the class check and are stored, because the lexical-form regexes in
`PrimitiveValues` are no longer needed once the class check subsumes the cases
they were written for.

### base64Binary becomes binary

The Parquet on FHIR specification maps `base64Binary` to the Parquet `binary`
primitive type with no logical type. In Spark, `BinaryType` writes as Parquet
`BINARY` unannotated, whereas `StringType` writes as `BINARY` annotated `STRING`.
`PrimitiveTypes`' `base64Binary -> StringType` is therefore a deviation from the
specification, unrecorded in FR-001's deviation list and described as "Text" in
the data model. Fixing it removes a deviation rather than adding one.

It also converges with the existing encoder, which maps
`Base64BinaryType -> DataTypes.BinaryType` (`R4DataTypeMappings.scala:217`) and
already applies `unbase64` on the way back (`StringCollection.java:341-347`), so
the new layout agreeing with the old one here makes the M2 engine work smaller.

The ingest converter is `unbase64`; the egress converter is `base64` wrapped in
`regexp_replace(..., "[\r\n]", "")`. The strip is still required on Spark 4.0.2,
where `spark.sql.chunkBase64String.enabled` defaults to true
(`SQLConf.scala:3831-3837`) and `base64()` breaks its output into lines of at
most 76 characters.

This costs one round-trip exception. FHIR R4's `base64Binary` regex is
`(\s*([0-9a-zA-Z\+\=]){4}\s*)+`, which permits whitespace between groups, so
decoding and re-encoding canonicalises a wrapped value onto one line: the same
bytes, a different string. The same regex omits `/`, a known erratum, which is a
further reason not to guard base64 lexically.

### The traversal, and why there is no derived schema

Two walks over the definition graph become one, and the derived `StructType`
disappears with the second of them.

Before this decision, `SchemaBuilder.pruned(resourceType, stored(observed))`
derived a target type and the projection then walked that target pulling from
`observed`. The two had to agree with each other about what presence means, and
the cost of keeping them in agreement was visible in the code:
`ResourceTransformer.stored()` existed only to strip metadata groups before
pruning, so that the target did not carry a column the projection would never
populate; `shapeMatches` and `observedField` re-derived a correspondence the
first walk had already established; and `column()` carried an
`IllegalStateException` for the case where the two disagreed.

There is now one walk, driven by the definitions, returning `Optional<Column>`
per node. The observed schema is threaded through it as an argument rather than
modelled as anything: where it lacks a child, the pruned mode returns empty and
the node does not appear, and the dense mode returns a typed null. The stored
schema is `select(columns).schema` — never constructed, so it cannot disagree
with what is written.

**The strategy.** What the two modes disagree about is one question, asked at
every node of a cyclic graph: which children to descend into, and when to stop.
Dense answers from configuration — nesting depth, the extension switch, the
open-type set. Pruned answers from the data, and terminates for free because the
data is finite.

That question already has an interface. `CanonicalStructure` in `utilities` is
`fieldOrder()` plus `field(name) -> Optional<CanonicalStructure>`, and `field()`
is documented as expanding only when called, which is what the cyclic graph
required in the first place. A bounded implementation returns `Optional.empty()`
at the bound, and that is the termination signal. No interface change is needed.
The unbounded implementation is today's `DefinitionCanonicalStructure`, which
egress and the structure merge need because both want the full order regardless
of what any dataset carries; the bounded one carries the three bounds out of
`SchemaBuilder` and becomes the only place FR-044 lives. A third implementation
driven by a supplied target schema falls out later for free, and is what reading
into an existing table's layout wants (FR-042, T118).

One detail must not be reversed: the bound belongs in `field()`, never in
`fieldOrder()`. The contract says `fieldOrder()` reports the full order at a node,
unrestricted by what any structure carries, and `StructureMerge` depends on that.
A bounded cursor still names every child and refuses to expand the cut ones.

**The one place a type is still needed.** Dense mode must emit something for a
subtree the data does not carry, and `lit(null).cast(t)` needs a `t`. It does not
need an explicit `StructType`: built structurally, the type is correct by
construction — `struct(lit(null).cast(leaf) as name, ...)` recursively, and a null
of the same construction for an absent repeating element. The engine already
types absent elements this way (FR-055). What must not happen is a fallback that
materialises a `StructType` for this case alone, because that reintroduces the
second derivation and with it the drift FR-010 exists to prevent.

**Why dense mode stays.** Collapsing only the pruned path would have left
`SchemaBuilder.dense` as a second derivation, which FR-010 forbids. Under the
strategy there is one traversal and two cursors, so FR-010 is satisfied by
construction rather than by a promise the code has to keep, and dense mode stays
in M1 at no structural cost.

**Three things to watch.** `DefinitionCanonicalStructure` memoises per FHIR type
(T038i); a depth-bounded cursor cannot, because the same type at different
remaining depths gives different answers, so the key becomes (type, remaining
depth) — a correctness bug wearing the clothes of an optimisation. Termination
needs a test per cursor, because a cursor bug on a cyclic graph does not fail, it
hangs. And the post-order prune must be safe in dense mode: a bound cuts whole
subtrees rather than emptying a struct, so applying FR-011's rule uniformly
should be harmless, but it should be asserted rather than assumed.

**The cost.** `SchemaBuilder` and `SchemaPruner` delete, and with them the
independent testability of the schema. T028, T029, T030 and T030a assert
derivation against a definition context today; those assertions move onto
`transform(...).schema`, which is a stronger test — it checks what is written
rather than a model of it — but a slower and less isolated one, needing a session
and a fixture. Error locality goes too: "the derivation is wrong" and "the
projection is wrong" stop being distinguishable failures. `fhir-schema` keeps the
definition abstraction, `CanonicalStructure` and its implementations,
`LayoutEntry`, `LayoutFields` and `PrimitiveTypes`. Nothing downstream is
affected — layout detection reads schemas from files, the merge works on
`CanonicalStructure`, and the engine's absent-element typing needs
`PrimitiveTypes` and a definition rather than a derived schema.
`ResourceTransformer` was the only production consumer of either deleted class.

This is the largest change in this decision and it rewrites code that is finished
and green. What makes it affordable is that the interface it needs already exists
and already has the right shape.

### Ignoring, and what silent means

Ignoring is the only mode. The field is nulled and one warning names what was
dropped; there is no fail branch, no switch, and no configuration. This overturns
decision 44, which made ignoring the default with failing as an opt-in, and
decision 57, which held that a value contradicting its declared type fails
regardless of the switch. Decision 57 anticipated the request: "a user who wants
it is asking for a different decision, and this one should be overturned
explicitly if so." This is that overturning.

Choosing warn-and-continue keeps most of the machinery, and this decision says so
rather than claiming a deletion it does not make. A warning has to name what it
dropped, so `StrictnessCheck` survives whole — all four branches: `contained`, an
undescribed key, a metadata group, and a shape mismatch — each now producing a
warning where it used to produce either a warning or a failure.
`NonConformantContent` survives too, losing only `outsideDenseBounds`. What
actually goes is narrow: `SchemaConfiguration.failOnNonConformantContent`, the
raising branch of `ResourceTransformer.report()`, the `raise_error` path and
`LEXICAL_FORMS` in `PrimitiveValues`, and every test that asserts a failure.

The `contained` and metadata-group branches keep their warnings although both are
deferred. Deferring a capability does not require dropping it in silence, and the
warning costs one line in a channel that exists anyway.

Removing the switch has a consequence decision 66 did not anticipate. That
decision recorded that ignoring can shorten a repeating element, and named
setting the switch to fail as the remedy for a caller who cannot accept it. That
remedy no longer exists. Array shortening is now unconditional, and since the
round trip treats array order as significant, it is a round-trip difference that
must be named rather than left to the harness to discover.

### Dense-mode bounds reporting is removed

`BoundsCheck` is removed from M1 and parked as a follow-up. It reported the
content that the dense mode's three configured bounds leave out of the schema,
naming which bound was responsible. The bounds themselves stay — they are what
makes a dense schema over a cyclic definition graph finite, and FR-044 preserves
their meaning — so only the reporting goes, and dense-mode ingest now drops that
content silently. This is no regression against the current release, whose
encoder also truncates silently at its nesting bound, and it does not touch the
default mode, where the bounds never applied.

Decision 59, which separated this check from the strictness check so that a bound
would not be reported as undescribed content, is moot while the check is absent
and should be reinstated with it.

### What the round trip now proves

FR-016's guarantee survives, with numbers compared numerically rather than
lexically, and subject to an exception list long enough to state in one place:
primitive element ids and extensions (unchanged, FR-017's carve-out); `contained`
resources (unchanged, FR-006); `Bundle` (unchanged, FR-007); decimal lexical form
— trailing zeros, exponent notation as written, and precision beyond a double;
`base64Binary` whitespace; non-FHIR fields and fields whose JSON encoding type
contradicts the definitions, including the array shortening that follows from
dropping them; a conformant value dropped because a sibling value re-typed its
column; and content the dense bounds drop, which was previously detectable.

`SemanticJson` compares numbers as `Double.parseDouble(a) == Double.parseDouble(b)`,
which needs no tolerance and admits all five of T072's forms. Its kind comparison
stays, because it is what stops a serialiser that quotes every number from passing
a comparison built on text.

**The honest cost.** M1's exit criterion moves from "lossless, or loud about what
was lost" to "lossless for the resources we test". The ignoring rule and the
reduced corpus compound: detection is removed at the same time as the corpus that
would have exercised it is reduced, and the result lands on the M4 flag day,
where this specification names silent loss as the worst failure mode in the
programme. This is a legitimate trade for a faster M1, recorded as a trade with
named follow-ups rather than absorbed.

### Testing

One converter test per primitive type, in both cardinalities, since the converter
recurses through arrays and the scalar/array split is where this codebase has
historically broken. A totality test asserting the table covers every primitive
the definitions can report belongs beside `FhirTypeCoverageTest`.

`SyntheaRoundTripTest` (T077) is the synthetic corpus and is deferred.
`SpecExampleRoundTripTest` (T076) is reduced rather than removed: its corpus is
hand-authored R4 specification material, not synthetic, and it is what found
decision 64 and the `ActivityDefinition.timingTiming` cascade, neither of which a
unit test would have produced. `PersistedRoundTripTest` (T078d) is cheap and is
the only test that proves the Parquet layer, so it stays.

Cutting the other way, the derivation tests gain rather than lose. T028, T029,
T030 and T030a now assert against the schema that is actually written, and each
cursor needs a termination test, which the bounded one does not have today
because the bounds lived inside `SchemaBuilder`.

_Consequence for the specification_: FR-002 keeps "stored as text" and loses "in
their lexical form"; FR-006 loses its detection half; FR-010 is reworded, since
"with pruning skipped" describes a step that no longer exists; FR-016 compares
numbers numerically; FR-017 loses its dense clause; FR-018 is withdrawn for this
phase; FR-020 is withdrawn outright. FR-001 needs no change, because
`base64Binary` was never among the deviations FR-002 to FR-005 record — it was an
unrecorded one, and it is now removed rather than documented. FR-008, FR-009,
FR-011, FR-012, FR-021, FR-035, FR-044 and FR-057
are unchanged, several of them better served than before. SC-001 is reworded to
the corpus that survives. `data-model.md` and `contracts/storage-layout.md` carry
the decimal, `base64Binary` and `contained` rows that change with these.

Findings 18 to 22 in `spark-type-findings.md` each carry a note saying how this
decision bears on them, and none is deleted, because they are measurements.
Finding 18 described an alternative to the marking this decision removes and is
superseded. Finding 19 no longer applies to Pathling once `primitivesAsString`
is gone, though it remains a correct observation about Spark. Findings 20, 21
and 22 stay live: 21 is load-bearing for a second reason now, since egress must
consult the definitions to know that a text column is a decimal to be cast for
the writer, and 22's exponent clause is what makes the stored text conformant.
Finding 23 is added, recording the measurement above, from
`evidence/scripts/double_serde.py`.

### Addendum to 68 — a decimal also accepts a decimal column

The converter for `decimal` accepts `DecimalType` at any precision, beside
`DoubleType` and `LongType`. Inference gives `DecimalType(p,0)` to a column
whose values are all integral where one of them is beyond the range of a long:
measured on Spark 4.0.2, `100` and `12345678901234567890` in one file infer
`decimal(20,0)`. Without this, that conformant content was dropped for the
whole file with an encoding-mismatch warning, a loss FR-016's exception list
did not name. The asymmetry with `integer` stands, because no integer element
can hold such a value.

The stored text of such a column is that of the decimal, so
`12345678901234567890` stores exactly rather than at a double's precision.
Egress still casts to a double, so the value is written back numerically
equal to the source but not textually identical, as every other decimal is.

## 69. The dense schema mode becomes a milestone of its own, after the gaps

The dense schema mode leaves M1 and becomes M6, after the annotations and the
primitive metadata group. It is raised as issue #2771. What was M6 becomes M7 and
keeps issue #2766, because an issue number need not match a milestone ordinal. The three options that bound
the dense mode stay in the public API throughout, accepted and without effect on
the new layout until M6 lands.

### Why this is available now and was not before

Decision 68 kept the dense mode in M1 for a structural reason: collapsing only
the pruned path would have left `SchemaBuilder.dense` as a second derivation,
which FR-010 forbids. That reason does not survive its own decision. With
`SchemaBuilder` deleted outright there is no second derivation to leave behind,
so deferring the dense mode leaves one traversal with one strategy rather than
two walks that have to be kept in step. FR-010 is met vacuously until there is a
second mode to meet it against, and it is met by construction when that mode
arrives, because the strategy is where the two differ and nothing else is.

The deferral was proposed once before in this programme on structural grounds and
withdrawn when the strategy formulation dissolved them. The grounds now are scope.

### What leaves M1

T031a, the bounded cursor, moves whole. It exists only to make a dense schema
over a cyclic graph finite, and it was the most intricate piece of new code M1
had left. T030, the mode-parity test, moves with it, as do T033 and T033a, the
configuration.

Two shrink. T030a keeps definition order and loses "a pruned structure's field
order is a subsequence of the dense one", which needs a dense structure to be a
subsequence of. T031c keeps the unbounded termination test, and the bounded one
arrives with the cursor as T031d.

One thing disappears rather than moving. Decision 68's "one place a type is still
needed" — the typed null a dense schema must emit for a subtree the data does not
carry — has no occasion to arise: in the pruned mode an absent child is
`Optional.empty()` and nothing needs a type. The dense post-order prune question
goes with it, and both return in M6 as T031e.

`SchemaConfiguration` is deleted rather than reduced. The strictness switch went
with decision 68, the annotation toggles belong to M5 and the schema mode now
belongs to M6, which leaves the class with no live field. `ResourceTransformer.of`
takes the definitions alone. The class is recreated in M5 by the first toggle that
needs it, or in M6 by the mode, whichever lands first.

The strategy interface is not extracted in M1. The traversal walks
`DefinitionCanonicalStructure` directly, whose `elementStructure` already returns
an `Optional` in the shape a bounded implementation will want, and the interface
is extracted in M6 with both implementations in hand rather than guessed from one.

### The options stay in the public API and do nothing

`max_nesting_level`, `enable_extensions` and `enabled_open_types` are public in
Java, Python and R. FR-044 gives them meaning for the dense schema only, so from
the flip until M6 they are accepted and have no effect on data written in the new
layout. They are kept rather than deprecated or made to fail: FR-043 preserves the
encoding signatures, SC-008 rules out an incompatible public API change, and the
mode they bound is deferred rather than abandoned.

This is documented rather than warned about. A warning would fire on every context
carrying a non-default value, for a window that ends when the mode lands, and the
contract is where a user finds out what an option does.

_Amended by decision 94_: the documentation of the three options is left describing the
previous encoder's bounds until M6, where T033 rewrites it.

That window is the cost of this placement and it is not small. M5 is twenty-one
tasks across two phases, landing as a series of independent increments. FR-009 and
FR-044 are unmet for its duration, and SC-002's curated dense subset with them.

### The hazard this creates in M5, and what is done about it

The argument for placing the dense mode after M5 rather than before it is that M5
is where the layout's width is settled — annotations and the primitive metadata
group each add columns — so building the bounded traversal afterwards builds it
once, against the final column set, rather than against a layout about to grow.

That holds only if M5 decides its dense questions deliberately, and two of its
tasks decide them whether or not they mean to. An annotation is a column beside an
element, and whether a dense schema carries one for every element it describes is
a width decision: `evidence/merge-cost.md` measures a dense `Observation` at 1371
leaf columns, and an annotation per element multiplies that. And FR-017's carve-out
already asserts dense behaviour — the metadata group, "on a pruned schema it does
not appear and on a dense one it is present and null" — which T078c closes in M5,
with no dense mode to check it against.

So the questions go into the tasks that decide them rather than being left to be
discovered in M6. T063 to T066 state what a dense schema does with an annotation
column, and T078c states what it does with the metadata group. Neither needs a
dense mode to answer; both need someone to have asked.

### What M4 can no longer assert

T108 asserts that one column expression, built without reference to any dataset,
gives equal results on a fitted and on a dense dataset (FR-054, SC-010). With the
dense mode in M6 its dense arm cannot run at the flip.

It is not moved, because the property it protects — that the expression-to-column
API's unchanged signature is honest — is wanted at the flip rather than two
milestones after it. It runs at M4 over two fitted datasets of differing width,
which exercises the same schema independence, and regains its dense arm in M6 as
T108b. SC-010 is therefore satisfied in two parts.

### Corrections to decision 68 carried here

Two claims in decision 68 do not survive contact with the code. They are corrected
here rather than left in the instructions T031a carries into M6.

The traversal cannot be written against `CanonicalStructure`. It needs the FHIR
type, the cardinality and the entry kind, all of which live on `LayoutEntry` and
are reachable only through `DefinitionCanonicalStructure`. And the extension
switch and the open-type set cut primitive leaves, which `field()` returning empty
cannot express, since it returns empty for every primitive already. The strategy is
therefore a small interface of its own in `fhir-schema` — the entries at a node,
whether a bound admits one, and the cursor beneath it — and only the nesting bound
rides on the descent. Decision 68's "no interface change is needed" stays true of
`utilities`' `CanonicalStructure`, which keeps serving the merge untouched; it is
not true of what the traversal is written against.

And "(type, remaining depth)" is the wrong memoisation key. `SchemaBuilder` counted
recurrences per type identity along the path, with a reference bounded at zero,
which is not a scalar depth: two paths reaching the same type with different
path-count maps yield different subtrees. The correction is not a better key. The
bounded cursor is not memoised at all — a dense schema is built once per transform
— and its state stays out of `DefinitionCanonicalStructure`'s shared memo.

_Consequence for the specification_: FR-009, FR-010 and FR-044 carry a staging
note placing their delivery in M6; FR-017's dense clause and the dense row of
`data-model.md`'s guarantee table carry the same. SC-002's dense subset and
SC-010's dense arm are delivered in M6, and both rows say so. The milestone table
gains M6 and renumbers Completion to M7; the phase map gains Phase 17 and
renumbers Completion to Phase 18. `contracts/library-api.md`'s paragraph on the
options whose reach narrows gains the window in which they bound nothing at all.
Nothing in FR-011, FR-012, FR-057 or FR-058 changes: they were never about the
mode.

## 70. The transform is structured in and structured out, and JSON text is a layer over it

`io`'s public API is split in two. `ResourceTransformer` maps between datasets
and knows nothing of text: `toLayout` takes FHIR JSON already parsed into a
dataset and returns the layout, and `toJsonShape` takes the layout and returns
the dataset the JSON writer serialises. `FhirJsonReader` and `FhirJsonWriter`
apply it to JSON text, in files or in a `Dataset<String>`, and know nothing of
FHIR beyond the resource type they are told.

### Why

`PathlingContext.encode` takes a `Dataset<String>` or a column of strings, and
`decode` returns a `Dataset<String>`. Before this split `io` read only paths, so
T070 had no entry point to call, and the serialiser fused building the document
with writing it as text, so `NdjsonSink` (T082) could reach files only by
writing a column of strings. With the split, encode, decode and the sink are
each one call.

It also settles where M3 lands. A bundle is exploded into rows of JSON-shaped
entries (T068) and XML is parsed into JSON (T069), and both then meet the same
`toLayout` without either touching it. Anything that already holds FHIR JSON as
structures, such as a table of raw resources or `from_json` over a stream, is an
input with no text round trip.

And it lets the transform be tested on datasets built with an explicit schema,
including schemas inference never produces, rather than only on what a file of
JSON happens to infer.

### What each layer may know

The transformer holds everything the definitions decide: the traversal, the
converter table, the strictness check and its findings, and `EmptyPruning`,
which is a column expression over the definitions' shape. `io.egress` is folded
into `io.transform`, because the two directions share the definitions and the
converters and are tested as inverses; one class with two directions says so,
and two classes named for their direction do not.

The reader holds the JSON read and its `FAILFAST` mode, because what to do with
text that is not JSON is a question about text. The writer holds
`ignoreNullFields`, the same option on both of its outputs: to `to_json` for a
`Dataset<String>`, and to the JSON writer for files, which then write the
shaped dataset directly with no column of strings between. Omitting a null field
is serialisation; making an empty structure null is not, because the JSON writer
cannot tell an empty structure from a present one.

`ResourceTransformer.source()` and `read()` are removed. A caller who wants the
findings before storing reads the JSON and passes its schema to
`ResourceTransformer.findings`, which is unchanged.

### The input contract

`toLayout` accepts what Spark's JSON reader infers from FHIR JSON — every
element under its FHIR JSON name, structures as structures, repeating elements
as arrays — together with the lossless widenings of a primitive's JSON type that
a hand-built dataset would reasonably carry:

- `integer`, `unsignedInt`, `positiveInt` and `integer64` accept `ByteType`,
  `ShortType`, `IntegerType` and `LongType`. Inference gives only the last.
- `decimal` accepts the same four integral types, beside `DoubleType` and
  `DecimalType` at any precision. An integral value is an exact decimal, and its
  text is the text the decimal is stored as.

`FloatType` is not accepted for `decimal`. A float cannot hold most decimal
fractions, so a float column has already lost the value before the transform
sees it, and accepting it would store the rounding silently. `DateType` and
`TimestampType` are not accepted for the temporal types, because a Spark date or
timestamp cannot hold a FHIR partial date or an offset, and "JSON-shaped" means
the JSON data model rather than any type a value could be converted from.

Acceptance is still a mismatch check. A type outside the set is reported as an
encoding mismatch and the column is stored as a typed null, exactly as before,
so the widening admits more conformant input and admits nothing that
contradicts the definitions.

### One resource type per input

The input to `toLayout`, and so to the reader, carries resources of the one type
it is told. This is documented and not enforced.

The alternative was for the reader to filter on the `resourceType` of each
document before inference. It was not taken for `io`: bulk export writes one
type per file, and the filter would cost a pass over the text on every read to
serve an input the API does not describe. What happens when the constraint is
broken is recorded here so that it is not rediscovered: inference unions every
type's fields into one schema, so the findings name every field of the other
types as undescribed content, and each row of another type is stored as a
resource of the named type, keeping its own `resourceType` string, with whatever
fields the two types share.

The public API is a different matter. Today's `encode` parses every document and
keeps those of the requested type, discarding the rest without a word
(`EncodeResourceMapPartitions.processResources`), so a mixed `Dataset<String>`
is an input it accepts and its callers may rely on. FR-043 and SC-008 preserve
that, so the filter belongs to T070: `PathlingContext.encode` selects the
documents of the requested type before handing them to the reader. The cost of
that pass is paid only on the path whose contract already implies it.

### The egress output is for serialising

`toJsonShape` returns a decimal as a double, because a double is what the JSON
writer emits as a bare number (decision 68). Its output is the intermediate the
writer serialises and is not a form to store: written to Parquet it would hold a
decimal at a double's precision. Its javadoc says so.

_Consequence for the specification_: T059 and T079 carry a note that this
decision relocated them, and T080's file moves to `io.transform`. A new task,
T080a, records the split in M1. T070, T081 and T082 are reworded to call the
reader and the writer, and T070 to keep `encode`'s selection of the requested
type. `plan.md`'s module layout loses `io/egress` and gains
`io/json`. Nothing in the functional requirements changes: FR-019's omission is
met by the same two mechanisms, divided differently between the layers.

## 71. Empty pruning leaves M1 and returns with the decimal serde

Neither direction of the transform removes what the output would otherwise write
as empty. `EmptyPruning` is deleted. Egress returns a stored structure that is
null as a null, and examines nothing else: the layout is assumed to carry no
structure whose every field is null, and no array holding a null or holding
nothing. (The addendum below corrects this: conformant input carries both, and
they pass through.) FR-019 is deferred with it, and both come back with the
decimal serde.

### Why

M1's review of the rescoped implementation measured what the pruning cost. To
decide whether a structure was empty, `EmptyPruning.structure` built the same
child columns twice — once in the `isNotNull` chain that answered the question
and once in the `struct` that was the answer — and `EmptyPruning.array` did the
same with the filtered array. Each level of nesting therefore doubled the
expression, and an array of structures quadrupled it. A single conformant
`Questionnaire` whose `item` nests eight deep exhausted a 4 GB heap instead of
round-tripping; at six levels the plan was 3.8 million characters and took 45
seconds. Measured here at twelve levels: the pruning dies with `Java heap space`
in 29 seconds, and without it the same document round-trips in 5. The R4 and
Synthea corpora are shallow, so 330 green tests said nothing about it.

The blow-up is fixable, and the fix is known. The emptiness test is recursive
and data-dependent — there is no static answer, because a structure is empty
only in the rows where everything beneath it happens to be null — but the
predicate does not have to be built out of the values it guards. Built instead
from the stored leaves, with `exists` over an array rather than `size` over a
built one, it is polynomial. Better still, ingest can carry the invariant
itself, as FR-011 already says of the schema: prune there, where the data is
being inspected anyway, and egress needs only `when(stored.isNotNull(), …)`.

Both are deferred rather than built, because pruning and the decimal share a
boundary. A decimal loses its lexical form because the document is parsed and
rendered by Spark's JSON reader and writer, which route a number through a
double (decision 68). An empty structure is written because that same writer
renders what it is given. A custom serde — reading and writing the document
ourselves, most likely as a UDF over the layout — decides both at once: nothing
parses a decimal into a double, and nothing writes an object we did not intend
to write. Building the pruning now as a column expression, and again inside the
serde later, is work M1 does not need to do. Whichever way the serde goes, the
ingest-side invariant above is the fallback and should not be rediscovered.

### The assumption this rests on

The input carries no element that requires pruning. Specifically: a JSON
document carries no empty object and no empty array, and no element whose only
content is undescribed or contradicts the definitions; and layout data from any
producer carries no structure whose every field is null, and no array holding a
null or holding nothing.

Measured against the corpora this milestone has, the assumption holds. **It
holds because of the corpora, not because of conformance**: they happen never to
give an element primitive metadata as its only content, and conformant R4 input
that does, such as the data-absent-reason pattern, produces a document that is
not conformant FHIR. The addendum below says what conformant input produces. With
the pruning removed, the specification examples (168 round trips over 25 resource
types), the Synthea types, the Parquet round trip and every other test pass
unchanged. Two tests changed, and both are the ones that constructed the
excluded input deliberately: `EgressOmissionTest`, which built the empty shapes
by hand, is deleted, and the array-shortening case in `PrunedSchemaGuaranteeTest`
now asserts the empty object that replaces it.

Where the assumption is violated the document that comes back is not conformant
FHIR: an element that stored nothing is written as `{}`, so an array of them
comes back as `[{}]`. An empty array in the source is omitted where it is alone
in the file, because it is inferred with a `NullType` element and takes the
absent path. Where another document in the file types the column, the empty
array is stored and written back as `[]`, and an empty object as `{}`, with no
finding. That input is not conformant, so it is outside the assumption, but
the reader passes it through silently; T134h records it with the rest of the
residue. The layout is also wrong for a reader that is not the
writer — from M2 the engine queries these columns directly, and a present but
all-null structure answers `exists()` with true. That is the price, and it is
why this is deferred rather than dropped. It is not a licence to write an empty
structure; it is a statement that M1 does not detect one.

### What remains

Egress still returns a null where the stored structure is null. That is not
pruning and does not examine the data: `struct(…)` in Spark is never null, so
reading the fields of a null structure and rebuilding them would make an absent
element present, and every absent element would be written as `{}`. One
`isNotNull` on the stored column per level answers it, which is why the
expression is now linear in the schema rather than exponential in its depth.

_Consequence for the specification_: FR-019 is deferred, with T073, T074, T075
and T080 withdrawn and `EgressOmissionTest` deleted. Decision 66's array
shortening no longer happens, and its addendum records what replaces it. T080a
stands, but decision 70's list of what the transformer knows no longer includes
`EmptyPruning`. A new task, T080b, pins the nesting depth that the pruning could
not survive, because no corpus in this repository reaches it. The follow-up is
T134h, which is raised with the decimal work rather than on its own. The
deferral is also marked everywhere the specification still promised the
omission: US2's second acceptance scenario, the two edge cases on an all-null
structure and a null-only array, rules 2 and 3 of the data model's round-trip
rules, and the Assumptions section. The three exception lists — FR-016, the data
model's and the storage-layout contract's — named the array shortening this
decision ended, and now say what happens instead. The addendum below restates
the assumption, carries it into FR-019, and adds T080c.

### Addendum to 71 — the assumption is corpus-true, and conformant input empties structures

Round 4 of M1's review found that conformant R4 input violates the assumption
as stated, and that the transform creates the emptiness rather than passing it
on. `{"name":[{"family":"Keep"},{"_family":{"extension":[…]}}]}` comes back as
`{"name":[{"family":"Keep"},{}]}`, because the layout is projected onto the
definitions and M1 does not store a primitive's id and extensions. Nothing in
the input was empty. The measurements behind this addendum are in
`null-and-empty-handling.md`.

**The emptiness is kept, not pruned.** A structure whose only content was
primitive metadata is an element that exists. FHIRPath counts it: fhirpath.js
answers 3 for `name.count()` on that document. The released encoder counts it
too, because it stores the item as a structure that only its `_fid` keeps
non-null. The engine drops a null from an array of structures as it traverses
one, so pruning the item — dropping it or nulling it in place, which read the
same — gives 2, and shifts every later index. So pruning here would depart from
both the released encoder and the specification, and M1's criterion is that the
answer on the new layout equals the answer on the released encoder until M5
changes both on purpose.

That criterion first held only where something else read with the structure kept
its element's column: alone, a metadata-only structure had no column and was
omitted. Decision 72 removes that condition. The criterion now holds wherever the
primitive is singular; where it repeats, the released encoder drops the
structure and the layout keeps it, and decision 72 records why the layout is
right to.

The rule that follows is to prune a structure according to why it is empty,
never according to where it sits. One emptied by the carve-out exists and stays.
One emptied by non-conformant content is not an element, and pruning it is
right, but it is outside M1, whose requirement is conformant input.

**What conformant input produces.** Where every document in a file conforms (a
file here, and below, is whatever is read in one call: a file, a directory or a
dataset of strings), the layout carries exactly two kinds of emptiness, and both
are kept on purpose until M5 stores primitive metadata:

1. A structure whose only content was a primitive's id and extensions. It keeps
   its place and is written as `{}`, whatever other conformant documents are
   read with it (decision 72). A complex element's own `id`, `extension` and
   `modifierExtension` are stored content, so any of them keeps a structure from
   being empty; only primitive metadata can leave one with nothing.
2. A repeating primitive's positional null. The layout keeps it, as the released
   encoder does, because FHIR aligns it with the `_x` array. Until M5 writes that
   array it is written bare, so `"given":["Ann",null,"Bee"]` and `"given":[null]`
   can appear.

Neither output is conformant FHIR. Both are FR-016 item 1's loss, reported at
read time as FR-017 requires, and both disappear in M5, when the metadata is
written beside them.

**What is residue.** A structure emptied by non-conformant content is written as
`{}` if anything else in the file keeps its column: undescribed or contradicting
content (FR-016 item 5), and a value re-typed by a sibling (item 6). Item 6 is a
property of the file, so it reaches a document that is conformant on its own —
`{"photo":[{"contentType":"image/png"},{"size":10}]}` comes back with `{}` for
its second photo when another document in the file carries `"size":1.5`. That
is why conformance is stated per file. This residue, and layout data written by
another producer, wait for the custom JSON serde (T134h).

**The M2 hazard narrows.** A present but all-null structure answering `exists()`
true is correct where the structure held primitive metadata, because the element
exists. It is wrong only where non-conformant content emptied it, and T134h is
narrowed to that.

**Why not prune only the residue now.** Ingest pruning that counts `_x` as
presence would store the same thing for conformant input, and prune only the
residue. It costs about eighty lines and a revision of decisions 66 and 71, for
input M1 does not promise to handle and the serde is planned to handle. It is
worth its cost before M4 only if the serde will not land before the public API
switches.

_Consequence for the specification_: FR-019 carries this assumption in full, and
says it is true of the corpora rather than of conformant input. FR-016's items
1, 5 and 6, the data model's exception list and the storage-layout contract say
what is written where content was an element's only content. The Assumptions
section carries the deferral. T134h is narrowed. T080c pins the two conformant
cases and the item 6 case, because no conformance suite carries any of these
shapes and a later pruning would otherwise pass unnoticed.

## 72. A primitive carried only as its metadata is stored as a typed null

Where the source carries a primitive only as its metadata group — `_family` with
no `family` — and the group has the outer shape FHIR gives it, the layout stores
the primitive as a null of the type the definitions give it. The structure
holding it therefore has a stored field and is kept, whatever other conformant
documents are read with it, and is written as `{}`. A group that another
document re-types no longer has that shape, and keeps nothing (see "Malformed
metadata groups"). Before this, such a primitive had no column, and a structure
holding nothing else was omitted wherever nothing else read with it gave the
element a column.

### Why

Round 6 of M1's review showed that the omission was a choice, not a
constraint. Decision 71's addendum, as round 5 amended it, said that keeping the
structure "would need a column the file gives no type to". The file gives
`family` no type, but the definitions do, and the transform already builds a
null of the declared type for an element whose observed shape contradicts them.
The same null serves here, and the change is one branch in the field planning of
`ResourceTransformer`.

The omission cost three things, which this decision restores:

- **Parity with the released encoder, for a singular primitive.**
  `FhirEncoders.forR4()`, run in round 6 on the same inputs, stores the lone
  `name` holding only `_family`, `contact.name` holding `_family`, and
  `Encounter.period` holding only `_start`: `size(name)` is 1 and `period is not
null` is true. The layout omitted all three, so `name.count()` would have
  answered 0 against 1. Decision 71's addendum makes that parity M1's criterion.
- **The addendum's principle**, to prune a structure by why it is empty and never
  by where it sits. Whether the structure survived depended on its neighbours.
- **An honest round trip over the corpus.** The omission was not only
  contrived. `ActivityDefinition/referralPrimaryCareMentalHealth` in the
  specification's examples carries a `timingTiming` whose only content is
  `_event`, and the round-trip harness removed emptied containers from the
  source side — the cascade decision 68 recorded — so the layout's loss of an
  element FHIR says exists went unseen. The cascade is removed, and
  `timingTiming` now comes back as `{}` on both sides. That instance is a
  repeating primitive, so it is a divergence from FHIR that the harness hid,
  not from the released encoder, which drops it too; see below.

### Where it departs from the released encoder

A repeating primitive carried only as `_x` — `{"name":[{"_given":[{…},{…}]}]}`,
or that `timingTiming` — is kept by the layout and dropped by the released
encoder. The released encoder reads through HAPI's JSON parser, which discards
an `_x` array with no `x` array beside it, so the element, and the structure
holding only it, never reach the encoder. Round 7 of the review measured it on
both inputs and on the corpus file itself: the layout answers `size(name)` 1 and
`timingTiming is not null` true, the released encoder no `name` and false.

The layout keeps it. FHIR says the element exists, fhirpath.js counts it, and M5
stores the `_x` array, after which the layout would keep the element whatever
this decision said. Parity with the released encoder is M1's criterion because
the encoder usually implements FHIR; it is not a reason to copy a parser's loss,
and restricting the change to singular primitives would restore parity only to
undo it at M5. The divergence is recorded on T101, the first M2 task whose
answers meet it, so a parity test over both layouts expects it rather than
discovering it, and `DeferredPruningTest` pins the layout's side.

For a repeating primitive the stored value is a null array, not an array of
positional nulls, so `_given` with two entries leaves `given` null. T061 is
amended to decide how the value array aligns with the group it writes.

### Malformed metadata groups

The branch fires only on a group in the outer shape FHIR gives it: an object
beside a singular primitive, an array of objects beside a repeating one. What
the group holds is not checked — `{"bogus":1}` and `{"id":5}` pass, and are
reported as metadata and keep their structure, so the report still agrees with
what is stored — because M5, which writes the group, has to descend into it and
is where its content is checked (T061). `"_family":"x"`,
`"_family":[{…}]`, `"_family":null`, `"_given":{…}`, `"_given":[[…]]` and
`"_given":[null]` are non-conformant, and alone they keep nothing, like the rest
of such content. Round 7 found that the first cut fired on any group, which
would have kept `name` as `{}` on content that is not FHIR.

Such a group is reported as a shape mismatch, not as primitive metadata. Round 8
found that it was reported as the metadata that is merely not yet stored, which
under this decision implies the structure is kept, when it is not. The check and
the branch share one predicate, `StrictnessCheck.isConformingMetadataGroup`, so
what is reported as metadata is exactly what keeps a structure.

The group's type is inferred for the whole input, so one malformed group
re-types it for every document read with it. `{"name":[{"_family":{…}}]}` is
conformant, but beside `{"name":[{"_family":"x"}]}` its group is read as a
string, and its `name` is lost with the malformed one. That is FR-016 item 6, a
conformant value lost because another document re-typed its column, with the
per-input condition of item 5: a re-typed element keeps its own column as a
typed null, so its structure survives as `{}`, but a re-typed group is not the
element's column, so the structure it alone kept is written as `{}` only where
something else read with it keeps the structure's column, and is otherwise
omitted. It is reported as the shape mismatch that caused it. The released
encoder, which parses each document alone, keeps the first document's `name`;
parity is not owed for an input that is not conformant.
`ResourceTransformerTest` and `StrictnessTest` pin the omission, the diagnosis
and the cross-document case, both where the structure is omitted and where
something else keeps it as `{}`, for a singular and a repeating primitive.

### What it does not change

The stored value is a null, so the metadata itself is still lost and still
reported, under FR-017's carve-out, until M5. The output is `{}` where FHIR
would carry `"_family":{…}`, which is FR-016 item 1's loss and not conformant
FHIR, exactly as it already was where a neighbour kept the column. M5 writes
the metadata group beside the null, which is what FHIR's JSON means by a
primitive with no value, so this column is the one M5 needs rather than
scaffolding it has to remove.

Content the definitions do not describe, or contradict, keeps the per-input
condition: where it was an element's only content, the element is kept as `{}`
only if something else read with it keeps its column (FR-016 item 5). That is
residue, outside what M1 promises, and T134h carries it.

FR-011 is amended rather than broken. A structure appears only where some
descendant leaf is populated, and a primitive whose id or extensions the source
carried is populated: FHIR says the element exists. The field-less structure
FR-011 exists to prevent still never arises, because the structure holds the
typed null.

_Consequence for the specification_: FR-011 says what counts as populated.
FR-016 item 1, FR-019, the edge case, the Assumptions bullet, the data model and
the storage-layout contract drop the per-input condition for primitive metadata
that round 5 added, and say where the released encoder agrees. A malformed
metadata group is reported as a shape mismatch. T101 carries the
repeating-primitive divergence instead of the one round 5 recorded. T061 carries
the alignment question. T080d records the change, T080c's cases now assert the
structure is kept, including where only a repeating primitive's `_x` held it,
and T076 and T078c say the cascade is gone.

## 73. M2 ports the engine progressively and ends with the `fhirpath` suites on the new layout

M2's objective is that the FHIRPath engine supports the new layout while keeping
its support for the previous one. It gets there by porting one feature at a time
behind the normalisation decision 55 places in the traversal expression, and it
ends with the `fhirpath` module's own suites running on the new layout **by
default**, and green. The public API still switches in M4, not earlier.

The order is fixed:

1. **T038m first.** The approach depends on whether the traversal expression can
   normalise the previous layout, above all the `_fid` extension-map lookup
   inside a `transform` lambda and the self-recursive extension type. If it
   cannot, the fallback is dispatch in the collection classes (decision 47), and
   the rest of M2 is replanned against that before any feature is ported.
   _Outcome, decision 74_: the gate failed on its first question, and the
   binary form it also tested is taken instead of the fallback.
2. **Coverage, then absent elements.** T020–T027 and T049a, then the
   absent-element block. Tolerance of an absent field comes first because every
   later step reaches the data through it.
3. **The port**, in this order: decimals, quantity canonicalisation, Coding by
   name, inline extensions (removing `extensionMapColumn`), reference keys. Each
   step adds its normalisation branch to the traversal expression. The existing
   suite stays green on the previous layout, which now reads through the
   branch, and a small set of new-layout evaluation tests shows the ported
   feature works there too.
4. **The switch of the `fhirpath` suites.** A full run on the new layout with
   the failures sorted by cause (T100h), then T100 and T100g, which move here
   from M4.

### Why progressive, and not everything at once

Not mainly to avoid a red build: nothing on `issue/2367` reaches `main` until
the programme merges. The reason is diagnosis. Replacing the fixtures, the schema
and the engine together turns every failure into three possible causes: a
fixture, an expected value, or the engine. Normalising the previous layout at the
traversal point runs the whole existing suite over each ported feature as it
lands, so every step is small enough to bisect and the regression check comes
for free. The branches are not throwaway, either: they are how the previous
layout stays readable until T100e.

The approach has one known weakness, and the plan is built around it. The
previous layout is dense and bounded, so emulating the new layout on it never
produces what only real new-layout data produces: columns missing because the
schema is pruned, one complex type with different shapes at different paths,
decimals whose scale is set by their text, and extensions on primitive elements.
"Green on the previous layout" therefore proves the engine on the emulated shape
only. Two things close the gap. The new-layout evaluation tests added at each
step are aimed at exactly those four cases. And the new-layout arm of the
fixtures (T034–T036, T037a) is built early, as an opt-in run that does not gate
the build, so the number of failures left before the switch is always known.

### What moves

- **The switch of the `fhirpath` suites moves from M4 to M2.** T100 and T100g
  move whole. T100 already covers only the `fhirpath` module's suites. The
  `library-api` conversions (T100d) and the Python and R runs (T100b) depend on
  the public API writing the new layout, and stay in M4.
- **Phase 10 moves from M2 to M4.** Divergent files read as one dataset and
  Delta widening on upsert are IO behaviour, not engine work, and they are the
  only part of M2 a user could observe. M2 was expected to join the milestones
  that change nothing a user can see, apart from the two fixes noted below.
  Phase 10 keeps its number.
- **Variadic reconciliation stays in M2 until the measurement says otherwise.**
  It was proposed for M5. But the pruned schema gives one complex type different
  shapes at different paths as soon as the suites switch, so whatever the switch
  needs has to land in M2 or be excluded with approval. T100h counts the
  failures that come from it. What the switch does not need, T104b being the
  likely case since it pins a defect already on `main`, may then move to M5. That
  choice is made at T100h and not before.
- **The previous-layout arm of the fixtures** stays available as an opt-in run
  after the switch. Until M4 the `library-api`, Python and R suites exercise the
  previous layout through `PathlingContext`, which still writes it. From M4 a CI
  job runs the `fhirpath` suites on the previous layout (T100i), so the
  normalisation stays covered until T100e removes it.

### The rule on existing tests

Existing tests and conformance exclusions stay unchanged throughout M2. Any
change to one needs the programme owner's approval, per test. Three are known:

- **T110 closes #2625**, so the two `FhirViewExtraTest` exclusions start
  reporting that an excluded test passed. Removing them in M2 is **approved**.
- **T111 casts a view column to its declared FHIR type on output.** On the
  previous layout this should change no output type: a declared `decimal` is
  already `DECIMAL(32,6)`, which is what `FhirPathType.DECIMAL` maps to. Any
  existing test whose expected output type does change is listed for approval.
- **Decimals on the previous layout are normalised too**, so the whole existing
  suite exercises the new decimal path. The query-time type does not change on
  either layout (FR-035). The value can change in one respect, the scale. The
  previous layout keeps the source scale in `_scale`, while the new layout
  stores the form a double round trip gives. The normalisation carries `_scale`
  into the text it produces, so no existing test changes during the port. An
  existing test that renders a decimal as text, `1.50` against `1.5`, may
  change at the switch, when its fixture is written in the new layout, and is
  listed for approval then.

Whatever else T100h finds is listed the same way.

That expectation did not hold. The previous layout reaches the engine through
the new layout's branch from M2, and until M4 that is the layout
`PathlingContext` writes, so the port changes what the public API returns on
it. Beyond the two fixes, the owner approved each of these:

- an `instant` is text rather than a timestamp, as a column type and as a value
  (decision 81);
- quantity comparison, and `eq` and `gt` search, differ for a value with more
  than six fractional digits, and a quantity outside UCUM no longer matches a
  UCUM search (decision 77);
- a FHIRPath or search column applied as a filter after a `select` that dropped
  the columns it reads finds no rows, where Spark used to add them back
  (decision 75's known limit);
- a FHIRPath or search column used directly in a join condition now fails
  with `INTERNAL_ERROR`, including where it used to work. Joining first and
  then filtering still works, and view joins on keys are unaffected (decision
  75's join-condition limit, `evidence/join-condition-limit.md`). _Resolved in
  M4 by T100k_: such a column works in a join condition again, reading the
  column from whichever side has it, failing with `AMBIGUOUS_REFERENCE` where
  both do, and answering the fallback where neither does, where the base
  failed with `UNRESOLVED_COLUMN`.

### What else it corrects

T020–T022, T088 and T098 assumed a `resolve()` that joins to the target
resource. The engine's `resolve()` returns type information only, for `is` and
`ofType` (#2522), and joins go through `getResourceKey()` and
`getReferenceKey()`. The engine already builds the resource key from the plain
`id` element, and only the encoder reads the stored versioned id. So those tasks
are rewritten against the functions that exist, and T098 is reduced to confirming
that no stored versioned key is read and testing it on the new layout.
`spec.md`'s US3 acceptance scenario 4 carried the same assumption and is
restated against the key functions.

_Amends_ decisions 47, 51, 52 and 55 as to where the switch of the test estate
happens, and supersedes the placement of Phase 10 in M2.

## 74. The previous layout's extension map is a second child of the traversal expression, named as a column

T038m failed on its first question (`evidence/t038m-normalisation-gate.md`).
Decision 55 rested on the root extension map being a field on the resource
struct, so that the expression could walk its own child down to the resource
root and read the map beside it. The engine has no resource struct. Both
resolvers build the resource as `ResourceRepresentation.alwaysPresent()`, whose
value is `lit(true)`, and every resource field is a top-level column. The walk
from `name.extension` ends at the `name` column, from inside a lambda at the
lambda variable, and at the root at the literal. The expression cannot name
`_extension` from inside its replacement either: `CheckAnalysis` rejects an
unresolved reference there, and a resolved one needs an expression id the
expression cannot see.

The gate's second question passed, and it passed without the retained handle it
was written around. The spike supplied the map as a **second child**, and the
value it supplied was the engine's existing `extensionMapColumn`, which is no
more than an unqualified reference to the top-level `_extension` column. As a
child the reference is resolved by the analyzer like any other column,
including inside a `transform` lambda, where it binds to the outer row. The
binary form ran in all twelve engine-produced scenarios and gave the same rows
as the unmodified engine, and the optimiser reduced it to
`_extension#104[x._fid]`.

So decision 47's fallback is not taken, and decision 55 stands with three
amendments.

- **The extension branch is binary at every site, not only inside lambdas.**
  Its second child is `col("_extension")`, supplied by the engine at the
  traversal site. The other branches stay unary. At the resource root the
  branch also reads the resource's own `_fid`, which is a top-level column in
  the same way.
- **The map is named, not carried.** T094 no longer serves the extension map,
  and T094a removes `extensionMapColumn` outright rather than deriving the map
  from a handle. Decision 48's single expression survives; its derivation does
  not.
- **The strong same-`dataType` rule does not hold for the extension struct.**
  Per-level normalisation is sufficient (question 3), but only because `_fid`
  survives into each level's output, so that the next step can look up the
  nested extensions. A normalised `extension` element therefore keeps the
  previous layout's `Extension` type. The rule holds for every leaf reached by
  further traversal, because each step normalises again. T108 and FR-054 are
  unaffected: they compare new-layout datasets only.

### What this rests on, and what is still unproven

- **A missing column.** The new layout has no `_extension` column, and a plain
  `col("_extension")` fails with `UNRESOLVED_COLUMN` before the expression is
  consulted (the gate's new-layout control).
  `UnresolvedFallbackIfMissingField` tolerates a missing struct field, not a
  missing top-level column. The reference therefore needs a tolerant form that
  resolves to a null map when the column is absent. It must be built on T009a's
  terms, and it becomes the first item of T038a, before anything is built on it.
- **Plan shapes.** The spike put the binary node only under `Project`. `Filter`
  and `Aggregate`, where the two children may resolve at different times inside
  a lambda, are added to T038a.
- **An unqualified name.** Where two resources share a plan, `_extension` could
  be ambiguous. The tolerant reference then fails with `AMBIGUOUS_REFERENCE`, as
  the engine's plain unqualified reference does, rather than taking the
  ambiguity for an absence (M2 review, finding 4).

### The option not taken

Making the resource root a struct would restore the unary form. It rests on one
hand-built control, and it reverses the flat top-level-column design every
resolver uses, so it is not pursued.

_Amends_ decisions 48, 55 and 73 as to how the extension map reaches the
traversal expression, and records the outcome of T038m.

## 75. The compiled expression stays schema-agnostic, and a missing table column is tolerated by a catch

Decision 74 has two parts. Its second part stood: a binary form survives the
analyzer in every kind of plan. Its first part did not survive the T038a spike
(`evidence/t038a-root-column-spike.md`). There is no construction on T009a's
terms that tolerates a missing **table-level** column in every kind of plan.

A struct field is different. `ResolveOrNull` can inspect the resolved parent's
type and choose between the field and a null. At the resource root there is no
parent to inspect: the resource is `lit(true)`, and every element is a table
column. A plain `col("xxx")` gives nothing to catch when the column is missing.
Neither `coalesce` nor a `RuntimeReplaceable` helps, because both need their
child resolved before they act (checked on Spark 4.0.1: both report
`UNRESOLVED_COLUMN`). The expansion of a star or a regex does tolerate absence,
but Spark refuses it in a grouping key, a sort key and a join condition, even
when the column exists.

This is not specific to extensions. On a pruned new-layout table, any
top-level element can be absent.

### The principle

**The compiled FHIRPath expression stays schema-agnostic.** Downstream code
depends on it: `fhirPathToColumn`, `searchToColumn` and the evaluators all build
columns with no dataset in hand. The engine does not consult a dataset's schema
when compiling a column unless that proves necessary. So the option to choose
from the schema at construction time is not taken.

### The mechanism, for now

A missing table column is tolerated by the `mapChildren` catch. This is the
pattern `UnresolvedFallbackIfMissingField` already uses for struct fields. The
column is referenced through a node that throws during resolution when the name
is missing: in the spike, `GetViewColumnByNameAndOrdinal`, whose
`INCOMPATIBLE_VIEW_SCHEMA_CHANGE` is caught and replaced with a typed null. The
spike showed it works in a select, a filter, a grouping key, an aggregate value,
a sort, and a generator. It is the most opaque of the options, which is what the
schema-agnostic design needs.

It applies at the resource root, to **every** top-level element, and it is
emitted from `ResourceRepresentation` just as T110 emits `ResolveOrNull` from
`DefaultRepresentation`.

### Extensions, under this mechanism

Extension traversal is one expression over the parent, with no second input
and no flag for the legacy layout:

- if the parent has an `extension` field, which is the new layout, it resolves
  to that field;
- otherwise it resolves to `_extension[parent._fid]`, where `_extension` is
  always the table column.

At the root, `extension` and `_fid` are table columns, reached through the
catch. If legacy data lacks `_extension`, because it was encoded with
extensions disabled, extension expressions fail as they do today. The precise
construction is settled by T038a and T038e within these constraints.

The strong same-`dataType` rule keeps decision 74's one exception. The previous
layout's extension struct keeps `_fid`.

### Known limits, accepted for now

- **Join condition. Resolved in M4 by T100k, with option C**: the reference
  first resolves its name as a plain attribute, and accepts the result only
  where it is an attribute of the input; otherwise it goes on to the view
  column, and takes the single-child assertion the view column then raises in a
  join for absence, since the plain attribute would have resolved across both
  sides had either had the column. `ResolveOrNullTest` pins the assertion
  (`viewColumnInJoinConditionFailsTheSingleChildAssertion`), the join cases, a
  name that is also a literal function (`current_date`) and a lambda variable
  of the column's name; `JoinConditionTest` in `fhirpath` covers FHIRPath and
  search columns in a join condition on both layouts. The text below is the
  limit as it stood. The catch fails with `INTERNAL_ERROR` in a join
  condition, even when the column exists. The cause is Spark's, verified on
  4.0.2: a `Join` resolves its condition through
  `ColumnResolutionHelper.resolveExpressionByPlanChildren`, which resolves the
  `GetViewColumnByNameAndOrdinal` inside `UnresolvedColumnOrNull` through
  `getAttrCandidates`, and that asserts the plan has one child. The
  `AssertionError` escapes the `mapChildren` catch. The base's plain
  `UnresolvedAttribute` resolves across both sides instead. So from M2, on both
  layouts, a column from `fhirPathToColumn` or `searchToColumn` that reads a
  column fails when used directly in a join condition. The base failed only
  where both sides had the name, with `AMBIGUOUS_REFERENCE`, or neither did;
  where one side had it, it worked. So this is a regression and not, as
  recorded earlier, a change of error. Joining first and then filtering works. View joins on
  `getResourceKey()` and `getReferenceKey()` are unaffected, because their
  columns are compiled in each view's single-child projection and the join
  compares plain output columns (`ReferenceKeyJoinTest`, both layouts). The
  owner accepted it as a known issue on 2026-09-29, to be revisited, since the
  usage is rare. The way forward is the "When to revisit" list below. Its first
  item is option C in `evidence/join-condition-limit.md`, with B as its
  variant; both were probed and work. That file records the reproduction, the
  fallbacks if they prove unworkable, and the one option rejected. T100k tracks
  it. Decision 73's list of visible changes records it.
- **Ambiguous name.** Ambiguity raises the same error as absence, and the
  catch tells them apart by the attributes the error reports as matched, which
  are none for an absent name. Where more than one matched, the catch resolves
  each match. Where they are one attribute, as where a column is selected or
  grouped by twice, the reference resolves to it. Where they differ, the catch
  raises `AMBIGUOUS_REFERENCE` itself. Either way it behaves as a plain
  reference does, after a self-join (`SelfJoinAmbiguityTest`, both layouts) and
  beneath a projection that repeats a name (`ResolveOrNullTest`). It does not
  defer to a plain reference, because the analyzer resolves a filter's
  condition against the input of the projection beneath it, where the name can
  be unique, and the filter would then silently read one of the two columns.
  The error names the columns without their qualifiers, which the caught error
  does not report.
- **Fragility.** It depends on analyzer internals: that a node throws where it
  does, and that rules reach it through `mapChildren`. T038d and the
  plan-shape tests in T038a are what show a Spark upgrade has changed that.
- **A column dropped by a projection beneath the operator.** Found by the
  toolkit tests. A plain reference to such a column is repaired by
  `ResolveMissingReferences`, which adds it back to the projection. The
  tolerant reference is resolved first against the operator's child, where the
  name is missing, so the catch returns the fallback before that rule runs. The
  answer is silently wrong, not an error. It reaches root extension traversal
  too, because that goes through the same reference. `ResolveOrNullTest` pins
  it. The engine's present call sites apply columns to the table itself. T110
  emits the reference at every root element, so it must check whether any
  engine call site hits this case.
- **The server's `_filter` search.** T110's check found one call site that
  hits the dropped-column case. `applyFhirPathFilters` in
  `server/.../search/SearchExecutor.java` selects `id` before it filters with
  a FHIRPath column. Under the tolerant root reference, every element beneath
  that selection is absent, so `_filter` would silently return no rows once
  the server adopts this library. It is dealt with at M4, when the public API
  is ported, by filtering before selecting. No engine site in `fhirpath` or
  `library-api` hits the case.
- **A column applied to a projected dataset.** `fhirPathToColumn` and
  `searchToColumn`, and their Python and R equivalents, hand the column to the
  caller. A caller who applies it to a dataset that has already dropped the
  columns it reads now gets a null, where Spark used to add the column back.

### The construction, as confirmed by the owner (2026-09-25)

The toolkit that T038a–e and T038j–l built was confirmed as follows:

- **The root has its own entry point.** `traverseRootExtension()` is separate
  from `traverseExtension(parent)`. At the root there is no parent expression.
  The root entry point reaches `extension`, `_fid` and `_extension` through the
  tolerant table-column reference and decides from the resolved `_fid`.
- **Three cases, not two.** A parent with an `extension` field resolves to that
  field. A parent with `_fid` resolves to `_extension[_fid]`. A parent with
  neither resolves to a null of FR-055's bottom type for a repeating complex
  element, and it does not reach for `_extension`. FR-054 needs the third case,
  because on a pruned new-layout table an element that carries no extensions
  has neither field, and that table has no `_extension` column.
- **The dropped-column limit** above is accepted, and T110 checks the engine's
  call sites against it.
- **`MergeCast` selects the operand it projects by position.** It takes the
  full ordered operand list, the position of the operand to project, and the
  canonical structure. It does not take the operand as a separate argument
  beside the list, which is how T038l's text puts it. With a separate argument,
  the projected operand would be a second copy of a list member, analysed on
  its own. Selecting by position means the projected value is always the one
  the target type was computed from. A caller unifying N operands emits one
  node per position, each over the same list. T113a does that in
  `CombiningLogic`.

### When to revisit

Revisit once there is more evidence on whether a schema-agnostic design can
hold. The fallbacks, in order:

1. understand and fix the join and ambiguity failures;
2. a custom analyzer rule, which needs `SparkSessionExtensions`;
3. building a struct from the root columns, so that the root becomes a parent
   like any other.
4. an explicit layout flag in the engine, considered for decision 79 and not
   taken. It becomes worth it if layout-specific branches appear that cannot be
   decided from the type, or once T045 detects the layout in M4.

_Amends_ decision 74, withdrawing its tolerant reference and its second child.
It records the principle that compiled expressions are schema-agnostic, and it
extends tolerance of absence to the resource root.

## 76. An undescribed element yields empty, and a declared decimal stays a string on output

Both are owner decisions (2026-09-25), prompted by writing T101–T107 test-first.

**FR-025 is amended to match the engine.** FR-025 required traversal to an
element the definitions do not describe to raise an error. Since `551c2a3050`
(June 2025), the engine deliberately returns an empty collection, and
`SystemDslTest` asserts it ("traversal to undefined property returns {}"). The
requirement now matches that behaviour. T102 tests it over a pruned schema, and
no existing test changes.

**T111 does not cast a declared `decimal`.** Decision 73 expected the T111 cast
to change no output type on the previous layout, with `decimal` mapping to
`DECIMAL(32,6)`. That was wrong. `DecimalCollection.toExternalValue` renders a
decimal as its literal text, so a view column declared `"type": "decimal"` is
output as a string today, while `getSqlType()` reports `DECIMAL(32,6)`. Casting
it would change existing outputs, the SQL-on-FHIR fixtures `fn_boundary` and
`fhirpath_numbers` among them. So `decimal` is exempt from the cast and stays a
string. Every other declared type is cast. The disagreement between `getValue()`
and `getSqlType()` stays for decimal.

_Amends_ FR-025 and decision 73's expectation for T111.

_Amended (owner, 2026-11-05): the reported SQL type now matches the output, String for a declared decimal and Binary for base64Binary, adopting main's #2625 rule when 10.0.0 was merged into the line._ The decimal is still output as its literal text, so no output changes. `getSqlType()` now reports `StringType` for it, so the disagreement that this decision left in place is gone, and `decimal` is no longer exempt from the cast on output: the cast to a string leaves a present value as it is and types an absent one.

## 77. Quantity canonicalisation is computed from the stored value, and search follows the specification on UCUM

Owner decisions (2026-09-27), prompted by port step 2 (T087, T096, T099).

**Computed from the stored value, on both layouts.** No stored canonical form is
read any more. On the previous layout the stored value keeps only six fractional
digits, while the encoder computed its canonical form from the full source value.
So a value with more digits can compare differently on previous-layout data:
`0.0000002 kg = 0.2 'mg'` was true and is now false there, and true on the new
layout. This is accepted as a known divergence until T100e. It keeps one code
path and normalises the previous layout completely.

**Search canonicalises only a UCUM quantity.** Quantity search compares
canonical forms only where the stored quantity's system is UCUM, as the FHIR
search specification says. Otherwise it matches exactly. The released encoder
computed a canonical form whatever the system, so on data it wrote, `80 kg` with
system `http://other.org` matched `gt70|http://unitsofmeasure.org|kg`. It no
longer does. The `ElementMatcherTest` case that pins `false` for it is unchanged:
its hand-built quantity has no canonical form, so it only ever tested exact
matching.

_Amended (owner, 2026-11-12, decision 153):_ a stored value's canonical form is now computed from its
`DECIMAL(38,6)` value, not from every digit of its text, so `0.0000002 kg = 0.2 'mg'` is false on the
new layout too: the stored quantity is 0 kg. The previous layout's divergence is gone with it.

**FHIRPath comparison is fixed after the switch.** FHIRPath quantity comparison
still canonicalises from the code whatever the system, so for a UCUM code under
another system it disagrees with search. T096b, in M5, makes comparison follow
the specification too.

## 78. A previous-layout structure may keep `_fid`, and nothing else may differ

Owner decision (2026-09-27), prompted by port step 2.

The previous layout gives every complex element a `_fid`, which keys its
extensions in the table-level `_extension` map. Extension traversal needs it on
that layout (decision 75). Decision 74 made the extension structure an
exception to the same-`dataType` rule, and step 2's normalised quantity needed
the same exception. Coding, HumanName, Period and every other structure carry
`_fid` too, so a named exception per type would recur at every port step.

The rule is therefore stated generally:

- a previous-layout structure may keep `_fid` in addition to the new layout's
  fields;
- every leaf reached through it has the new layout's type;
- nothing else may differ.

Code that treats a whole structure as a value, such as union across layouts,
reconciles through `MergeCast`, as it must for pruned shapes anyway. T100e
removes `_fid` with the previous layout.

_Amends_ decisions 74 and 75, which named the extension structure as the one
exception.

## 79. On the new layout, extension traversal ignores `_fid` where there is no `_extension`

Owner decision (2026-09-28), prompted by port step 4.

The engine builds its System values, meaning literals and terminology results,
in the FHIR-shaped structures the previous layout used, and these carry a
`_fid` that is always null. So does the engine's quantity structure after a
union rebuilds stored quantities into it. Extension traversal chooses its
branch from the type, and it read a `_fid` field as the previous layout. So on
a new-layout table it referenced the `_extension` column, which is not there,
and the query failed.

The engine's structures are not changed now. Changing them risks regressions
where literals meet FHIR values, so it waits until after the switch (T124k).
Instead, `_extension` is reached through the tolerant table-column reference,
at every extension lookup. Where the column is absent, a lookup by `_fid` finds
no extensions. On the previous layout nothing changes.

Consequences:

- `.extension` on a System value is empty on both layouts, as it should be,
  because System types have no extensions. `WithoutExtensionsDefinition`, the
  workaround step 4 added for `property()`, is removed.
- **Known limit until T113b.** A union, `combine` or `iif` of two stored
  quantities on the new layout returns no extensions, although the quantities
  have them. The rebuild into the engine's structure has already dropped
  `extension`. This was an error; it is now an empty answer. A test pins it as a
  known limit, and T113b changes that test when combining keeps FHIR structures.
- Previous-layout data encoded with extensions disabled has no `_extension`
  column. `.extension` on it is now empty rather than an error. This relaxes
  decision 75.
- The known limits of the tolerant reference (a join condition, a self-join, a
  column dropped by a projection beneath) now reach `_extension` too. The first
  two have since been resolved, the self-join by the M2 review fix and the join
  condition by T100k.

The rule for the combining functions, which T113b implements, follows the FHIR
binding. A combination of two FHIR operands keeps FHIR elements. Where a System
value takes part, the FHIR operand is implicitly converted to the System type,
which carries no `id` or `extension`. Terminology functions return System
values.

An explicit layout flag was considered and not taken: it reverses decision 75's
schema-agnostic principle, needs plumbing to every place that compiles an
expression, and gives the same answers as this tolerance for every present case.

_Amends_ decision 75.

_Superseded by ticket 05 (T124k, 2026-10-15)_: the tolerance this decision introduced is gone.
The engine builds no structure with a `_fid` any more, neither a System Coding nor a System
Quantity, and it no longer reads the previous layout's `_extension` map, so the tolerant
`_extension` and `_fid` references at extension lookup have nothing to tolerate and are removed.
`.extension` on a System value is still empty, because the value has no `extension` field. The
rule for the combining functions, and the addendum below, are unchanged.

### Addendum to 79 — a stored Coding combined with a System Coding keeps its extensions

Owner-confirmed (2026-09-28), prompted by T113b. This is a known deviation from
the rule above.

A stored Coding combined with a Coding the engine built, such as a literal or a
terminology result, is reconciled with it by name. It is not converted to the
System type, so it keeps its `extension`. The engine has no marker that tells a
stored Coding from one it built: both are plain structures of a Coding type.
Quantities do have one, because a stored quantity is decoded at traversal and
keeps the stored value beside the decoded one, so for quantities the rule holds.

Both layouts agree today. The previous layout reaches the stored Coding's
extensions through its `_fid`, and the new layout reads them inline.
`ExtensionTraversalTest.storedCodingCombinedWithALiteralKeepsItsExtensions`
pins the answer on both. Revisit it with T124k, when the engine's structures lose
`_fid`, since the previous layout's answer rests on it.

### Addendum to 79 — reconciliation applies canonical order only where shapes differ

Owner-confirmed (2026-09-28), prompted by T113a. `MergeCast` leaves operands
that already share one type as they are, rather than projecting them into a
canonically ordered copy of that type. There is nothing to reconcile, and a
structure the canonical order does not fully describe, such as one of the
previous layout with its `_fid` and scale companions, would otherwise be
reordered for no reason. FR-057 is amended to match. It was added as a
precaution, not because a reorder was measured.

## 80. The same-type rule covers what traversal reaches, and whole structures leave through the layout

Owner decision (2026-09-28), prompted by port step 5.

Previous-layout normalisation runs at the traversal step to a field. A structure
returned whole is not normalised: on the previous layout `Location.position`
keeps `DECIMAL(32,6)` values and their `*_scale` companions, and `Meta` keeps
`versionId_versioned`. Decision 78's "nothing else may differ" therefore covers
the fields a traversal reaches, not whole structures. Within one table there is
one layout, so whole structures of both layouts never meet in a query while
T049a is open.

Two consumers see whole structures, and neither needs anything before the
switch:

- **`evaluateFhirPath`** renders a complex result as JSON. It must return valid
  FHIR JSON, so from the switch it goes through the `io` module's layout-to-JSON
  transform, which adapts the structure recursively (T100j). Before the switch
  it reads the previous layout and renders as the released version does.
- **`fhirPathToColumn`** returns the stored structure as a Spark column. Its
  schema changes at the switch from the previous layout, a Pathling-specific
  schema, to the new layout, which is a published specification. That change
  is accepted as user-visible and is documented with the layout contract.
  Nothing changes before the switch, unless an existing test depends on the
  previous schema through this API.

**Every quantity type is decoded at traversal**, as Quantity is: Age, Count,
Distance, Duration, SimpleQuantity and MoneyQuantity too. The previous layout
stores each in the structure the engine computes with, so a whole value of any of
them keeps the released version's rendering and schema before the switch. One
difference from the released version remains, from decision 77: the scale and
canonical form are computed from the value as the traversal yields it. So a whole
quantity whose value has more than six fractional digits shows the stored
`value_scale` of six rather than the source's, and a `_value_canonicalized`
computed from the six digits kept, on the previous layout.

**A field of a decoded quantity is read from the stored quantity.** The decoded
structure has exactly the type of a stored previous-layout quantity, so the
traversal expression, which decides from the type alone, took it for stored data
and normalised it again at every step. Reading the field from the stored
quantity normalises it once. Search is given the stored quantity for the same
reason, so that it canonicalises the stored text (decision 77).
`evidence/m2-review-perf.md` has the measurements.

_Amends_ decision 78 by stating its scope.

## 81. An `instant` is text at query time, on both layouts

Owner decisions (2026-09-28), prompted by T100h. The first version of this
decision left the previous layout's `instant` a timestamp. The owner revised it
the same day, so that the engine sees one type.

The previous layout's encoder stores `instant` as a Spark timestamp, which keeps
the point in time but not the offset. The new layout stores it as text, in its
lexical form, like `dateTime`. The engine keeps the new layout's text rather than
decoding it to a timestamp.

**The previous layout's instant is normalised to text at read time**, by a branch
of the traversal expression chosen from the resolved schema, as decision 75 and
the decimal branch do (`InstantNormalisation`). A timestamp-typed field is
rendered as the point in time in UTC, in ISO 8601 form with a `Z` suffix. Its
fractional seconds are included only where they are not zero, without trailing
zeros:

- `2023-01-01T02:00:00Z`;
- `2023-01-01T02:00:00.123Z`.

The rendering does not depend on the session time zone. The original offset
cannot be recovered, so UTC is the only faithful form. The previous layout
stores no other FHIR type as a timestamp.

So the engine sees text instants on both layouts:

- **An untyped view column** is `StringType` on both layouts. Its value is the
  lexical form on the new layout and the UTC text on the previous one.
  `AnsiTypeHintingTest`'s instant row expects `StringType`, with each layout's
  value (owner-approved).
- **`issued.toString()` and a column declared `instant`** give the same two
  renderings. The difference between the layouts is accepted.
- **FHIRPath comparison** gives the same answers on both layouts.
- **An `ansi/type` of `TIMESTAMP WITHOUT TIME ZONE`** would drop the offset from
  the text and keep the wall time. So an instant is cast to a timestamp first,
  and that gives the point in time in the session time zone on both layouts.
  Text of any other type keeps the direct cast and its wall time, which existing
  tests pin.

This changes what the previous layout returns, which until now was a timestamp.
Until M4, the `library-api`, Python and R suites read the previous layout through
the engine, so the change reaches them. Before it was made, the `library-api`
suite was run and passed, and the Python and R tests were searched: none asserts
an instant's type or value.

_Amends_ decision 73's expectation that M2 changes nothing a user can see
beyond two fixes, since the change reaches the public API on the previous layout.
It records the query-time type of a primitive that decision 70 already stores as
text.

### Addendum to 81 — an instant constant is text too

Owner-approved (2026-10-07), prompted by the review of #2800. A view constant
declared `valueInstant` was still built as a timestamp literal, so the engine saw
two types for one FHIR type: text where an instant was traversed, and a timestamp
where it was a constant. A constant is now its lexical form, as given, with its
offset kept, which is how the new layout stores a traversed instant.

So an untyped view column over an instant constant is `StringType`, and its value
is the constant's text, such as `2023-01-01T12:00:00Z`. Until now it was
`TimestampType`, with the point in time rendered in the session time zone.
`AnsiTypeHintingTest`'s instant row in `fhirDefaultMappings` expects
`StringType`, with the lexical text (owner-approved). The change reaches the
public API on both layouts. The `fhirpath` and `library-api` suites were run and
passed, and the Python and R tests were searched: none uses an instant constant.

The coercion to a string in flat projections no longer formats an instant as a
timestamp, since the value is already text. No view sets that constraint today,
so it changes nothing a user can see.

## 82. A stored quantity is decoded where it is computed with, and a decimal at traversal

Owner decisions (2026-10-07), prompted by the review of #2800.

M2 first decoded a stored quantity at traversal, and kept its extensions with a
`DecodedRepresentation` subtype of the column representation. Any operation that
rebuilds the representation as a `DefaultRepresentation` loses such a subtype,
and with it the extensions. So no representation subtype is used for this, and
`DecodedRepresentation` and `ElementRepresentation` are removed.

**A stored quantity stays in the stored shape** after traversal, with its `id`,
`extension` and `_fid`, and is decoded to the engine's structure only where it
is computed with, by `Collection.toEngineForm()`. A quantity is stored when its
definition is present and is not `QuantityCollection.LITERAL_DEFINITION`. A
literal, or the result of a conversion or a numeric promotion, is a System
quantity, which never has extensions. So:

- Comparison and equality of stored quantities decode both operands through
  `StoredQuantityComparator`. _Since ticket 50 that class is gone: each stored
  operand is converted by `Collection.toEngineForm()` (`QuantityEncoding.fromStored`)
  and compared by `QuantityComparator`._
- Where a stored quantity meets a System quantity, on either side, the stored
  one is decoded first, and the result is a System quantity without extensions.
  This applies to unions too: `(value | 7 'g')` has no extensions.
- A union or `combine` of stored quantities reconciles them by name and keeps
  their extensions.

The cost is that a stored quantity is decoded once per operation that computes
with it, rather than once at traversal. It has not been measured; the
measurements in `m2-review-perf.md` are of the earlier design. T100o, in M4,
measures it beside T136 and reports it to the owner before anything changes.

**A decimal is decoded at traversal**, to `DECIMAL(32,6)`, on both layouts. The
decode is one safe cast, and a decimal's extensions live beside it in `_value`,
so nothing is lost by decoding it early. Keeping the lexical form of a decimal,
and of a quantity's value, is left to the custom JSON serde (T134h), which could
use the same test for a stored value. Query-time decimal precision is unchanged
(FR-035).

`StoredQuantityTest` pins this on both layouts, including a System quantity on
the left of a comparison.

**The YAML test harness compares a result in the engine's form**
(owner-approved). `DefaultYamlTestExecutor` passes the evaluated result through
`toEngineForm()` before comparing it with the expected value, which the harness
builds in the engine's structure. That is what it compared while a quantity was
decoded at traversal, and it leaves every result other than a stored quantity
unchanged. So the YAML suite checks a stored quantity's decoded value, not what
the stored shape keeps, such as its extensions; `StoredQuantityTest` covers that.

_Amends_ T096's decoding of a quantity at traversal, and supersedes the
`DecodedRepresentation` that T097 first recorded.

## 83. Bundles and XML reach the layout as JSON text, through HAPI, with the previous encoder's reference resolution

Made while implementing M3 (T058, T058a, T068, T069, T069a).

**Both formats are text in and JSON text out.** `BundleTransformer.resources(type,
bundles)` returns the resources of one type that a dataset of bundles carries, as
FHIR JSON, one per row. `XmlIngest.toJson` converts XML documents, as a dataset or
as a column, to FHIR JSON. Either output is then read by `FhirJsonReader.read(type,
documents)` like any other JSON, so both meet the same `toLayout` without touching
it, as decision 70 foresaw. Neither class calls the reader itself: they sit in
`io.transform` as the tasks name, and the reader in `io.json` already depends on
that package, so the hand-off is the caller's — the tests now, `PathlingContext` in
M4. `BundleTransformer.xml()` explodes a bundle written as XML, which the previous
encoder accepted (`DataSourceBuilder.bundles` with `application/fhir+xml`).

**HAPI parses both, inside the function Spark runs.** plan.md's complexity table
already records this as the one exception to FR-050's "no FHIR object in a per-row
plan". It covers exactly `BundleTransformer`, `XmlIngest` and the package-private
`FhirParsers` they share, so T127's inspection still holds for the rest of `io`. Only
public Spark API is used (`Dataset.flatMap`, `functions.udf`), so the Catalyst import
ban is unaffected. HAPI reaches `io` through `fhir-schema` already; `io/pom.xml` now
declares `hapi-fhir-base` and `hapi-fhir-structures-r4` because it uses them
directly. No artifact is added. The parsing is R4, as the previous encoder's was.

A Jackson-only bundle explosion was considered and not taken. It would have kept
the bundle's content away from HAPI, but resolving references by the JSON key
`reference` is wrong: R4 has `uri` elements of that name (`DetectedIssue.reference`,
`Expression.reference`, `Immunization.education.reference`), and resolving them by
type means walking the definitions per row.

**Parser settings.** A resource keeps its own `id` rather than taking its entry's
`fullUrl` (`setOverrideResourceIdWithBundleEntryFullUrl(false)`, as `ResourceParser`
does). HAPI drops the version from every reference it writes by default, which
would change a versioned reference the source carries, so that is switched off
(`setStripVersionsFromReferences(false)`).

**Reference resolution is the previous encoder's**, ported from `ResourceParser` and
`R4FhirConversionSupport.resolveReferences`, whose test cases `BundleTransformTest`
repeats over the same bundle:

- Only a `Reference` is resolved, wherever it occurs, including within an extension
  and within the extension of a primitive. An element of another type named
  `reference` keeps its value even where it names an entry.
- A reference that is a URN naming another entry's `fullUrl` becomes that entry's
  identifier as HAPI reports it: `Type/id`, **and `Type/id/_history/v` when the
  entry's `meta.versionId` is set**. That is what the previous encoder's
  `resolveUrnReference` sets, read from its code and confirmed by a probe of HAPI's
  parser rather than by running `encodeBundle` end to end. The version follows from
  preserving that behaviour, and is the point the owner may want to revisit before
  M4 if the engine's reference matching expects `Type/id`.
- Any other reference is kept as written: a URN naming no entry, a URN naming an
  entry without an identifier, and every reference that is not a URN.
- HAPI's link from a reference to its target is cleared once read, because HAPI
  writes a linked target that has no identifier into the referring resource as a
  contained resource, adding content the source did not carry. A link to a
  contained resource is kept.

**Explosion.** `Bundle` is refused as a type (FR-007), as is a name that is not a
resource type. An entry without a resource contributes nothing. A bundle carried
as an entry's resource is neither returned nor exploded in turn, as before.
Filtering to the requested type happens before the reader infers a schema
(decision 70's one-type-per-input contract).

**What HAPI changes, measured.** These are the differences between the HAPI routes
and newline-delimited JSON, and each is either asserted or recorded here:

- _Narrative._ HAPI's JSON parser and writer keep `text.div` exactly, and so does
  its XML parser, which is what XML ingest uses: a narrative is stored as the XML
  wrote it. HAPI's XML **writer** does not keep it — it replaces a run of
  whitespace beside a tag, at the start or end of a text node, with one space,
  while keeping a run within the text. That writer is used only by the
  tests, to produce XML input from the JSON corpora, so the change belongs to the
  fixtures and not to ingest. The round trip harness gains a counted exception for
  it, `collapsingNarrativeWhitespace()`, which applies only where the two
  narratives are equal once their whitespace is collapsed, and
  `IngestFormatRoundTripTest` asserts its count equals the number of source
  narratives collapsing changes. No example in the corpora carries `<pre>`, where
  the difference would matter to rendering.
- _Undescribed content._ HAPI's lenient parser drops content the definitions do not
  describe, with a log line, before the transform sees it. So the HAPI routes report
  fewer findings than JSON ingest does: such content is lost silently rather than
  reported. The previous encoder had the same gap. HAPI also coerces content it
  can read but that is not conformant, again without a finding: a `birthDate`
  written as the number `1980` is stored as the text `"1980"`, an `active` written
  as the text `"true"` is stored as `true`, and of two values for one choice element
  only the first is kept. JSON ingest reports each of these (FR-016 item 5).
- _Content HAPI cannot read._ An invalid primitive in XML, such as
  `<birthDate value="not-a-date"/>`, or an entry whose resource type is unknown,
  throws inside the function Spark runs and fails the whole job, where JSON ingest
  reports the content and continues. The previous encoder failed the same way.
- _A repeating primitive carried only as metadata._ HAPI's JSON parser drops a
  `_name` array that has no `name` array beside it — the specification's own
  `ActivityDefinition.timingTiming._event` in `referralPrimaryCareMentalHealth`. JSON
  ingest keeps the structure (decision 72). A bundle written as JSON loses it, and
  so did the test's generation of XML from that example, which is why
  `IngestFormatRoundTripTest` removes it from the expected side and asserts the
  removal applied once. This matters to M5, which stores primitive metadata.
- _Decimals._ HAPI keeps a decimal's text, so nothing is lost beyond what the reader
  already loses through a double (decision 68).

A contained resource does survive both routes, so FR-006's finding is still made;
`IngestFormatRoundTripTest` asserts it, because the round trips' exclusion of
contained resources rests on it.

The second, third and fourth are open for the owner: M3 changes nothing
observable, and they become observable only when M4 routes `encodeBundle` and XML
`encode` here. So is FR-007's guarantee at that switch: `Bundle` is refused only by
`BundleTransformer`, not by `FhirJsonReader` or the transform, so M4's public entry
points must keep it.

**The harness.** `RoundTripHarness.assertRoundTrip(type, expected, transformed)`
takes what a route stored and a file of the JSON it should come back as, so a route
other than newline-delimited JSON can be round-tripped. The expected side of a
bundle is derived from the bundle's text independently of the code under test. XML
input is written from the JSON by HAPI rather than vendored, because a pretty-printed
XML twin carries whitespace inside the XHTML that its JSON does not, and so is not
the same content.

_Corpora_: `io/src/test/resources/data/bundles/synthea.json` is the Synthea bundle
`encoders` already tests with, and `references.json` is `library-api`'s reference
resolution bundle.

_Addendum (decision 84)_: the classes named here are no longer public. `BundleTransformer`
and `FhirParsers` are package-private in `au.csiro.pathling.io`, `XmlIngest` is the
package-private `XmlConversion`, and the hand-off this decision left to the caller is
made by `FhirReader`'s format readers. The refusal of `Bundle` moved from
`BundleTransformer` to every read and to `toLayout`.

_Addendum (ticket 32, 2026-10-21)_: the HAPI routing this decision records is withdrawn. Bundles and
XML no longer reach the layout as JSON text through HAPI. XML is parsed with Spark's `from_xml` and shaped
into the JSON data model by a plan generated from the definitions, then meets `toLayout` as JSON does; each
bundle, in either format, is split by a streaming pass into the resources of the type asked for, which are
then read as documents of their own. `BundleTransformer`, `XmlConversion` and `FhirParsers`, with its
reflection into HAPI, are removed. The reference resolution stands as stated here, now applied to the
columns the definitions type as `Reference` rather than through HAPI's links. It differs from the HAPI
route in one case, which xml-native.md calls a defect: an entry whose `fullUrl` is `urn:uuid:X` and whose
resource's id is `X` keeps its id, and a reference to it becomes `Type/X`. What this decision measured of
HAPI's behaviour is history: XML and bundles now store what JSON stores (FR-060, decision 134), so content
the definitions do not describe is reported, readable non-conformant content is not coerced, and an invalid
primitive is stored as text rather than failing the job.

_Note (owner, 2026-10-22)_, by ticket 37: the last sentence of the addendum above no longer holds. Ingest
assumes its input is conformant, checks nothing and reports nothing, so content the definitions do not describe
is not reported, and what is stored for readable non-conformant content or an invalid primitive is undefined
(FR-063). XML still stores what JSON stores for conformant content (FR-060), except a decimal's text
(decision 134's note of 2026-10-22).

## 84. `io` has one public surface for reading and writing, by format, and the mechanism behind it is hidden

Made after the review of M3 (PR #2817), with the owner, before M4 calls any of it.

Decisions 70 and 83 left `io`'s public surface describing its mechanism. A caller built
a `ResourceTransformer`, whose input is what Spark's JSON reader infers, and composed it
by hand with `BundleTransformer` or `XmlIngest`, whose names and `json()`/`xml()` split
say that HAPI parses those formats and returns JSON text. Both are implementation
choices that are expected to change: XML could be read by a definitions-driven native
reader, and the JSON serde that decisions 70, 71 and 82 defer to could parse text
straight into the layout, leaving no JSON-shaped intermediate and no `toLayout` step.
Anything public in `io` is something M4 and every later release must keep, and `io` has
not yet been released, so the surface is settled now.

**The surface.** Two entry points are built from the definitions, which are the only
configuration a caller supplies:

```java
FhirReader reader = FhirReader.of(spark, definitions);
reader.json().read(type, path);              // newline-delimited JSON files
reader.json().read(type, documents);         // Dataset<String>
reader.json().readBundles(type, bundles);
reader.xml().read(type, documents);
reader.xml().readBundles(type, bundles);
reader.format(mediaType).read(type, documents);

FhirWriter writer = FhirWriter.of(definitions);
writer.json().write(type, stored);           // Dataset<String>
writer.json().write(type, stored, path, mode);
writer.xml().write(type, stored);
writer.format(mediaType).write(type, stored);
```

`json()` and `xml()` return `FhirJsonReader` and `FhirXmlReader` (and the two writers),
which implement the sealed interfaces `FhirFormatReader` and `FhirFormatWriter`. A
method that only one format supports exists only on that format's type, so reading XML
from a path does not compile. `format` takes `application/fhir+json` or
`application/fhir+xml` and refuses anything else, so that M4 passes the media type its
own entry points already take: `encode` is `reader.format(mime).read`, `encodeBundle`
is `reader.format(mime).readBundles`, and `decode` is `writer.format(mime).write`. The
interfaces are sealed so that a method can be added to them later without breaking an
implementation outside `io`.

The shapes considered were methods named per format and container on two classes
(`readXmlBundles`), a media-type parameter, an enum parameter, a Spark-style builder
with string options, and this one. It was chosen because it is checked at compile time,
grows by format rather than by combination of format, container and input, and gives
each format a place for options of its own (M5's annotation toggles, a leniency
setting) without touching the others. Its cost is the number of public types.

**What is hidden.** `ResourceTransformer`, `NonConformantContent`, `StrictnessCheck`,
`PrimitiveConverter`, `PrimitiveConverters`, `BundleTransformer`, `FhirParsers` and
`XmlConversion` (formerly `XmlIngest`) are package-private. Since package-private
reaches only one package, `io.json` and `io.transform` are folded into
`au.csiro.pathling.io`, which no other module uses. The paths that completed tasks name
predate this, as do the evidence scripts that import the old packages; neither is
rewritten. If M5's annotation processors need the transform's internals they join this
package rather than `io.annotation`.

Hiding the transformer withdraws decision 70's structured input: a table of FHIR JSON
already held as structures can no longer be stored without a round trip through text.
Nothing in M4 needs it, so it is not offered; if it returns, it returns as a named
method on the JSON reader that commits to the JSON data model as an input format, not
as the engine every route runs through. `findings` is not public either. `encode` does
not report today, so M4 does not need it, and its contract across formats is not
settled: the HAPI routes cannot report what HAPI drops before the transform sees it.

**FR-007 in one place.** `StorableResourceType` refuses `Bundle` and a name the
definitions do not describe as a resource. Every read asks it before Spark runs a job
to infer a schema, and `toLayout` asks it again, so the guarantee holds whatever
route reaches the layout. The XML and bundle routes are lazy until the JSON read, so
the JSON read's check comes first on those too. The type check now takes the resource
types from the definitions rather than from HAPI's context.

**XML selects its own type.** `FhirXmlReader.read` keeps only the documents whose
resource is of the type asked for, and leaves out a null document. Decision 70 puts
that selection in `PathlingContext.encode` for JSON, where the type can be read with
Spark functions; an XML document's type is known only once it is parsed, so M4 could
not select it without parsing XML itself. The previous encoder discarded documents of
other types in the same way.

**XML output.** `PathlingContext.decode(..., FHIR_XML)` writes XML through HAPI today,
so FR-043 needs XML egress in M4 and T081's amendment by decision 70 named only JSON.
`FhirXmlWriter` writes each resource as JSON with the JSON writer and converts it with
HAPI inside the function Spark runs, which plan.md's FR-050 exception now covers in
both directions. Measured on what the JSON writer emits that the previous encoder never
produced, the conversion fails on none of it and changes this:

- An element that is an empty structure (`"name":[{}]`, `"maritalStatus":{}`) is left
  out, where the JSON writer writes an empty object (decisions 71 and 72).
- The null that keeps a repeating primitive's position is left out: `[null,"B"]` is
  written as one `<given value="B"/>`. `FhirXmlWriterTest` asserts it.
- A decimal is written from the double the JSON writer emits (decision 68): `1.0E-5`
  becomes `0.000010` and `123456789.0` stays `123456789.0`, so trailing zeros the
  source did not carry can appear. The decimal serde that decision 68 defers fixes
  both formats.
- A narrative's whitespace beside a tag is collapsed to one space, the HAPI XML
  writer behaviour decision 83 measured. The previous `decode` wrote XML with the same
  writer.

**What stays as decision 83 left it.** The HAPI routes still drop undescribed content
without a finding, coerce readable non-conformant content, and fail the job on content
HAPI cannot read, where JSON reports and continues. The owner chose to document this
rather than unify it now: `FhirFormatReader.readBundles` and `FhirXmlReader` say so.
Whether to unify it, or to raise it as an issue that outlives this specification, is
decided in M5 under T078e, beside the `_x` loss T061 and T078c must settle and the
positional null XML egress drops. Where M5's annotation processors live, now that the
transform is package-private, is decided under T063.
Whether a URN naming a versioned entry resolves to `Type/id/_history/v` stays open for
M4.

_Consequence for the specification_: T068 and T069 carry a note that this decision
replaced their public classes, and T070, T081 and T082 are reworded to call the
facade. plan.md's module layout shows the one package and its FR-050 row covers XML
output. The open tasks that name files in `io/json` or `io/transform` name them in
`io`.

_Addendum (ticket 32, 2026-10-21)_: the public surface stands, and the mechanism behind it changed as
this decision allowed. The HAPI routing is withdrawn: XML is read with `from_xml` and written with
`to_xml`, bundles are split without HAPI, and plan.md's FR-050 row for XML and bundles carries a dated
withdrawal. Two methods are added on the XML types, mirroring JSON's: `FhirXmlWriter.write(type, stored,
path, mode)`, a line-delimited sink writing one document per line with a remaining line feed as `&#xa;`,
and `FhirXmlReader.read(type, path)`, which reads it back. What "What stays as decision 83 left it" lists
no longer holds; the Javadoc of `FhirFormatReader.readBundles` and `FhirXmlReader` says what does. Of
"XML output", the narrative's whitespace is now kept as stored rather than collapsed; the rest stands.

## 85. Canonical order binds the struct types Pathling builds, not the schemas it reads

Owner decision (2026-10-08), prompted by T118a in M4.

Spark's `mergeSchema` appends a field first seen in a later file at the end of its
struct, and Delta's schema evolution does the same to a widened table. A merged
read schema is therefore not in definition order. FR-057 named "the merge of
divergent file schemas" among the places canonical order holds, while T118a reached
only merged schemas Pathling produces itself.

A struct whose fields are in a non-canonical order is one more divergent shape, no
different from the divergent sparse shapes a pruned schema already yields: both are
reconciled in the same situations and in the same way, by FR-056's projection by
name into the merged type. Canonical input is therefore not needed for correctness,
on two conditions:

- the reconciliation's shape comparison is sensitive to field order, so that two
  structures carrying the same fields in different orders are projected rather than
  left as they are; and
- the merge takes its order from the definitions rather than from its operands, as
  research.md R-011 already requires, so the merged type is canonical whatever order
  the operands arrive in.

Canonical input would not remove the positional hazard for a caller's own Spark SQL
either, because two pruned shapes of one type with the same arity and different
fields compare just as wrongly. Two further facts weigh against canonicalising what
is read. Delta is the default format, and a Delta read takes its schema from the
table's log, so canonicalising it would mean reordering nested columns on every
widening or projecting on every read. And most operations are expected to be
performed on system types rather than on FHIR structures, while the complex system
types such as `Quantity` can be fully normalised in future.

_Consequence for the specification_: FR-057 binds the struct types Pathling
produces — schema derivation, the merge of two element types, the merge Pathling
performs when it widens a target, and the reconciliation projection — and exempts
schemas obtained from storage: Spark's merged read schema, an evolved Delta table's
schema and a schema the caller supplies. T118a stands as worded. A test in Phase 10
puts two `HumanName` structures carrying the same fields in different orders
through FHIRPath equality, `union` and `combine` and asserts correct results.

## 86. Every write into an existing table widens it where the format can, and a Parquet catalog table refuses a differing batch

Owner decision (2026-10-08), prompted by Phase 10's review in M4 and measured in
`catalog-append-schema.md`.

The save modes decide what happens to the rows already in a table; they say nothing
about its schema. Widening is a separate rule that applies whenever a mode writes into
an existing table, which `APPEND` and `MERGE` do. FR-042 is read that way: whenever a
batch is written into an existing table, the table is widened to hold it, whatever the
sink and whatever the mode. After Phase 10 the path-based Delta sink did so for both
modes and the catalog sink for `MERGE` only, so the same batch was accepted or refused
depending on the route — the inconsistency decision 41 exists to prevent.

Measured on Spark 4.0.2 and Delta 4.0.0, in both the in-memory and the Hive catalog:

- A Delta catalog append with `mergeSchema=true` widens at the top level, inside a
  struct and inside an array of structs, including a batch that both adds and lacks
  fields. A narrower batch appends with or without the option.
- A Parquet catalog append fails whenever the batch's schema differs from the stored
  one in any direction, narrower included. A narrower batch can be padded to the stored
  schema by the writer, and a new top-level column added with `ALTER TABLE ADD COLUMNS`,
  but there is no public route to add a nested field to a Parquet catalog table's
  stored schema, and the stored schema is never re-inferred from the files on refresh.

_Consequence for the specification_: the catalog sink sets `mergeSchema=true` on an
`APPEND` into a Delta table, so every Delta write widens. An `APPEND` into an existing
Parquet (or other non-Delta) catalog table whose batch schema differs from the table's
in any way is refused before anything is written, with a message naming the table, the
difference and the remedy — write to Delta, or write to a path and read it with the
merging Parquet source. This is a regression for incremental loads into Parquet catalog
tables, which worked only because the dense schema gave every batch the same columns.
Padding narrower batches and widening Parquet catalog tables are left to issue #2819
rather than built in M4. FR-042 carries this exception.

## 87. The typed `encode` overloads are removed, and streaming `encode` fails until the dense schema

Owner decision (2026-10-09), prompted by Phase 12's switch in M4.

`encode(Dataset<String>, Class<T>, String)` and `encodeBundle(Dataset<String>, Class<T>,
String)` return a dataset typed by a HAPI class, which only the FHIR encoders can produce, so
after the switch they were the one public path still storing the previous layout, and their
output was refused by `decode`, the sinks and, from Phase 13, the sources. Nothing in the
repository calls them outside their own tests: Python, R, the server, the benchmark and the
documentation all use the overloads taking a resource name. They are removed. This is in
keeping with the aim of removing HAPI from the public interface, and anyone needing typed HAPI
datasets can use the encoders directly, as the server does through `getFhirEncoders()`.
FR-043 is read as preserving the name-based forms, which Python and R expose.

A streaming dataset cannot be scanned to fit a schema, so the pruned layout cannot be produced
from one. The dense schema, derived from the definitions, is the solution, and it arrives in M6.
Until then `encode` and `encodeBundle` over a streaming dataset fail with a message saying so,
rather than falling back to the previous encoder: every public path writes only the new layout.
This is a regression of a documented feature from M4 until M6. The streaming example in the
documentation is rewritten to say so, and `testEncodeResourceStream` asserts the message.

_Consequence for the specification_: T100c removes the previous encoder's map-partition encode
paths, the parser behind them and their tests, as nothing public reaches them. A task in Phase
17 (M6) restores streaming `encode` over the dense schema.

## 88. An absent element's fallback carries the cardinality of the path that reaches it

Owner decision (2026-10-09), prompted by T108a.

The fallback FR-055 supplies for an absent element was taken from the element's own
definition, ignoring repeating ancestors on the path. `name.family` was therefore
`ArrayType(StringType)` over a dataset carrying `name` and `StringType` over one without it,
and likewise `name.period.start`, `maritalStatus.coding.code` and `contact.name.family`. The
values agree, but one expression yielded two column types, which FR-030 and SC-010 forbid and
which breaks appending or unioning results computed over batches of differing width. The
fallback is wrapped to the array shape a present path would produce, at the engine site that
supplies it.

## 89. `maxUnboundTraversalDepth` guards same-type recursion, which the new layout's nesting cannot produce

Owner decision (2026-10-09), prompted by `EvaluateRepeatAllTest.extensionsLimitedByDepth`.

The bound was introduced against infinite recursion through extensions, which in the previous
layout had one SQL type at every nesting level, and through exotic expressions such as
`repeatAll(first())`. In the new layout a nested structure contains its child's type, so no
level can share an ancestor's SQL type, and the tolerant traversal stops at the first level
whose field is absent (T110a, `TransformTreeTerminationTest`). Nested extensions are bounded by
the data and no longer consume the budget, which still applies to a projection returning the
same struct at every level.

_Consequence for the specification_: `extensionsLimitedByDepth` expects every level present in
the data on the new layout; a test asserts that same-type recursion such as `repeatAll(first())`
is still bounded; the FHIRPath documentation describes the bound as guarding same-type
recursion. Whether such exotic recursion should fail on exhaustion rather than stop is issue
#2820.

## 90. An element absent from both sides of a join answers empty in the join condition

Owner decision (2026-10-12), on T100k.

`ResolveOrNullTest.knownLimitJoinConditionFailsWithInternalError` is replaced by the join
tests T100k added and by the plan-shape pin `viewColumnInJoinConditionFailsTheSingleChildAssertion`.
An element that neither side of a join carries now answers the typed null of FR-055 in a
join condition, as it does in a filter applied after the join, where it failed with
`UNRESOLVED_COLUMN` before option C. This is not a loss of error reporting: FHIRPath paths
are validated against the definitions before any column is built, so a misspelled element
still fails, at compilation, on every layout.

## 91. `fhirpath` renders complex results through a renderer that `library-api` injects

Owner decision (2026-10-12), on T100j.

The owner accepts the stored-text values `QuantityTypesTest` now expects for a whole quantity
(`90` rather than `90.000000`), and the public `FhirWriter...json().writeElement` in `io`.

The owner rejects the compile-scope dependency of `fhirpath` on `io` that T100j introduced.
`fhirpath` depends on `io` at test scope only, as plan.md's Structure Decision states. The
evaluator behind `evaluateFhirPath` takes the rendering of a complex value as a small
functional interface defined in `fhirpath`, and `PathlingContext` in `library-api`, which
depends on both modules, passes `io`'s `writeElement`. `fhirpath`'s own tests pass the real
renderer from `io` at test scope. No public signature of `PathlingContext` or of
`SingleInstanceEvaluationResult` changes.

## 92. Repeated decode of a stored quantity is a plan-level question, and is revisited with the annotation

Owner decision (2026-10-12), on T100o.

Plan growth from decoding a stored quantity once per use is the same whether the decode is
eager (at traversal), lazy (where computed with, decision 82) or cached in Java on the
`Collection`, because each hands Spark the same expression tree for each use. Only binding
the decoded value at plan level, or Spark's common-subexpression elimination at code
generation, removes the duplication. T100o is closed if the generated code shows that Spark
deduplicates the decode; binding is not implemented in M4 either way.

_Consequence for the specification_: T096a, which takes the canonical form from the quantity
annotation in M5, reads it from the annotation once it exists rather than computing it in the
decode, and the T100o measurement is repeated then.

## 93. The detection opt-out is checked from the bindings by T049

Owner decision (2026-10-12), on T100b.

T100b's check of the detection opt-out from Python and R moves to T049, which exposes the
opt-out in the bindings. T049 runs the Python and R suites with the opt-out on and with it
off, and Phase 13b ends with a full, clean Python and R run.

## 94. The three bounds options are documented again when they bound something again

Owner decision (2026-10-12), raised by T100b. This amends decision 69's "documented rather
than warned about".

The documentation of `max_nesting_level`, `enable_extensions` and `enabled_open_types` (the
Python docstrings, the R roxygen and the `EncodingConfiguration` Javadoc) still describes the
previous encoder's bounds, which the fitted schema does not apply. It is left unchanged until
M6, where T033 gives the options meaning again for the dense schema (FR-044), and is rewritten
there. Between the switch and M6 the options stay accepted and inert, as decision 69 says, but
their documentation does not yet say so.

## 95. `library-runtime` always builds its jar afresh

Owner decision (2026-10-12), raised by T100b.

Without `clean`, the jar plugin left the previous build's shaded jar in place, the shade
plugin layered the freshly built modules over it, and the stale classes won, so a build
without `clean` could install a runtime that did not hold the current code (T100b's first
Python run). The jar plugin's default execution in `library-runtime/pom.xml` sets
`forceCreation`, so the unshaded jar is rebuilt on every build and the shade plugin starts
from it. Moving the version to a SNAPSHOT and clearing the stale artifacts from `~/.m2` are
handled by the owner outside M4.

## 96. Each Python test run starts with an empty Hive metastore

Owner decision (2026-10-12), raised by T100b.

The Python tests' Spark session kept its Derby metastore in `lib/python/metastore_db`, in the
working directory, so a run inherited the databases and warehouse locations of the one before
it, and `test_datasource_tables` failed with `LOCATION_ALREADY_EXISTS`. The test session puts
Derby's home under the session's temporary directory, so every run starts with an empty
metastore and leaves nothing in the checkout.

## 97. The detector and its outcome stay public

Owner decision (2026-10-12), for Phase 13b.

`LayoutDetector`, `LayoutDetection`, `StorageLayout` and `UnsupportedLayoutException` all
stay public in `au.csiro.pathling.library.io.source`. The sinks, in another package, call the
detector, and a caller handling a refusal needs the exception and the classification it
carries.

## 98. A refused layout is a `RuntimeException`, not a user-input error

Owner decision (2026-10-12), for Phase 13b. This amends T045 as built.

`UnsupportedLayoutException` extends `RuntimeException` directly rather than
`InvalidUserInputError`. The library does not claim whose fault stored data is: a warehouse
in an earlier layout may be the operator's, a deployment's or a client's. The server, when it
moves to this line, maps the exception itself: to a 500 carrying the message for a read of
its own warehouse, and to a 400 for `$import` of a client-supplied file. That mapping is part
of the server's follow-up (T134b).

## 99. A mixed table is still refused, and its message names a remedy that works

Owner decision (2026-10-12), for Phase 13b. This confirms decision 47 and amends T042's
message.

A schema carrying evidence of both layouts is still classified as the previous layout and
refused. Its remedy is sharpened, because re-importing into the same table is no longer
possible once T046a refuses an append or a merge into it: the message tells the user to
re-import from source into a new location, and, where the data is a directory of files,
that the directory holds files of the earlier layout, which can be removed or re-imported.
The message covers both cases in one text, so the detector takes no description of where
the data lives and gains no public parameter.

## 100. The root `id_versioned` alone classifies a table as the previous layout

Owner decision (2026-10-12), for Phase 13b. This amends T045's "a single previous-layout
marker is decisive".

The terminology functions build codings through `CodingSchema`, which still carries a
`_fid` field. A resource dataset holding a `translate` result, written through any sink and
read back, therefore carried a nested `_fid` and was refused as the previous layout: Pathling
rejected its own output. The decisive marker becomes the root `id_versioned` beside a string
`id`, which every previous-layout resource table carries, with extensions enabled or not,
because the previous encoder writes the versioned id for every resource. The other markers
(`_fid`, `_extension`, a `_scale` companion, the quantity's canonicalised fields, and an
`id_versioned` below the root) remain evidence cited in a refusal, but do not by themselves
classify a table.

A schema with previous-layout evidence but no root `id_versioned` is not refused. It is
classified as the Parquet on FHIR layout where it carries a marker of that layout, and as
unclassifiable otherwise, exactly as it would be without the evidence.

_Precondition, checked before the rule changed._ Every previous-layout fixture in the
repository has a root `id_versioned`: the `parquet`, `parquet-custom` and `delta` fixtures of
`library-api` as they were before T100d converted them (read from `6a9d10fabb^`), and the
`parquet` and `delta` example data in `lib/R/inst/extdata`, which is still the previous
layout. No other Parquet or Delta fixture is tracked; the other previous-layout data in the
test estate is produced at test time by the previous encoder, whose `IdCustomCoder` writes
`id_versioned` beside every resource id.

_Consequence for the specification_: removing `_fid` from `CodingSchema` is not done in M4.
It is recorded on T100e (M7), where the previous layout's reader goes.

_Superseded in its reason by ticket 05 (T124k, 2026-10-15)_: the terminology functions no longer
return a Coding with a `_fid`, so the reason given above, that this release writes a
previous-layout marker itself, no longer holds. The rule stands, as decision 132's addendum relies
on: the root `id_versioned` is still the only marker that classifies a table as the previous
layout, and the others are still evidence cited in a refusal. It stands for two other reasons. The
root versioned id is present in every previous-layout table whether or not the legacy encoder
stored extensions, so the other markers add no case it misses; and each of them adds a way to
misclassify a conforming table, such as one carrying a field of its own that happens to be named
like one of them.

## 101. The server's move needs a warehouse migration story, decided at M7

Owner decision (2026-10-12), for Phase 13b. No code.

A server often holds a warehouse with no source to re-import from, and converting it in
place is lossy, because the previous layout stored decimals at a fixed scale. The realistic
choices are routing earlier-layout data through the engine's previous-layout reader for a
while, which constrains what T100e may delete; a documented, lossy converter that decodes to
FHIR JSON and encodes through `FhirReader`; and re-import where the source still exists.
They are decided at M7, with T049a, against the server's needs. The server's mapping of
`UnsupportedLayoutException` (decision 98) belongs to the same move. T134b and T049a carry
the note.

## 102. T100o closes without a code change

Owner decision (2026-10-12), on T100o. This settles what decision 92 left open.

The generated-code check (`evidence/t100o-quantity-decode-cost.md`, "The generated code")
showed that Spark shares the `canonical_quantity_code` call between comparisons but computes
`canonical_quantity_value` once per use, inside the branch that runs only where the units are
comparable. The owner accepts that cost until T096a (M5) reads the canonical form from the
annotation, for three reasons: it is small (59 to 70 ms for three comparisons over 10,000
rows on the new layout); the generated code stays far below the 64 KB method limit (its
largest method is 2,167 bytes on the new layout); and the code is identical before and after
decision 82. Binding the decoded value in the engine (Catalyst's `With`) is rejected for now.
T096a keeps decision 92's amendment to repeat the measurement.

## 103. The quantity inequality's fallback from code generation is measured in M5

Owner decision (2026-10-12), raised by T100o. Adds T096c.

The same check found that the quantity `!=` compiles to higher-order array functions
(`ArrayExists`, `ArrayFilter`), which cannot generate code. They take the whole projection out
of whole-stage code generation, leave the decodes beneath them interpreted, and decode the
operand three times. T096c, beside T096a in Phase 15, measures the cost of that fallback with
the T100o scripts, checks whether `=` does the same, and rewrites the operator without the
array functions if the cost matters.

## 104. The detector's changed expectations under decision 100 are approved

Owner decision (2026-10-12), on Phase 13b. No code.

The `LayoutDetectorTest` expectations that decision 100 changed stand: a sparse schema whose
only previous-layout evidence is a nested `_fid` or a `value_scale` companion is now
unclassifiable rather than refused, `newLayoutSchemaWithOneNestedPreviousLayoutFieldIsAccepted`
pins that a new-layout schema with one nested previous-layout field is accepted, and the
mixed-layout message carries the text decision 99 gave it.

## 105. A sink does not refuse a write that replaces or skips a previous-layout target

Owner decision (2026-10-12), on Phase 13b. This confirms T042a and T046a as built.

FR-037a covers the writes that would merge new-layout data into an earlier-layout target:
append and merge. An overwrite replaces the target and its schema, leaving one layout, and is
how a re-import reuses a location, so it is not refused; nor are `ERROR_IF_EXISTS` and
`IGNORE`, which fail or do nothing where the target exists.
`SinkDetectionTest.deltaOverwriteReplacesAPreviousLayoutTable` is approved. The refusal
message's remedy names overwriting the existing location beside re-importing into a new one.

## 106. The Parquet sink's append data loss is fixed in M4

Owner decision (2026-10-12), on Phase 13b's finding in T046a.

A second append through the Parquet sink renamed its partition files onto the names the first
write had used, ignored the failed rename and deleted the partition directory, so the appended
rows were lost while the write reported success. It is fixed in M4 rather than deferred: the
renamed files keep the identity of the write that produced them, and a failed rename is an
error that leaves the partition directory in place.

## 107. The R package's example data moves to the new layout

Owner decision (2026-10-12), on Phase 13b.

The `parquet` and `delta` example data in `lib/R/inst/extdata`, written by the previous
encoder, would be refused by the detector this release wires in. It is regenerated in the
Parquet on FHIR layout from the package's own NDJSON example data, through `PathlingContext`
and the Parquet and Delta sinks, as T100d regenerated the `library-api` fixtures.

## 108. The detection opt-out is for data the detector misclassifies

Owner decision (2026-10-12), on Phase 13b. This amends `contracts/library-api.md`.

Unclassifiable data is already accepted (decision 100), so the opt-out is not for data the
detector "cannot classify". It is for conforming data the detector misclassifies, which is
then read as it is. Both places in the contract say so. The opt-out also lets earlier-layout
data reach the engine, which reads both layouts until T100e; whether that is a supported
route is T049a's question, and T049a carries the note.

## 109. The sinks have no detection opt-out

Owner decision (2026-10-12), on Phase 13b.

A sink classifies its target only to refuse a merging write into the previous layout, and
that classification needs a root `id_versioned`, which the new layout never writes, so a
conforming target cannot be misclassified as the previous layout. Overwrite is the way out
for a target that is. A write-side switch would mainly serve to create mixed tables.

## 110. `DatasetSource` stays unchecked

Owner decision (2026-10-12), on Phase 13b.

FR-037 scopes detection to file-based sources, so `DatasetSource`, which wraps datasets the
caller already holds, is not checked. It and `PathlingContext.getFhirEncoders()`, which still
produces the previous layout, are routes by which previous-layout data reaches the engine.
They are settled with the gate in M7, and T049a carries the note.

## 111. `LayoutDetection.isMixed()` keeps its meaning

Owner decision (2026-10-12), on Phase 13b.

`isMixed()` is true for a schema classified as the previous layout that also carries markers
of the new layout. Under decision 100 that is narrower than "carries markers of both", since
evidence of the previous layout without a root `id_versioned` no longer classifies. The
meaning is accepted as it stands: the type was created in this milestone and has never been
released.

## 112. The save-mode fix for the Parquet and NDJSON sinks is accepted as built

Owner decision (2026-10-12), on the follow-ups to decisions 104 to 111. This confirms decision
106 as extended in T046a and amends `contracts/library-api.md`.

The fix is accepted as implemented in `def86f1744`, for Parquet and NDJSON alike: the renamed
files keep the id Spark gave the write, every rename's result is checked, and each save mode is
applied by the sink to the files the type already has. The data loss it fixes is not new. It is
on `main` in every release since 9.3.0, and is tracked for the 9.x line as
[#2823](https://github.com/aehrc/pathling/issues/2823). The contract's behaviour changes gain a
release-notes entry: such a write now honours the save mode, so the default raises a
`PersistenceError` before writing any type where it used to discard the write silently, and
output file names carry the write id, `<Type>.<partId>-<writeId>.<ext>`.

## 113. The write-id renaming is not public API

Owner decision (2026-10-12), on the follow-ups to decisions 104 to 111.

The two public `FileSystemPersistence.renamePartitionedFilesKeepingWriteId` overloads added by
`def86f1744` are withdrawn from the public API. The renaming moves to the package-private
`TypeFiles` in `io.sink`, beside the only sinks that use it, and its tests move with it.
`FileSystemPersistence.renamePartitionedFiles`, which the server's `ExportFileWriter` calls,
keeps its signature and its naming, and gains only the check of each rename's result.

## 114. The test expectations changed by the save-mode fix are approved

Owner decision (2026-10-12), on the follow-ups to decisions 104 to 111. No code.

The changed expectations stand: the file-name pattern, now carrying the write id, in
`DataSourcesTest.parquetWriteCreatesIndividualFiles` and
`SinkDetectionTest.parquetAppendBesideRenamedPreviousLayoutFilesIsRefused`; the stronger
assertion in `SinkDetectionTest.parquetAppendBesideNewLayoutSucceeds`, which checks the rows of
both writes; and the overwrite remedy in the exact refusal messages asserted by
`LayoutDetectorTest` and `FileSourceDetectionTest`.

## 115. The R package's example data is produced by a committed script

Owner decision (2026-10-12), on the follow-ups to decisions 104 to 111. This amends decision 107.

The `parquet` and `delta` example data in `lib/R/inst/extdata` is regenerated by a committed,
reproducible script rather than by hand. The hand-made data renamed the Delta part file and
patched its log entry to keep the package's paths under the 100 bytes R CMD build accepts
without a warning. The script reaches the short name without editing the log: it writes each
type once through the Parquet sink, places the file under the short name, and creates each
Delta table around it with Delta's own conversion, which writes a log and checksum that
describe the file as it is named.

## 116. An open choice takes the specification's order of open types

Found in M4, regenerating the R package's example data (decision 115); fixed in M4.

Two runs of `lib/R/data-raw/example_data.R`, from the same build and the same NDJSON, wrote
Patient files with equal rows and different schemas: the fields of an extension's value
struct (`valueDecimal`, `valueString`, `valueCode`, `valueAddress`) changed order between
runs. Encoding through `FhirReader` is schema derivation, so this broke FR-057.

_Cause_: `FhirChoiceDefinition.getAllChildTypes()` took a choice's order from the definition
library's `RuntimeChildChoiceDefinition.getChoices()`, on the assumption that it is the type
list of the child annotation. For a declared choice it is. An open choice (`RuntimeChildAny`)
declares no types (`@Child(type = {})`), and HAPI 8.10.0's `RuntimeChildAny.sealAndInitialize`
fills it by iterating the key set of a `HashMap` keyed by type class, so in identity-hash
order. It then sorts with `ResourceTypeNameComparator`, which compares only classes
implementing the DSTU2 `IResource` and returns 0 for every R4 datatype, so the stable sort
keeps the hash order (`javap` of both classes, `hapi-runtimechildany-javap.txt` under
`.local/work/issue/2764/`). Identity hashes repeat between runs of a single-threaded program
whose startup is identical, which is why a standalone probe printed one order three times; they
differ under a different hashing mode (`-XX:hashCode=0` and `=1` each gave another order,
`hash-order-variation.txt`), under Surefire (a third order) and under Spark's multi-threaded
startup, as the two R runs showed. The order reached every struct type built from the canonical
structure: the transform's schema, `StructureMerge`, the reconciliation projection (`MergeCast`)
and the Delta sink's widening.

_Fix_: for an open choice, `getAllChildTypes()` orders the variants by the specification. The
order is the type list of `Extension.value[x]` in the R4 definition (`StructureDefinition-
Extension.json` in `hl7.fhir.r4.core` 4.0.1), which is the same list in the same order for every
open choice in R4: `Extension.value[x]`, `ElementDefinition.defaultValue[x]`, `fixed[x]`,
`pattern[x]` and `example.value[x]`, `Parameters.parameter.value[x]`,
`StructureMap.group.rule.source.defaultValue[x]`, and `Task.input.value[x]` and
`output.value[x]`. These nine are also exactly the choices the definition library builds as
`RuntimeChildAny`. The list is pinned in `OpenTypeOrder`, because the definition library carries
no structure definitions to read it from. A declared choice keeps its annotation order, unchanged.

_Owner decision (2026-10-13), accepted as placed_: the definition library accepts nine types in an open choice beyond the
specification's 50 (`ElementDefinition`, `Extension`, `MarketingStatus`, `Narrative`,
`Population`, `ProdCharacteristic`, `ProductShelfLife`, `SubstanceAmount`, `Xhtml`). Decision 45
keeps them, so they need a position, and the specification gives none. They are placed after the
50, ordered by variant name. No conformant instance can populate them, so the choice affects only
non-conformant input; FR-057 does not say where fields without a definition position go, beyond
the layout's own fields.

_Audit_ of every place a struct type Pathling produces takes its order:

- `FhirChoiceDefinition.getAllChildTypes()`: **the defect**, fixed. The declared-choice branch
  is now checked against the child annotation's type list for every choice in R4.
- `BaseFhirNodeDefinition.getChildren()`: HAPI's composite child list, which `ModelScanner`
  builds in `@Child(order)` order. Correct. `nestedChildElementsByName`, built from the hash-ordered
  `getValidChildNames()`, is used only for lookup by name.
- `DefinitionCanonicalStructure.buildEntries()`: iterates the definitions; its `HashMap` memo and
  `toUnmodifiableMap` index are lookup only. Correct, given the fix.
- `LayoutFields.annotationNames` (fixed `List.of` per type; its `Set.of` constants are membership
  tests only), `MetadataGroupStructure.fieldOrder()` (`List.of(id, extension)`) and
  `PrimitiveTypes` (lookup only): correct.
- `DefaultChoiceDefinition` and `DefaultDefinitionContext`: list order as given; the map is
  lookup only. Correct.
- `ResourceTransformer` (`toLayout`, `structure`, `absentStructure`, egress): every struct is
  built by iterating the canonical entries; egress follows the stored schema by design. Correct.
- `StructureMerge`: order from `fieldOrder()`, with names the canonical structure does not know
  appended sorted by name. Deterministic; canonical given the fix.
- `MergeCast`, `UnresolvedMergeCombination`, `ColumnFunctions` (encoders),
  `CombiningLogic` and `ChoiceElementCollection` (fhirpath): take their order from
  `StructureMerge` under a `DefinitionCanonicalStructure`. Correct, given the fix.
- `DeltaSink` widening: `StructureMerge` under the resource's canonical structure; its `HashSet`
  of field paths is a containment test only. Correct, given the fix.
- `TypeFunctions.type()` on a choice iterates `getAllChildTypes()` to build a per-row `when`
  chain, not a struct type; at most one variant is non-null, so its order does not affect the
  result.
- `contained` is not represented (`DefinitionCanonicalStructure.addElement`), so it builds no
  struct type.
- The previous layout's encoder (`SchemaTraversal.getOrderedListOfChoiceChildNames`) sorts
  variants by type name; it is deterministic and out of FR-057's scope.

_Tests_: `ChoiceExpansionSweepTest` now asserts the order of every choice in R4 as well as its
variants, against the annotation for a declared choice and against its own copy of the
specification's list for an open one, so a change of the definition library's open types fails
it. `ResourceTransformerTest.ordersTheVariantsOfAnOpenChoiceAsTheSpecificationListsThem` encodes
extensions whose variants arrive out of order across rows, nested and on a complex element, and
asserts every struct field by field. `DefinitionCanonicalStructureTest.mergesTheVariantsOfAnOpenChoiceInTheOrderTheSpecificationListsThem`
covers the merge. All three failed before the fix (`open-order-before-*.log`).

_R example data_: regenerated after the fix by two runs of `example_data.R`, each with an
empty Ivy home of its own (`oo-gen-1`, `oo-gen-2`) and the `library-runtime` jar of the
fixed build (SHA-1 `84a9b8bc`, that of `library-runtime/target` and `~/.m2`). The Parquet
files of the two runs have equal schemas, equal rows and equal footer key-value metadata,
and every struct in them is in canonical order: each file's schema is unchanged by
`StructureMerge` under the resource's canonical structure (`oo-canonical-check.log`). The
extension value structs, for example, are `url`, `valueCode`, `valueDecimal`, `valueString`,
`valueAddress`, and nested `url`, `valueString`, `valueCoding`. They are not
byte-identical: parquet-mr records each column chunk's encodings in a hash-ordered set, so
the footer lists them in a different order from run to run (for example `RLE,
PLAIN_DICTIONARY, BIT_PACKED` against `BIT_PACKED, PLAIN_DICTIONARY, RLE`), and the Delta
logs carry a timestamp and a transaction id. Neither is a schema, and neither is
Pathling's to fix.

_Verification_: `mvn clean install -pl library-runtime -am`, all green: utilities 35,
fhir-schema 39, encoders 621, io 480 (1 skipped), terminology 538, fhirpath 7,574 (922
skipped), library-api 305 (`open-order-full-build.log`). `fhirpath` on the previous layout,
7,574 (924 skipped), green (`open-order-fhirpath-previous.log`). Python, 566 passed, with an
empty Ivy home of its own (`ivy-oo-pytest-1`, `4 artifacts copied, 0 already retrieved`); R,
200 expectations, 0 failed (`ivy-oo-r-1`, created empty and filled by the run). In both, the
retrieved `library-runtime` jar's SHA-1 is `84a9b8bc`, that of `library-runtime/target`, and
it carries `OpenTypeOrder`.

_Owner rulings (2026-10-13), with the above_: test fixtures written before the fix keep the
order they were written in. They are read by name (FR-056), and rewriting them would churn
binary files for no change of behaviour. The styler finding in the R package's example data
script is left out of M4.

## 117. The storage layout page describes the refusal M4 implements

Raised by the Phase 14 documentation work (T129).

`contracts/storage-layout.md` held its section on data written by earlier releases back from
publication until T049a, deferred to M7, is answered, because routing would make its opening
sentence false. T129 nonetheless rewrote `site/docs/libraries/io/schema.md` with that section,
scoped to the refusal M4 implements and presenting the opt-out only for misclassified
conforming data (decision 108).

_Decision_: keep the section. No milestone is released on its own: milestone pull requests
target the integration branch `issue/2367`, and the site is deployed only from `main`, after
M7. The page therefore cannot reach a reader before T049a is settled, which is what the hold
protected against. Keeping it records the behaviour the code has now and has it reviewed now;
if T049a chooses routing, the cost is one revision before the release. The contract's hold
note is reworded to that effect, its opt-out sentence is aligned with decision 108
("misclassifies", not "cannot be classified"), and T049a carries a note to confirm or revise
both the page and the contract section.

_Rejected_: removing the section until M7, which leaves the integration branch with a
behaviour change it does not describe and the section to be written from scratch; and a "may
change" notice on the page, which no reader would see before the question is settled.

## 118. The server docs' link to the storage layout page is settled with the server's move

Raised by the Phase 14 documentation work (T129).

The server docs present `/docs/libraries/io/schema` as the server's Parquet format
(`site/server-docs/operations/import.md` and `export.md`, the same two pages in the 2.0.1
snapshot under `site/server_versioned_docs/`, and the Javadoc of `ImportFormat` and
`ExportOutputFormat`). That page now describes the new layout; the server is pinned to library
9.9.0 and writes the previous one, and library docs are not versioned.

_Decision_: deferred to T134b, with a note there. Nothing is wrong until the library docs
deploy after M7 (decision 117), and the fix depends on T134b's outcome: if the server has moved
to the new layout by the release the links are right as they stand; otherwise the previous
layout's description, taken from the page on `main`, goes into the server docs and the links
point at it.

_Rejected_: copying the previous page into the server docs now, which puts server changes in a
core milestone and is wasted if the server moves first; and leaving it unowned.

## 119. Two contract statements are corrected to match the code

Raised by the Phase 14 documentation work (T129).

`contracts/storage-layout.md` listed primitive element ids and extensions among the round-trip
exclusions that are not reported. `StrictnessCheck` reports them as primitive metadata, by the
decision that makes the report and the structure kept share one predicate
(`isConformingMetadataGroup`), so they are now among the reported three.
`contracts/library-api.md` said a contradicting type nulls every value of the element "in that
file". Inference runs over everything one read encodes together, so the reach is the whole read,
across files; the release-notes text now says so.

_Rejected_: changing the code to fit the contract, which would hide data loss until M5 and, for
inference, give the files of one merged read different column types.

## 120. The Python and R catalog sinks take a table format

Raised by the Phase 14 documentation work (T129); owner decision (2026-10-13).

Java's `DataSinkBuilder.tables(schema, format)` takes a table format; Python `tables()` and R
`ds_write_tables()` do not, so a table they create takes `spark.sql.sources.default`, which is
Parquet outside platforms that default to Delta. T117b (decision 86) refuses an append into a
non-Delta catalog table whose schema differs from the batch, and fitted schemas make that the
common case, so a second append from either binding on default settings is refused with a
remedy, Delta, that the binding offers no direct way to take. A second `merge` into a table the
first created in the default format fails too, which predates M4.

_Decision_: add a `format` parameter to both, in M4 (T117c), defaulting to Spark's setting as
Java does, so existing calls create what they created before. The docs recommend Delta for
tables that will be appended to or merged into.

_Rejected_: documenting `spark.sql.sources.default=delta` alone, which changes every table the
session creates; and deferring, which leaves the refusal M4 introduces without the route its
own message names, with no milestone owning the bindings' half.

## 121. The schema mode and annotation toggles are documented by the milestones that offer them

Raised by the Phase 14 documentation work (T129); owner decision (2026-10-13).

`contracts/library-api.md` lists a schema mode and per-annotation toggles. Neither can be set in
M4: the schema mode arrives with the dense schema in M6 (T033), and annotations in M5 (T063). The
site therefore leaves both out, and says that this release writes no annotations and only the
fitted schema.

_Decision_: nothing in M4. T063 and T033 each carry a note to document their option and to
revise the storage layout page's statement that the option's absence makes true.

_Rejected_: documenting them now as forthcoming, which no reader sees before the release
(decision 117) and which would be rewritten anyway.

## 122. Java examples that do not compile are left to their own issue

Raised by the Phase 14 documentation work (T129); owner decision (2026-10-13).

Java and Kotlin snippets in `io/index.md`, `running-queries.md` and `cloud-storage.md` assign
`pc.read().ndjson(…)` and `.bundles(…)` to `NdjsonSource` and `BundlesSource`, where the builder
returns `QueryableDataSource`. They predate this programme and are equally broken on `main`.

_Decision_: not fixed in M4; raised as #2825.

## 123. A format given without a schema writes to the current database

Raised by T117c; owner decision (2026-10-13).

Java's `DataSinkBuilder.tables(schema, format)` requires a schema, and a `tables(format)`
overload would clash with `tables(schema)`. When Python `tables()` or R `ds_write_tables()` is
given a format and no schema, it passes `spark.catalog.currentDatabase()`, which is where an
unqualified table name would land, so the tables go where a call without a format would put them.

_Rejected_: a differently named Java builder method taking a format alone, which adds public API
for a result the caller can already get; and requiring a schema with a format, which is clumsy
in the common single-database case.

## 124. The planning regression of one view is investigated in M7

Raised by T136; owner decision (2026-10-13).

At the flip, planning `UsCoreBloodPressures` takes 158–163 ms against the T003 baseline's
143.6 ms (1.10–1.14), just above the two runs' 14% drift between sessions, while every other
view's planning is flat or better. The cause is not established, and the baseline's plan was
never captured.

_Decision_: investigate in M7 (new task T136a), against plans captured from the baseline commit
and the head. Meanwhile every re-run of T136 saves each view's optimised plan beside its
timings, so the comparison has a recent plan to start from.

## 125. The reference key stays computed; joins are measured in M7

Raised by T136; owner decision (2026-10-13).

FR-033 makes a precomputed reference key an annotation to be added if T136 showed joins need it.
T136 cannot show that: none of the seven views joins or calls `resolve()`, and the resource and
reference keys are only projected, compiling to `concat(...)` and `CASE WHEN RLIKE(...)`.

_Decision_: the computed key is the default, and M5 builds no precomputed key. T136b, in M7,
adds join and `resolve()` views to the benchmark, measures them on the computed key, and raises a
follow-up issue for a key annotation only if the numbers call for one.

_Rejected_: extending the benchmark in M5 before the annotation work, or in M4, which nothing in
either milestone depends on.

## 126. The code-generation fallback is measured before it is treated as a problem

Raised by T136; owner decision (2026-10-13).

T136 found every view's `Generate`, and `UsCoreBloodPressures`'s Coding `Filter` with its 336
higher-order `filter` lambdas, outside whole-stage code generation, so the fallback T096c
describes for the quantity `!=` is not specific to it. No timing has been attributed to the
fallback: T100o's only measurement of it, adding `q != 50 'mg/dL'`, moved a small dataset's best
time from 64 to 70 ms, and both affected views execute faster than the baseline.

_Decision_: a note on T096c to measure the `!=` cost against plans that already fall back, at a
scale where per-row cost shows. No issue is raised for the engine-wide question unless that
measurement shows the fallback matters.

## 127. A file Spark did not name is left in the table rather than failing the write

Raised by the first adversarial review of M4; owner decision (2026-10-13).

An append into a directory whose `<Type>.<ext>` table was assembled by hand, holding a part file
Spark did not name (the shape of the R package's `inst/extdata/parquet/Patient.parquet`), renamed
the new write's files out of the table and then threw `PersistenceError` on the foreign name. The
rows were all written and readable, but the caller was told the write failed, and a retry would
duplicate them. On `main` the rename collision was ignored silently (#2823), so the false error
was M4's.

_Decision_: fixed in M4. `TypeFiles.renameKeepingWriteId` renames only the files Spark named and
leaves any other file in the table, keeping the table, which the source still reads as the type;
it still refuses a table holding no file Spark named. Tests:
`TypeFilesTest.aFileNotNamedBySparkBesideTheWriteIsLeftInTheTable` and
`FileSinkSaveModeTest.appendBesideAHandAssembledTableKeepsEveryRow`, both failing before the fix
with the `PersistenceError` (`r1fix-red.log`), passing after (`r1fix-green.log`).

## 128. The Coding decoder's last-used cache is shared rather than per thread

Raised by SonarCloud on the M4 pull request (rule S5164, a static `ThreadLocal` never removed),
which failed the quality gate's reliability rating; owner decision (2026-10-13).

`CodingDecoder` kept the decoder each thread last used in a static `ThreadLocal`, so rows from
one column skip hashing their schema. The cached values are small and immutable and there is no
point at which to remove them, but the rule fails the gate.

_Decision_: one last-used entry shared by every thread, in an `AtomicReference`, keeping the
identity fast path. Concurrent tasks decoding Coding columns of different schemas replace each
other's entry and fall back to the existing lookup by field names. Rejected: suppressing the rule
in the code, for which the repository has no precedent, or in SonarCloud's interface.

## 129. A file Databricks names is renamed as one Spark names

Raised by the automated review of the M4 pull request; owner decision (2026-10-13).

`TypeFiles.renameKeepingWriteId` recognised only `part-<partitionId>-<writeId>…`. Databricks'
commit protocol names its files `part-<partitionId>-tid-<transactionId>-<writeId>-…`, so a write on
Databricks completed and then failed with "No partition files were found", inviting a retry that
would duplicate the rows, as decision 127 describes. On `main` any file with the extension was
renamed, taking whatever followed the first `-` as its id.

_Decision_: fixed in M4. The pattern admits an optional `tid-<number>-` before the write id, and the
renamed file keeps the partition and write ids, as for a file Spark names. Accepting any name, with
a generated id where none is found, was rejected: it cannot tell a write from the hand-assembled
table that decision 127 leaves in place. The Databricks name is taken from its documented form and
has not been checked against a cluster. Test: `TypeFilesTest.filesNamedByDatabricksKeepTheWriteId`,
failing before the fix with the `PersistenceError`, passing after.

Not fixed: two files of one partition that differ only in the file counter (`-c000`, `-c001`), which
`spark.sql.files.maxRecordsPerFile` produces, are given the same name, and the second rename fails
after the rows are written; on the local file system the rename is refused and the table kept, as
a probe confirmed. On `main` the counter was dropped too, and the collision ignored. It is
scheduled on T046a, with a check of the Databricks name on a cluster at release.

Since fixed, under ticket `01-keep-file-counter-on-rename` (2026-10-14): every file of a partition
after the first keeps its counter in the qualifier, `<Type>.<partId>-<writeId>-c001.<ext>`. The
first, numbered `c000`, keeps the name a partition that is not split is given, so writes that Spark
does not split are named as before. Databricks' task attempt, between the write id and the counter,
is still dropped, so two attempts of one partition would take one name. Test:
`FileSinkSaveModeTest.aPartitionSplitIntoSeveralFilesKeepsEveryRow`, for Parquet and NDJSON,
failing before the fix with the rename error, passing after.

## 130. The save modes find a type's files under a file name that is not only letters

Raised by the automated review of the M4 pull request; owner decision (2026-10-13).

`TypeFiles.list` found a type's existing files through the pattern the file source reads with,
which admits only letters. Under a `fileNameMapper` giving, for example, `Patient_v2`, it found
none, so an overwrite left the earlier files beside the new ones, an error-if-exists write was not
refused and an ignored write was not skipped. On `main` a repeated write took the earlier files'
names; the write ids M4 gives each write made the files accumulate instead.

_Decision_: fixed in M4. The sink matches the file name it was given as it is: a base name that is
the file name, alone or followed by a period and a qualifier holding none. For a name of letters
alone this is the set the reader's pattern gives. The fix makes the save modes correct; it does not
make such files readable, since the file source still reads only names of letters. An append under
such a name now finds the earlier files, so the Parquet sink's layout check applies to them. Tests:
`FileSinkSaveModeTest.overwriteUnderANameNotOnlyLettersReplacesTheEarlierFiles`,
`errorIfExistsUnderANameNotOnlyLettersIsRefused` and
`ignoreUnderANameNotOnlyLettersLeavesTheEarlierFiles`, each for Parquet and NDJSON, failing before
the fix, passing after; `appendUnderANameNotOnlyLettersKeepsTheEarlierFiles` covers the append.

## 131. Only the analyzer's single-child assertion is taken for an absent column

Raised by the automated review of the M4 pull request; owner decision (2026-10-13).

`UnresolvedColumnOrNull` took any `AssertionError` raised while resolving its view column for the
column's absence from a join, and returned a null. An assertion with another cause, a failure in
resolution, was turned into nulls without a trace.

_Decision_: fixed in M4. The assertion is taken for absence only where it is raised from the
analyzer's column resolution (`ColumnResolutionHelper`), which is where Spark 4.0 asserts that the
operator has one child; any other is rethrown. The assertion carries no message, so it is told
apart by where it is raised. `ResolveOrNullTest.viewColumnInJoinConditionFailsTheSingleChildAssertion`
now also pins that it is recognised, so an upgrade of Spark that moves it fails that test. Test:
`ResolveOrNullTest.otherAssertionInResolutionIsNotTakenForAbsence`, failing before the fix, passing
after; `JoinConditionTest` passes unchanged.

## 132. The engine checks for the legacy layout only at detection, and the PoF layout carries a version

Owner decision (2026-10-15).

Ticket 04 built FR-053: a check in traversal that failed a query reaching a legacy-typed column by
a route detection does not cover (detection disabled, a dataset the caller supplies, a dataset
built with the legacy encoders). It worked, but it kept knowledge of the legacy layout in the
engine indefinitely, and it could not be complete: the legacy layout's extensions, kept in a root
`_extension` map keyed by `_fid`, pass it, and once ticket 05 removes their reader an extension
traversal over such data answers empty.

_Decision_: the engine makes no check for the legacy layout beyond detection (FR-037 to FR-040).
Data that bypasses detection is unsupported, the caller owns the consequences, and the result of
evaluating over it is undefined. FR-053 and User Story 7's fifth scenario are withdrawn, ticket 04
is closed unmerged, and ticket 05 removes the normalisation without putting a check in its place.
ADR-0001's consequence promising a loud failure is amended.

Instead, the first line is made exact. Every PoF dataset carries a layout column at its root,
`__layout_v1`: a nullable boolean whose every value is null, recognised by its name and type alone,
so detection still needs only the schema (FR-038). A version this release supports is the PoF
layout, and a higher one is refused as written by a newer release, so a layout change later in the
programme, or after it, is told apart rather than read as though it were this one. The column is
not an annotation: it is derived from nothing, always written, outside the annotation switches,
never pruned by the fitted schema and never read as FHIR content. Field metadata was considered
and rejected, because some Spark expressions drop it and other tools do not write it; a column
survives wherever a column does. The version is in the name rather than the value, because
reading a value would take a Spark job per table, and an empty table has none. See FR-065, FR-066
and ADR-0006; built by ticket 29.

_Addendum (owner, 2026-10-15)_: the layout column is added by ingest, by `FhirReader` and `encode()`
from FHIR JSON or XML, and is otherwise an ordinary column. Sinks write it and sources read it
unchanged; nothing adds it on write or drops it on read. The Parquet on FHIR specification is to be
amended to require it (ticket 30), and its final name and version rule are taken from there. The
column is built in stage 3 (ticket 29), after ingest and egress are rebuilt (ticket 16), so that it is
built once, into the new code, rather than into code stage 3 replaces. Until then the refusal of the
legacy layout rests on the root `id_versioned`, as decision 100 left it. The release is blocked on
ticket 29, so every PoF dataset a release produces carries the column. Existing PoF test data is not
regenerated: unmarked PoF data stays accepted, and that data is its regression test.

## 133. Ingest validates what the layout depends on, fails by default, and reports per value

Owner decision (2026-10-19). Evidence and probes are in `ingress-strictness/README.md`.

Decision 68 settled ingest tolerance in the shape Spark's reader allowed: undescribed or contradicting content is
nulled, one warning per column names it, and there is no failing mode (decision 44, reversed by its addendum). The
probes for ticket 08 showed that this shape decided the policy rather than following from one. The reader cannot
tell `null` from absent. It widens a whole column when one value contradicts it, and records nothing when it
does. It passes a number given for a string through a double. It reports a mismatch per row at best. HAPI, which
9.9.0 used, did not ignore by default either. Its default lenient handler fails the whole parse on an invalid date,
an integer that overflows, malformed base64, or a code outside a required binding it had generated an enum for.
It warns, without a path, for unknown elements and cardinality problems. And it silently coerces a primitive's
JSON type in both of its modes.

_Decision_: ingest is governed by seven principles, recorded in full in the evidence:

1. no data loss on compliant input, with a closed list of exceptions;
2. no invisible loss on any input;
3. a change of encoding is not a loss;
4. fail early;
5. tolerance is explicit and never silent;
6. the same input gives the same outcome;
7. one grammar, validated at ingest, and the engine never fails on a stored value.

The scope of this programme is:

- **Repair `none`.** Only the exact FHIR encoding of the input format is accepted. Repairs that widen a type
  (`widen`) or depend on the value (`narrow`) are follow-ups.
- **The policies `fail`, which is the default, and `drop`.** They apply alike to invalid values and to content
  the definitions do not describe. `keep` is a follow-up.
- **Datatype-level checks wherever the layout or the engine depends on them.**
    - Checked: dates, times and instants (the regex and a successful parse), decimals, the integer family,
      `boolean` and `base64Binary`.
    - Passed through unvalidated: the text-only types. Their regex checks are a follow-up.
    - Never checked: element-level constraints (bindings, minimum cardinality, invariants, profiles). Those are a
      validator's concern.
- **Empty values.** `null`, `{}`, `[]` and `""` are invalid, except a `null` that aligns a repeating primitive with
  its `_x` partner.
- **A `dateTime` or `instant` with a time but no timezone** is invalid, per the regex.
- **`contained`** is dropped with an informational finding and never fails.
- **Findings are data.** Each row carries an opt-in `_findings` column of path, kind and value. A summary from
  `Dataset.observe` reaches the driver during the write.
- **`fail` stops at the first invalid value**, naming the resource, the path and the value. A validate-only
  operation lists every finding.

Storing undescribed content is a follow-up. The direction is typed columns, first from definitions the user
supplies, then optionally from types inferred from the data.

_Consequences_:

- The "ignore, never fail" rule of decisions 44 and 68 is reversed. The decimal path of decision 68 was already
  reopened by OQ-1.
- Failing on content that 9.9.0 and the previous implementation accepted is a behaviour change. It joins the
  changes `contracts/library-api.md` requires a caller to be told about, and the release notes must state it
  with the way to opt into `drop`. SC-008 is unaffected, because no signature changes.
- Codes outside a required binding, which 9.9.0 rejected, now load.
- The engine's date comparisons, which throw on invalid stored text, contradict principle 7 (ticket 31).
- Ticket 08's candidates are measured against this scope.
- OQ-1, FR-063 and ticket 16's acceptance criteria are rewritten once the spike reports, not before.

_Addendum (owner, 2026-10-20)_: the per-value scope above is deferred with the ingest mechanism, and the
interim ingest validates by column type only (decision 134).

_Addendum (owner, 2026-10-21)_: a `dateTime` or `instant` with a time but no timezone is accepted, not invalid.
The shared grammar of principle 7 is lenient here for ingest and for the engine alike, and date search parses
its argument with it too (ticket 31).

_Note (review, 2026-10-21)_: with `fail` deferred, the release does not fail by default, so the release note on
failing and opting into `drop`, in the consequences above, waits for ticket 16.

_Addendum (owner, 2026-10-22)_: #2367 delivers `trust` only, at ingest and in the engine. Under it, behaviour on
non-conformant data is undefined: an error or a silently wrong answer. The modes `strict`, `tolerate` and
`repair`, with findings or silent, and a `validate` operation that collects every violation, are design for a
follow-up GitHub issue, which ticket 26 raises (`ingress-strictness/README.md`, "Modes").

- Principles 2 and 5 are softened: no silent loss unless it is a documented exception or the user has chosen a
  mode that accepts it.
- Principle 7 keeps one grammar, and drops the promise that the engine never fails on a stored value. This
  supersedes decision 134's consequence that the engine must not fail on invalid stored values.
- FR-063's "never silently dropped or coerced" is to be rewritten by the follow-up, to match. Until then it
  carries an interim exception for `trust`, as it does for decision 134's losses.
  _Note (owner, 2026-10-22)_: ticket 37 rewrites FR-063 for ingest now, rather than leaving it to the follow-up.
  Ingest assumes its input is conformant and checks nothing, and reports nothing: where the input is not
  conformant, Spark fails the read or produces a null. Content that is valid FHIR but that the layout does not
  store is a listed exception to FR-016, dropped silently.
- #2367 is not by itself a release. Follow-up issues the release needs, where they arise from this work, are
  raised by ticket 26.
- The round-trip invariant, JSON → PoF → JSON and the same through XML, holds for FHIR that conforms to a given
  definition set, with ingest and egress both using the definitions. Content the definitions do not describe is
  outside it: ticket 34 and the metadata that would preserve its representation become one follow-up issue.

## 134. The ingest mechanism is deferred; the interim is A0 for JSON and `from_xml` for XML

Owner decision (2026-10-20). Evidence is in `spike-08/README.md`, whose "Summary of phase 2" sets the
candidates side by side, and in `xml-native/xml-native.md`.

Ticket 08 measured A0 (HEAD), A+, A-variant and B against decision 133's scope and SC-011. It did not end in a
choice. Which candidate fits depends on requirements the owner has to settle with colleagues first: how much of
decision 133's per-value scope is needed, and how much code the project is willing to own for it. That
consultation must not hold up the rest of the programme, in particular the engine and the annotations.

_Decision_: the choice of ingest mechanism is deferred to a later phase (ticket 16). Until then, ingest and egress
make three simplifying assumptions.

- **JSON stays on A0**, HEAD's route: Spark's reader with an inferred schema, then the generated transform to the
  layout, and `to_json` on egress. A0 was preferred to the original spike (`spike/parquet-on-fhir`), which
  truncates decimals to six places, stores `{}` differently alone and in a batch, and drops `contained`.
- **XML moves off HAPI onto the `from_xml` route**: one document per string, `from_xml`, and a transform
  generated from the definitions, with `to_xml` on egress. It is the route phase 1 prototyped and measured. It
  stores what the JSON route stores, value for value. Bundles leave HAPI too (ticket 32).
- **The losses OQ-1 lists are accepted for now.** They are stated as interim exceptions rather than removed:
    - a decimal passes through a double, on ingest and on egress, so its lexical form, and precision beyond a
      double, are lost;
    - empty values are handled as Spark's reader handles them: `null`, `{}` and `[]` are dropped silently, `""`
      is stored, and an empty structure in a batch can be stored as a present structure holding nothing;
    - validation is by column type, not per value. A contradicting value costs its element for every resource
      read with it. _Amended (owner, 2026-10-22)_ by ticket 37: it is not reported, where this said it was
      reported once per column, as a log line, and ingest no longer checks column types either;
    - an integer out of range and malformed base64 become null without a finding.

_Consequences_:

- Decision 133 stands as the target, but its per-value scope is deferred with the mechanism: the datatype
  checks, the empty-value rule, the `fail` and `drop` policies, the `_findings` column, the `observe` summary
  and the validate-only run. Until ticket 16 lands, ingest neither fails nor reports per value, and principle 6
  does not hold for the contradicting values and empty structures above.
- OQ-1 stays open, with these losses as its interim answer. FR-063 gains an interim exception for them. FR-002,
  FR-016 and FR-019 already defer to OQ-1 and are unchanged.
- Ticket 31 matters more: the engine must not fail on invalid stored values that ingest now lets through.
  _Superseded (owner, 2026-10-22)_ by decision 133's addendum of that date: the engine runs in `trust`, under
  which a query over an invalid stored value has undefined behaviour. That XML read through HAPI in 9.9.0
  refused such a value, and now stores it, is a release note that ticket 28 hands on.
- Data ingested before ticket 16 keeps its losses. If ticket 16 later stores decimals or empty values
  differently, the layout column of ticket 29 is what tells the two apart, and its version is bumped then.
- Ticket 08 closes as a completed spike. Ticket 32 replaces HAPI on the XML and Bundle routes. Ticket 29 adds
  the layout column to that interim ingest, since that is the ingest the release ships. Ticket 16 is rewritten as
  the deferred rework, blocked on the owner's consultation.

_Corrections (review, 2026-10-21)_, against the spike's recorded outputs:

- The spike measured against the pathling-compare bar, which stands in for SC-011. The formal JMH check of
  SC-011 was not run.
- Storing `{}` differently alone and in a batch does not separate the original spike from A0: A0 does it too.
- On A0, `{}` is dropped silently, but `null` and `[]` are dropped with a per-column finding, which describes a
  type contradiction rather than an empty value. In a batch, `[]` can be stored as an empty array as well as
  `{}` as a present structure holding nothing (`spike-08/fixtures/fixtures_run.txt` on `issue/2831-spike-08`).
- The per-column report is one finding per column path, all logged in one warning per read.

_Addendum (owner, 2026-10-21)_, settling what the review of this decision left open:

- **Malformed JSON documents are an interim loss.** On the JSON route, text after the object is ignored, a
  top-level array becomes several resources, and a duplicate key keeps its last value, all silently. XML
  fails the read on its malformed cases. The difference is stated in OQ-1's interim answer and lifted by
  ticket 16, rather than closed in ticket 32.
- **The XML narrative is held to L2** (`xml-native/xml-native.md`): the written document and the source
  parse to equal resources. A narrative the StAX pass cannot handle fails the read, naming the document.
- **JSON bundles** are read by taking each `entry.resource` as raw text, keeping the requested type, and
  running it through the single-resource route. References are resolved afterwards on the typed `Reference`
  columns. This avoids one inference across resource types.
- **XML egress gets a line-delimited sink**, one document per line, that the XML source reads back.
- **The bundle fit's per-type constant is accepted.** `readBundles(type, bundles)` stays per type.
- **Dense mode reads decimals as doubles**, as the fitted route does, so the two modes keep the same interim
  loss.
- Ticket 32 stays one ticket.

_Note (owner, 2026-10-22)_, from ticket 32's review: during the interim, XML keeps a decimal's lexical form,
while JSON still passes it through a double. XML carries every value as text, so the `from_xml` route stores a
decimal's text as it is and writes it back as stored, which is lossless; the first statement above, that the
XML route stores what the JSON route stores value for value, no longer holds for a decimal's text, which now
differs ("5" against "5.0", "1.50" against "1.5"), while its value is the same at a double's precision. Ticket
16's rework need only bring JSON level with XML.

## 135. An annotation is defined once, in `fhir-schema`, for the engine and ingest alike

Owner decision (2026-10-21; part 4 and the resolver in part 1 2026-10-22), for ticket 11 (T063).
Evidence for the dense width is in `dense-annotation-width.md`, and for part 4 in `annotation-pruning.md`.

Decision 84 expected M5's annotation processors to join `au.csiro.pathling.io` as package-private
classes beside the transform, and the tasks placed them in `io.annotation`. Both treat ingest as the
one client. It is not. The engine is the primary consumer of an annotation, and it must be able to
compute the same value on demand wherever the schema lacks it (FR-022), choosing which from the schema
(FR-023). Ingest is the second client: it stores the value so that the engine can read it instead.
`fhirpath` depends on `io` only at test scope, so nothing in `io` can serve the engine, and a
definition there would leave the engine its own copy. That copy exists today, in the engine's
date-boundary UDFs, `QuantityEncoding`'s canonicalisation through `encoders`' `Ucum`, and the cast of a
decimal's text. ADR-0003 names "two implementations that must agree" as the cost of annotations; this
decision removes it rather than testing for it.

_Decision_:

1. **One definition per annotation kind, in `fhir-schema`.** A public, abstract API in
   `au.csiro.pathling.schema.annotation` defines an annotation kind, as the function from the stored
   value of the element it annotates to the annotation's value, and registers and applies the kinds.
   Applying a kind covers both clients: ingest computes it, and the engine reads the stored annotation
   where the schema carries it and computes it otherwise, decided once per schema. `io` and `fhirpath`
   both reach `fhir-schema` at runtime, and it already fixes the annotations' names and order in
   `LayoutFields`. Its prohibition of `spark-sql` leaves `spark-sql-api`, which carries `Column`,
   `functions` and `UserDefinedFunction`, enough for every kind.
    - **The concrete kinds live in a separate package beside the API**, so that where an
      implementation lives can be revisited without touching the API or its clients. Where a kind
      needs a dependency `fhir-schema` lacks, ticket 12 adds it; the quantity kind needs UCUM, which
      `encoders` holds and FR-051 does not let move, so `fhir-schema` gains its own. The engine's
      existing computation moves onto the shared kinds in tickets 12 to 14.
    - **The set of kinds is closed.** The API is public so that other modules can reach it, not as an
      extension point. The public entry points, `PathlingContext` and the annotation step's public
      factory, take a `SchemaConfiguration` alone and always use the built-in kinds. A registry can be
      built from a list of kinds, so that tests can supply stub kinds, but only through a factory those
      entry points never expose. Every kind, a stub included, names the switch that governs it. An
      annotation Pathling does not define is carried, where it is carried at all, as an opaque field
      (part 3), not as a kind.
    - **Order has one source.** Annotations are emitted from the canonical structure's annotation
      entries, whose names and positions `LayoutFields` fixes (part 4). The registry maps an entry to its
      kind; it does not declare an order of its own.
    - **The choice between stored and computed takes a resolver.** Applying a kind takes, as a
      parameter, the means of resolving a field of a structure to the stored field where the schema
      carries it and to a fallback where it does not. The clients learn the schema at different times,
      so each supplies its own. The annotation step knows the schema of the dataset it rebuilds, and
      resolves in Java. The engine builds its columns without a schema and learns presence only when
      Spark analyses the plan, as `ResolveOrNull` does for an element (FR-054), so it resolves with a
      Catalyst expression beside `ResolveOrNull`, under FR-052's carve-out for query-time code, which
      `fhir-schema` may not use (FR-048). The kind, its fields and its switch are one definition either
      way; only the resolution of presence has two implementations. If ticket 9 binds columns to a
      schema, the engine's resolver can become a Java one too.

        _Amended (owner, 2026-11-16, from PR #2877's simplification):_ every stored-or-computed choice
        goes through one method, `AnnotationKind.apply`, which computes the kind and hands the
        container, the field's name and the computed value to an `AnnotationResolver`. The two
        strategies are the two clients'. The engine's is dynamic, resolved when Spark analyses the plan
        (`annotationOrElse` or `resolveOrElse`). Ingest's is static, chosen per node in `Annotator`
        from the schema it observed: the stored field where the container carries it and annotations
        are not recomputed, the computed value otherwise. Only the engine applies `AnnotationKind.read` to the result. Ingest never does,
        so a kept `__numeric` is stored at the type it was found at, not recast.

    - **The toggles govern what the annotation step stores, never what the engine can compute.**

2. **A dense schema annotates every element the definitions describe**, subject to the toggles.
   Annotating only the populated elements cannot be known without seeing every row, which rules out the
   streaming encode ticket 18 restores, and it would make the dense schema depend on the data, which is
   what the dense mode exists to avoid. The width is provisionally about 24% more fields on a dense
   `Observation` without extensions; the measurement is flawed and is redone on ticket 18's cursor
   (`dense-annotation-width.md`). A user who does not want it narrows it with the toggles, and since
   the engine computes what is absent, the choice is between width and speed, never correctness.
3. **Annotating is a step of its own over data in this layout, not part of reading.** Annotations must
   apply to any input in the layout, including Parquet or Delta written without them, so they cannot
   belong to the reader of JSON and XML.
    - **The step is public, in `io`**: it takes a dataset of one resource type in this layout and returns
      it annotated, rebuilding each structure and array to place each annotation where part 4 puts it. The
      kinds stay in `fhir-schema` (part 1); the dataset-level walk is in `io` because it rebuilds rows as
      the transform does, and `fhirpath` does not need it. `FhirReader.of(spark, definitions)` stays as
      decision 84 left it, and the reader produces the layout without annotations.
    - **Its settings are on `SchemaConfiguration`**, recreated in `fhir-schema` beside
      `EncodingConfiguration` rather than on it (FR-051); ticket 18 adds the schema mode to it.
        - One switch per kind, all on by default.
        - **An annotation already present** for a kind that is on is either kept, computing only the
          missing ones (_fill_, the default), or replaced (_recompute_). An annotation is worth having only
          once stored, and recomputing what Pathling's own files already carry would throw that away.
          Recompute is the repair for annotations from a producer that is not trusted. The data cannot
          choose the default, because the layout column says which version of the layout a file follows,
          not who wrote it, and ticket 30 offers that column to other producers.
        - **Any other annotation in the input**, of a kind that is off or a `__` field Pathling does not
          define, is either left out (the default) or kept. The specification permits non-standard
          annotations. One that is kept stays in the structure it was found in, after the fields Pathling
          derives there. A kept field makes a structure differ between datasets as a fitted schema already
          does, and converting to a shape the engine builds, such as System.Quantity, leaves it out.
        - **A Parquet dataset may carry any `__` field (owner, 2026-10-22).** A field whose name begins
          with `__` is layout, not content, so one Pathling does not define does not make a dataset
          non-conformant: level 3 for Parquet, in "Conformance levels" of `ingress-strictness/README.md`,
          compares the schema with the layout the definitions derive apart from such fields. This is the
          rule ticket 35 proposes for the JSON projection, carried from level 2 to level 3. Without it a
          kept annotation would put Pathling's own output outside what `trust` promises. What other extra
          fields are, and where they stand in the levels, is ticket 36.
    - **Where it runs.** `encode` runs it, so that ingest emits the annotations by default (FR-021).
      Writing data that is already stored, to Parquet or Delta, never adds annotations: a user who wants
      them runs the step first. Reading for a query never runs it, because the engine reads a stored
      annotation where the schema has one and computes it otherwise.
    - **Egress never writes an annotation.** Annotations belong to this layout and not to FHIR, so JSON
      and XML carry none. Egress leaves out every `__` field, one Pathling does not define included,
      rather than failing on it as `ResourceTransformer.storedEntry` does today. This is the JSON
      projection's rule that a `__` field is layout and left out, which ticket 35 proposes to the
      specification, applied by Pathling ahead of it. Such a field can never be
      FHIR content, so this takes nothing from the handling of content the definitions do not describe,
      which is the follow-up issue that ticket 26 raises (formerly ticket 34).
    - **Whether the engine trusts a stored annotation** is not a setting of the step. It belongs to the
      engine's modes for stored data. #2367 delivers only `trust`, which takes a stored annotation as
      given (ticket 31); recomputing one instead belongs to the other modes, in the follow-up issue that
      ticket 26 raises.
4. **An annotation lives in the container its element already owns (owner, 2026-10-22).** A
   primitive's annotations are fields of its metadata group `_<element>`, after `id` and `extension`:
   `_birthDate.__start` and `__end`, `_value.__numeric`. A complex element's annotations are fields of
   its own structure, after its elements: `valueQuantity.__canonical` and then `__canonical_exact`. No
   annotation is a field beside its element any more, so the `__<element>_<annotation>` names go.
    - **It follows FHIR's JSON.** FHIR serialises a primitive as its value `x` and an element `_x`
      aligned with it by position, holding everything about the value but the value. An annotation is
      such a thing, so it belongs in `_x`, and a repeating date carries its bounds per position with
      nothing else to keep in step. As siblings, each annotation was a further array to align with `x`,
      and the specification said nothing about repeating annotated elements at all.
    - **It reuses the support for primitive elements entirely.** The engine is expected to process a
      primitive by pairing `x` with `_x` by position, so that ids, extensions and values are handled
      alike for singular and repeating elements. Ticket 11 builds the pairing for annotation fields, and
      ticket 17 extends it to ids and extensions. Annotations are then fields of what that pairing
      already yields: one mechanism serves metadata and annotations, with no resolution or
      alignment of their own. As siblings, the pairing would take one more array per annotation.
    - **A quantity carries its canonical forms.** In its own structure the canonical forms are the
      fields ticket 12 gives the engine's System.Quantity, so a stored quantity decodes by reading its
      structure, and the canonical forms travel with the value through `where()`, unions, arrays and
      lambdas without a handle on the parent. As a sibling, every such operation would have to carry the
      parent to find it again.
    - **The metadata group exists wherever an annotation does,** not only where the source carried an id
      or extensions. What tests for metadata tests for `id` and `extension` inside the group, not for
      the group: the JSON projection omits a group left with only
      `__` fields (ticket 35), and ticket 17's placeholder rules look at its content. Until ticket 17
      stores ids and extensions, the group can be stored for annotations alone. The reader still does not
      emit a group nothing populates (decision 60's addendum); the annotation step adds the group where
      the reader did not emit one, as it must for stored data written without it.
    - **The specification is amended**, by ticket 35. Its sibling rule, its examples and its Quantity
      section change; the Quantity example, whose `__valueQuantity_canonical` copies the Quantity shape
      and contradicts the section's table of `value` and `code`, is corrected with them. Nothing has been
      published in the old placement: no release of Pathling writes annotations. For a while on 2026-10-22 this part was
      reversed to siblings, on the measured read cost and on keeping `_x` to its FHIR meaning. The owner
      restored it: the read cost does not differ through today's engine, and since the engine pairs `x`
      with `_x` rather than testing `_x`, the meaning of `_x` is not at stake.
    - **What is read was measured** (`annotation-pruning.md`), and does not decide between the placements.
      A singular path prunes to the annotation in either. Through the engine today, a path into a
      repeating element reads the whole element, so both read the same below one. Pairing `x` with `_x`
      can name only the fields it needs, `arrays_zip(given, _given.__start)`, and still prune. If the
      engine stops removing nulls before each field read (#2864), siblings would read less in one case:
      a repeating primitive inside a repeating element, as in `name.given`, where `_given` has to be
      flattened before its field is read, and is then read whole. In a dense schema that includes its
      wide `extension`. This was weighed and accepted: the case is narrow, waits on #2864, and costs
      only I/O.
    - **The metadata group does not need testing on its own.** Because the engine pairs `x` with `_x`
      and reads the fields it needs, nothing asks whether `_x` exists. The one place an annotation-only
      group shows is egress, which leaves out the `__` fields and then a group left empty.

_Rejected_: package-private processors in `io`, which the engine cannot reach; `io.annotation` with the
transform's helpers made public, which decision 84 forbids and which has the same reach problem; the
definition in `fhirpath` with `io` depending on it, which inverts the layering and makes a cycle with
`fhirpath`'s test dependency on `io`; a new module between `fhir-schema` and its two clients, which
adds a module to the build order for no gain the separate package does not give; annotating only the
populated elements of a dense schema; the toggles as a configuration of the reader, by an overload of
`FhirReader.of` or by an option of each format's reader, which would leave stored data that was not
ingested by Pathling with no way to be annotated; annotations as siblings of their element, the
specification's placement until now, for the alignments and resolutions part 4 removes, which reads
less only in a case that waits on #2864; a primitive's
annotations in `_x` and a complex element's beside it, which leaves the quantity, the annotation the
engine most needs to carry, the one it cannot; one group of annotations beside each element, which
keeps `_x` to its FHIR meaning at the cost of a second alignment and a second resolution.

_Consequences_:

- The paths of T053 to T055 and T063 to T066 move: the API and the kinds to
  `fhir-schema/src/main/java/au/csiro/pathling/schema/annotation/`, and the test that disabling one kind
  leaves the others alone (T055) to `io`, where it asserts the columns the annotation step emits. `tasks.md` is not
  rewritten; ticket 11 records the move.
- Ticket 11 registers no real kind, so stored output does not change. Tickets 12 to 14 each add one
  kind, and move the engine's own computation of it onto the kind.
- An annotation computed by a UDF at ingest, the quantity's UCUM canonicalisation, is within FR-050: it
  is a Spark UDF over values, not a FHIR object in a per-row plan.
- Under `trust` (decision 133's addendum of 2026-10-22), what the annotation step stores for an invalid
  value is undefined, as is everything else about such a value. Because one definition serves both
  clients, an annotation Pathling stored and the engine's computed fallback still agree on it.
- **Amends decision 121.** The toggles are documented in the Java, Python and R API docs with ticket 11.
  `site/docs/libraries/io/schema.md` keeps its statement that this release writes no annotations until a
  kind exists to write, so the site documentation of the annotations and their toggles moves to ticket 15.
- `data-model.md` said that annotations follow "the fixed order the annotation registry declares". It now
  names `LayoutFields` as the source of that order.
- Ticket 11 moves the annotation entries of the canonical structure, and the names `LayoutFields` gives
  them, to part 4's placement. No kind is registered yet, so no stored output changes.
- R-014's single sibling-resolution mechanism now resolves the metadata group alone. Annotations are
  reached through it for primitives, and through the element's own structure for complex types.
- `data-model.md`, `contracts/storage-layout.md`, `contracts/engine-semantics.md`, the spec's example
  of a key named like an annotation, and tickets 12 to 14 and 17 are reworded to the placement of
  part 4. ADR-0003 is reworded where it says an annotation is stored beside its element.

_Addendum (owner, 2026-10-23)_, from the review of ticket 11. It reverses part 3's rule that any other
annotation in the input is "either left out (the default) or kept", and settles ticket 11's second
review item.

- **Three classes of annotation**, by what can compute or use them:
    1. the kinds the annotation step knows, which it can compute;
    2. the kinds the engine uses, a subset of the first. The engine reads any stored annotation of a kind
       it knows, whatever the switches say;
    3. a `__` field no kind computes where it is found. It cannot be restored once dropped, so it is
       protected.
- **Three switches on `SchemaConfiguration`, all off by default**, through `PathlingContext`, Python and
  R:
    - `recomputeAnnotations`: every annotation of a kind that is on is computed again, rather than only the
      missing ones. _Fill_ stays per schema (ticket 38).
    - `keepUnrequestedAnnotations`: an annotation of a kind that is off is kept, trusting its producer,
      rather than left out.
    - `dropUnknownAnnotations`: an annotation of the third class is left out. It is kept by default. This
      replaces `keepOtherAnnotations`, which dropped both kinds of other annotation by default; it was not
      released, so the rename is free.
- **A missing `x`.** Where the schema carries `_x` but not `x`, `x` is null in every row. An annotation of
  a kind that is on is computed as for a null value, but only where `_x` already carries it: _recompute_
  replaces it with the computed value, and _fill_ keeps it. Neither adds one, so a pruned schema never
  gains a column that can only be null. No conformance rule is added: the specification allows `_x`
  without `x`, and the engine never reads such an annotation, because it pairs an annotation only with a
  value that is not null.
- **`AnnotationKind.compute(value)` stays a function of the value alone.** A kind derived from extensions
  would also take the metadata group, and for a repeating `x` take positions from it.
- **What each setting guarantees.** _Recompute_ makes every annotation of a kind that is on consistent
  with its value, unconditionally, including one stored with the wrong value or the wrong type. _Fill_
  does so only where the input's own annotations were consistent and not null. An unknown annotation that
  is kept passes with its value unchanged, though it may move after the derived fields.
- **The set of kinds stays closed in ticket 11.** An extensible registry, the engine reporting the kinds
  it uses so that the step can be configured from it, and the identity of a kind are a follow-up issue,
  raised by ticket 26.

## 136. A column expression stays unbound to a schema; revisited with extra fields

Owner decision (2026-10-23), ticket 09. Resolves OQ-2.

Three options were weighed for how a FHIRPath or search column relates to the schema it runs over: (a) today's
column, built without a dataset and resolving presence against whatever schema it meets (FR-054, decision 75);
(b) binding at evaluation time; and (c) an unbound expression object, bound by the caller when the dataset is
known.

- **Combining with other SQL filters.** Only (a) yields a plain `Column` before a dataset exists, so a caller can
  combine it freely with other filters, as the server and the library do today. (b) and (c) yield a column only
  once bound.
- **Fragility with joins and the analyzer.** The risk (a) carries was measured and contained. The analyzer gate
  (`t009a-analyzer-gate.md`) found no plan shape that forces the tolerant reference before its child resolves,
  and the join-condition regression (`join-condition-limit.md`) was fixed in M4 by T100k and is pinned by
  `ResolveOrNullTest` and `JoinConditionTest`. What remains is the dropped-column limit and a bare view column
  in a join condition, both recorded there.
- **The public API (SC-008).** `fhirPathToColumn` and `searchToColumn` return a `Column` in Java, Python and R.
  (b) and (c) change that contract.
- **What binding would add.** Validation at bind time, a manifest of the schema an expression requires, and
  messages that name a missing element. None is required by #2367, and `trust` (ticket 31) leaves the engine's
  behaviour on non-conformant data undefined.

_Decision_: (a). A column expression is built without reference to any dataset and decides presence from the
resolved input schema. FR-054 and SC-010 stand as written, and ticket 19's expression parity test applies one
column, built once, to a fitted and to a dense dataset.

_When to revisit_: with the support of extra fields, which the follow-up issue that ticket 26 raises covers.
Content the definitions do not describe may need a schema the column cannot derive from the definitions, such as
user-supplied definitions (D1) or types inferred from the data (D2), and an implementation that needs one may
require the expression to be bound to the dataset or to that schema.

## 137. The quantity carries only the exact canonical annotation

Owner decision (2026-10-26), from the review of ticket 12. Amends decision 46, part 4 of decision 135 as
it applies to the quantity, FR-005 and FR-059.

Decision 46 had a quantity carry two canonical annotations: the specification's `__canonical`, at its
fixed-point `DECIMAL(38,6)`, so that a consumer reading the specification's layout would find it, and
Pathling's `__canonical_exact` after it, because the fixed scale makes quantities differing by orders of
magnitude compare equal and the engine cannot compare on it. Ticket 12 built both, at ingest and in the
engine's System.Quantity. Its review found that nothing reads `__canonical`: the engine reads only
`__canonical_exact`, and no consumer of the specification's form is known. Carrying it cost a field in
every stored quantity, a second canonicalisation per row where an unannotated quantity is returned whole,
and a second UDF call per quantity at ingest, where the step applies a kind once per field.

_Decision_:

- **Ingest stores only `__canonical_exact`.** The quantity kind, `QuantityCanonicalKind`, has one field and
  one computation, so ingest computes it once per quantity. `LayoutFields.CANONICAL_ANNOTATION`, the kind's
  `__canonical` type and its `DECIMAL(38,6)` computation are removed. The FR-021 canonical switch still
  governs the kind.
- **The engine's System.Quantity carries only `__canonical_exact`.** A literal, a conversion, a promoted
  number and a stored quantity taken as a System one fill it as before; nothing fills `__canonical`.
- **The specification's form is no longer offered.** This is acceptable because the Parquet on FHIR
  specification does not require its annotations (ADR-0003): annotations are optional, and the
  specification describes them for interoperability. A consumer that wants the specification's form
  computes it from the value and code, as it must for any data written without annotations.
- **FR-005** now requires one canonical annotation, the exact one with the canonicalised unit, and
  **FR-059** requires the System.Quantity shape to carry it after its elements.

_Consequences_:

- `contracts/storage-layout.md` records a substitution rather than an addition: `__canonical_exact` is
  emitted in place of the specification's annotation, and is replaced by it if the specification adopts a
  magnitude-preserving representation.
- `contracts/engine-semantics.md` and `data-model.md` describe one annotation. The measurements in
  `annotation-pruning.md` named the quantity's annotation `__canonical`; they depend on its placement, not
  its name, and stand.
- Decisions 46 and 135 are not rewritten. Tickets 14, 26 and 35 are updated on `issue/2832`.

## 138. A date's range is stored as INT64 microseconds, and an instant carries it

Owner decision (2026-10-27), from ticket 14's report on the stored type. Amends FR-004 as it applies to the
type and to the types annotated. Evidence: `scripts/ticket-14/` (the footer probe and its output).

The Parquet on FHIR specification gives the range annotations `start` and `end` the `int96` physical type
with the `TIMESTAMP(isAdjustedToUTC=true, unit=MILLIS)` logical type, on `date` and `dateTime`. Ticket 14
found that the combination cannot be written: Parquet allows no logical type on `int96`. Spark, which stores
the annotations as `TimestampType`, writes plain `int96` by default, or `int64` with `TIMESTAMP(MILLIS,true)`
or `TIMESTAMP(MICROS,true)` when `spark.sql.parquet.outputTimestampType` asks for it, and Delta writes the
same. Written at milliseconds, an upper bound such as `1980-12-31T23:59:59.999Z` disagrees with the bound the
engine computes for a literal at microseconds, and `birthDate >= @1980` for a stored `1980` goes from true to
empty, so the stored and the computed range would no longer give the same answers (FR-022).

_Decision_:

- **Pathling's own sessions write `__start` and `__end` as `int64` with
  `TIMESTAMP(isAdjustedToUTC=true, MICROS)`,** on the proleptic Gregorian calendar, Spark 4's default. Spark
  takes the type from the session alone, so the sessions Pathling builds set
  `spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS` beside the Delta settings, once, as they are created:
  Java's default session, Python's managed defaults and R's `pathling_connect`. Java's and Python's
  contexts build a session only where there is none, and take an active (in Java, also a default) session as
  the user's, with its settings as they are: Spark applies a runtime SQL setting given to a builder to a
  session that already exists too, so Java does not use the builder where one does (amended, owner,
  2026-10-28; Java gave an active session the setting before). Pathling never changes a session's settings at
  run time (owner, 2026-10-27).
- **The bounds are the true instants** (owner, 2026-10-28). Pathling gives Spark the bounds, of the annotation
  and of a literal or a search value alike, as `java.time.Instant`, which Spark takes as they are. A
  `java.sql.Timestamp`, as ticket 14 first gave them, is rebased from the Julian calendar in the JVM's time
  zone, so a date before the Gregorian cutover was stored about ten days off the true instant and depended on
  the zone of the JVM that wrote it (`SystemDateTimeCutoverTest`).
- **A session the user supplies keeps its setting, and a write refuses anything but microseconds**
  (amended, owner, 2026-10-28). Where the session is not `TIMESTAMP_MICROS`, a warning is logged once, at
  context creation, and the context still queries: a session that only reads is not refused. The Parquet,
  Delta and catalog sinks throw before writing anything where a dataset to be written holds a timestamp,
  which in the layout is a date's range annotation, naming the setting and how to set it. This holds for
  `INT96`, which would store a type other than the layout's, as for `TIMESTAMP_MILLIS`, whose truncated upper
  bound would change comparisons. It superseded a warning alone, with the annotations stored as the session
  said.
  _Amended (2026-11-16, from PR #2877's third review pass):_ the warning at context creation is logged
  only when range annotations are enabled, since a context that stores none has no timestamp to write.
  _Amended by [spec 2918](../../2918-stored-timestamps/spec.md) (2026-12):_ this bullet is replaced. A session
  the user supplies keeps its setting, and the Parquet, Delta and catalog sinks write the bounds from a copy of
  it at microseconds, so they are stored as `int64` `TIMESTAMP(isAdjustedToUTC=true, MICROS)` from any
  session. The refusal and the warning at context creation are removed. This is consistent with the rule that
  Pathling never changes a session's settings at run time, because the copy is a different session from the
  user's.
- **An `instant` carries the range annotations,** as `date` and `dateTime` do. It compares as a dateTime.
- **This is a deviation from the specification,** recorded in `contracts/storage-layout.md`, lasting until the
  specification is amended. An amendment proposing `int64` `TIMESTAMP(isAdjustedToUTC=true, MICROS)`, the
  proleptic Gregorian calendar and `instant` is drafted with ticket 14 and raised after the owner's review.

_Rejected_:

- **A writer option.** Spark ignores `spark.sql.parquet.outputTimestampType`, `outputTimestampType` and
  `parquet.outputTimestampType` as options of a Parquet or a Delta write, which still write `int96`
  (`scripts/ticket-14/OptionProbeTest.java`).
- **Setting it around each write**, as ticket 14 first built it. It changes the user's session at run time,
  and races: a query on another thread of the session takes the setting while a write runs, and two writes at
  once can restore it under each other.
- **`TIMESTAMP_NTZ`.** It writes `isAdjustedToUTC=false`, and forces every Delta table to reader version 3
  and writer version 7 with the `timestampNtz` feature (probed by the coordinator with Delta 4.0.0). Comparing
  it with a `TIMESTAMP` shifts it by the session's time zone.
- **`INT96`**, Spark's default. It never gets statistics or predicate pushdown. _Measured later
  (2026-11-03, `annotations-design-pushdown.md`): `INT96` writes no min/max statistics, so no row group is
  skipped, although `PushedFilters` still lists the predicate as for `TIMESTAMP_MICROS`. The rejection
  stands; only the rows scanned show it._

_Consequences_:

- Annotations are optional (ADR-0003), so a reader of the specification's type that finds another computes the
  range from the element.
- **The server** builds its own session (`Spark.java`) and writes Delta itself (`UpdateExecutor`,
  `DeleteExecutor`, `SchemaMigrator`). When it moves to this runtime, `Spark.java` should add
  `spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS`, which covers those writes too. `server/` is not
  changed with ticket 14; the change is noted on the server's migration issue, #2837 ([comment](https://github.com/aehrc/pathling/issues/2837#issuecomment-6459415645), owner,
  2026-10-28).

## 139. A difference in how a type's values are represented is not a column representation

Owner decision (2026-10-27), from ticket 14's review, which replaced `DateRangeRepresentation`. Ticket 14
implements it for dates; ticket 17 is bound by it.

A subclass of `ColumnRepresentation` that marks values of one type as represented differently, as
`DecimalRepresentation` did until `8cf5363773` and `DateRangeRepresentation` did in ticket 14's first
implementation, does not survive every operation: an operation that builds a new representation from a
column, such as a `map` or a `transform`, builds the default one, and the difference is silently lost.
`DefaultRepresentation`'s purpose is to unify singular and repeating columns, not to carry a type's form.

_Decision_:

- **The type-specific logic lives in the collection classes,** and the values a collection holds have one
  form whatever operation produced them.
- **A FHIR primitive is converted to its System form at traversal,** as a FHIR decimal is converted to a
  System decimal, until the engine reads primitive metadata (ticket 17). A date and a dateTime are traversed
  as a System date: a structure of its text and its range, the stored range annotations where the schema
  carries them and computed otherwise.
- **A collection whose engine form differs from the form a caller is given** overrides
  `Collection.getOutputColumn()`, which the readers of results use: a date is given as its text.

_Not taken now_:

- **A representation carrying a value column beside a metadata column** for every primitive. It would widen
  `DefaultRepresentation`'s purpose. Ticket 17, which needs `x` paired with `_x` to filter on a primitive's
  extensions, decides that pairing under this decision.

## 140. The engine relies on Spark's optimiser, and does not shape elements by use

Owner decisions (2026-11-04), from the annotations design (`design/annotations-in-the-engine.md`). The full
record, with the options weighed and every step, is `annotations-decision-record.md` (rows P0 and L1).
Evidence: `annotations-design-rewrites-layer1.md`, `annotations-design-spark-4-3-upstream-pruning.md`,
`annotations-design-lambda-pruning-rule.md`.

_Decision_:

- **P0: leverage the SQL engine's own optimiser as much as possible.** The planner emits plan shapes that
  Spark can prune and push down. It does no FHIRPath-level analysis of which fields an expression uses.
  This is strongly preferred, not absolute.
- **L1, building an element from only the fields an expression uses, is not built now.** The extra reads it
  would avoid are accepted. The engine waits for upstream Spark (SPARK-34956 for multi-field and `Inline`),
  with Pathling's own optimiser rule (decision 143) as the fallback. The measurement that L1 would close
  views on Spark 4.3 and later stays on file in `annotations-design-rewrites-layer1.md`.

## 141. A primitive's engine element carries its value and its named annotations

Owner decisions (2026-11-04). Record rows D2 and D14. Evidence: `annotations-design-singular-meta-pruning.md`.

_Decision_:

- **D2: the element is the value plus the named annotation fields that are stored.** It does not carry the
  raw `_x` group. On 1M Patients, the raw group read 182.4 MB against 17.6 MB for the named fields. Because
  L1 is not built (decision 140), the element's content is fixed, not chosen per expression.
- **D14: a primitive's `id` and `extension` are behind a switch, off by default.** When it is off, the engine
  behaves as if `_x.id` and `_x.extension` were absent from the JSON: navigating to them gives empty, not an
  error. When it is on, every element carries them, at a cost only to the users who opt in. Annotations are
  never switched off.

_Consequences_: `design/annotations-in-the-engine.md` §4.1 and §4.2 still describe `meta` as the raw stored
`_x` element, and are to be brought in line.

## 142. How a primitive converts, merges and leaves the engine

Owner acceptance (2026-11-04) of rules that follow from decision 141. Record rows D8, D9 and D10.

_Decision_:

- **D8: FHIR to System conversion keeps the stored annotation fields** and drops `id` and `extension`
  (`resolve_or_none`). It computes nothing.

    _Clarified (2026-11-09, review gap G-G2): it computes no annotation._ The System value itself may need
    computing: a decimal, or a quantity's `value`, becomes `numeric(e)`, the stored `__numeric` or else the
    parsed text, as a deferred expression evaluated only where the value is read.

    _Confirmed (owner, 2026-11-12, decision 153):_ converting a stored quantity computes no canonical
    annotation either. Ticket 50 had briefly computed it from the stored text at conversion, as an
    exception to D8 (owner, 2026-11-11); that exception is withdrawn.

- **D9: merging different shapes intersects the annotations.** A merge keeps only the annotation fields
  every operand has; the rest are computed on demand. With D14 on, `id` and `extension` are unioned for a
  FHIR result, because they take part in deduplication.
- **D10: a primitive leaves the engine as its value only,** in views and `$fhirpath`, in both D14 modes. Its
  extensions leave only through an explicit `extension()`.

_Amended (owner, 2026-11-06): this holds for `$fhirpath` on the server too._ A FHIR primitive in a typed
`Parameters` result carries its value only, as every other external output does; extensions come back only
through an explicit `extension()`. This closes question 2 of `design/annotations-in-the-engine.md` §6.

## 143. Pruning on the PoF layout comes from the plan's shape; Pathling's own rule is a separate experiment

Owner decisions (2026-11-04), amended 2026-11-05. Record rows L2 and D3. Evidence:
`annotations-design-rewrites-layer1.md`, `annotations-design-pairing-shapes.md`,
`annotations-design-project-before-generate.md`, `annotations-design-project-before-generate-databricks.md`,
`annotations-design-lambda-pruning-rule.md`, `annotations-design-lambda-pruning-databricks.md`,
`spark-4-3-compatibility.md`.

_Decision_:

- **L2: the engine emits shapes that Spark prunes.** It computes first, then generates; it rewrites
  existence tests (`exists()`, `count()` and multi-column `where`) into the forms checked as (a); and it pairs
  `x` with `_x` as `arrays_zip` of the extracted leaves (pairing shape (c)), with `coalesce(x, array())`
  guards on extracted arrays and never around `transform`. Tests assert the plan's shape and equal results,
  in CI on Spark 4.0.2, and assert the read schema once Pathling builds on Spark 4.3 or later.
- **Known exceptions:** a singular annotated output reads its annotations; `period.start` reads `_start`;
  a repeating primitive below a repeating parent reads `_x` whole (about 16x, on Spark 4.3); Spark 4.0 to 4.2
  and Databricks Runtime 17.3 prune nothing inside lambdas.
- **D3b, Pathling's own optimiser rule, is not a remedy for H1** (owner, 2026-11-05). It is a separate
  optimisation experiment, tried regardless, as a bonus (ticket 26 on `issue/2832`). A regression against
  10.x in the benchmark (ticket 10) is investigated and fixed in 11 itself. This supersedes the trigger
  recorded on 2026-11-04 and its update of 2026-11-05 ("an H1 breach on Spark 4.1").
- **D3c is rejected,** under P0.

_Amendment (owner, 2026-11-12, ticket 51)_: compute-first is not emitted until Pathling builds on a Spark
that prunes through it. On Spark 4.0.2 it prunes nothing, and it makes Spark infer a filter that evaluates a
view's whole result twice more per row. The existence forms and the pairing are emitted. See design §8.

_Consequences_: release 11 follows the latest Databricks LTS runtime, most likely Databricks Runtime 18 LTS
on Spark 4.1 (GitHub #2879). Nothing was measured on Spark 4.1; by analogy to 4.0.2, where these shapes
prune 4 of 26 spike views, they are expected to prune little there.

## 144. A date-bound filter keeps a plain superset conjunct for pushdown

Owner decision (2026-11-03). Record row D11. Evidence: `annotations-design-pushdown.md`.

_Decision_: a comparison that is empty where it cannot compare is emitted beside a plain superset conjunct
over the stored column, such as `CASE WHEN canCompare THEN start >= ts END AND __end >= ts`. Spark pushes the
plain conjunct and keeps the `CASE` as a residual filter, so the answer is unchanged and row groups are
skipped. Grouped and flat placements of the bounds skip alike.

## 145. Shared annotation computation is memoised, not grouped

Owner decision. Record row D7. Evidence: `annotations-design-memoisation.md`.

_Decision_: each annotation is its own scalar computation over a memoised parse, in a least-recently-used
cache per thread, rather than grouped so that one parse serves several annotations. Grouping would let the
computation decide the layout (ticket 42). The cache size is an implementation detail.

## 146. One stored layout, read through named accessors

Owner decision (2026-11-04). Record row D12. Evidence: `annotations-design-zipped-layout.md`,
`annotations-design-cached-source.md`.

_Decision_: release one layout, the PoF layout, read through named value and annotation accessors at
traversal, as today. There is no work now on a pre-zipped internal form or on consolidating the seam; no
performance difference was shown. The zipped layout is proposed to the specification's owner as an
alternative PoF storage layout (decision 149).

## 147. A System decimal is a number, and a stored decimal's text reaches views only

Owner decisions (2026-11-04 and 2026-11-05). Record row D13 and items 6 and 6b. Amends nothing in force;
ticket 16 carries the output change.

_Decision_:

- **System.Decimal is the number only,** `DECIMAL(38,6)`. Its text is not kept as an annotation. A FHIR
  decimal's element keeps its stored text as `value`, with `__numeric` beside it.
- **Stored and computed decimals are told apart by type,** from the collection's definition, as Quantity
  already does: a traversed `valueDecimal` is stored; a literal, arithmetic, `toDecimal()` and integer
  promotion are computed; `where`, `first` and `distinct` keep the definition; a union is stored only if
  every operand is. Keys and comparisons stay numeric, so `1.0 = 1.00` is true. The detection is built now.
- **Output, by path.** A view column is already a string, the `DECIMAL(38,6)` value as text with trailing
  zeros trimmed (decision 76, as amended). Once ticket 16 keeps a decimal's lexical form, a stored decimal is
  output in a view as its stored text; the column stays a string and only values change. `toString()` on a
  stored decimal returns its text. `fhirPathToColumn` and `$fhirpath` stay `DECIMAL(38,6)` for every
  decimal (owner, 2026-11-05); what they return is ticket 40's to specify.

_Correction_: the decision record first rested on "a view outputs a decimal as `DECIMAL(38,6)`", taken from
ticket 41's documentation. The code never did; see ticket 41's comment of 2026-11-05.

## 148. Presence-driven algorithm choice is deferred

Owner decision (2026-11-04), clarified 2026-11-05. Record row P1.

_Decision_: an algorithm chosen per row by which annotations are present (for example, a string-hash
accelerator) is deferred until such an annotation is proposed. The owner's clarification: it can be handled
per System type, by the fields each type requires. In System types these are first-class fields, not
annotations: System.Date requires `__start` and `__end`; System.String may have an optional `__hash`.
Conversion from FHIR fills a required field from the stored annotation, or computes it, and sets an
optional one to null when nothing is stored. This departs from decision 142's D8, and the follow-up issue
must reconcile the two. To be raised as a follow-up issue through ticket 26.

_Amended (owner, 2026-11-06): conversion computes nothing, and D8 (decision 142) holds._ A required field
of a System type, such as System.Date's `__start` and `__end`, is computed only where an operation reads it,
through the `resolve_or_else` accessor. This answers the first open point of the suggestion
(`design/annotations-in-the-engine.md` §4.2) and withdraws the departure from D8 noted above. P1 itself stays
deferred, and the System-type fields remain a suggestion.

## 149. Recommended storage layout, awaiting the specification's owner

Not a decision. These are Pathling's recommendations to the owner of the Parquet on FHIR specification, who
decides them (ticket 46). The engine is designed against them meanwhile (owner, 2026-11-05). Record rows
D4, D5 and D6. Evidence: `annotations-layout-assessment.md`, `annotations-design-zipped-layout.md`,
`annotations-design-quantity-root.md`, `annotations-design-d3a-complex-sketch.md`,
`scripts/annotations-design/`.

_Recommended_:

- **D4, where annotations are stored: inside `_x`,** as fields after `id` and `extension`. On format alone
  it is practically tied with a sibling `__x`; parent-level is third; zipped is last, because a value-only
  read below a repeating parent costs about 79x on every Spark version measured, with no known fix. Inside
  `_x` costs about 14x for an annotation read below a repeating parent, which on Spark 4.3 only a custom rule
  is expected to fix.
- **D5: flat annotation fields,** not grouped. No measured difference.
- **D6, the quantity's canonical form: a flat code and an exact value,** optionally with a fixed-scale value
  beside it for row-group skipping. Proposed with it: two equal quantities SHALL have byte-equal canonical
  values, which makes stripping trailing zeros on the canonical path a Pathling release requirement.
  Stripping stops at the decimal point: the exact value's scale is never negative
  (`FlexiDecimal.normalize`; _since 2026-11-16 the rule lives in `utilities`' `ExactDecimal.normalize`,
  to which `FlexiDecimal` delegates_),
  so 72.50 kg is `{72500, 0}`, not `{725, -2}`.

_Pathling's own write (owner decision, 2026-11-06):_ Pathling writes the exact form only,
`__canonical_code` and `__canonical_value_exact`, and not the fixed-scale `__canonical_value`, as decision
137 already has it. A fixed-scale value would let a quantity comparison skip row groups through a plain
superset conjunct, as decision 144 does for dates; it is a candidate under "Profiling and optimising query
performance" in ticket 26. This closes question 4 of `design/annotations-in-the-engine.md` §6. The layout
itself stays the specification's owner's call.

## 150. A complex System value has only the fields a literal can set

Owner decision (2026-11-06). Amends FR-059 and the System.Quantity shape of decision 137 and ticket 12.
Design: `design/annotations-in-the-engine.md` §4.2.

_Decision_:

- **The rule.** A System type carries the fields its literal can set, and annotations derived from them.
  No other field.
- **System.Quantity is `{value, unit, code, system}`.**
    - The literal sets each of them, `system` implicitly: a quoted unit is UCUM, a calendar keyword is a
      calendar duration, and no unit is UCUM `'1'`.
    - `unit` is kept beside `code` because it is the unit as written (`days` against `day`), and the
      exact-unit match reads it.
    - `value` is a System.Decimal, a bare `DECIMAL(38,6)` (D13, decision 147), with no `_value` group
      (owner, 2026-11-06).
    - `id` and `comparator` are dropped. A FHIR quantity with a comparator already has no System form.
- **A System.Quantity's annotations are lazy.** `__canonical_code` and `__canonical_value_exact` are
  carried where available without computing: stored, on conversion from FHIR, or constant, for a literal.
  Otherwise an accessor computes them where an operation reads them. They are not always filled, as FR-059
  had it, which brings Quantity in line with D8 (decision 142) and with dates. There is no `__numeric`; the
  value is the number.
- **The canonical form comes from the most exact source,** never from the converted decimal: for stored
  data, the stored annotation or else the stored text, resolved by the comparison's accessor on the FHIR
  operand; for a literal, its text at plan time; for arithmetic, the decimal value. A merge of a FHIR
  quantity with a System one that loses the stored canonical fields computes it from the decimal, which
  differs only beyond six fractional digits, as for every System.Decimal.

    _Superseded (owner, 2026-11-12, decision 153):_ the canonical form is a function of the System.Decimal
    value and the unit, for stored data, literals and arithmetic alike, so there is no more exact source.

- **System.Coding is `{system, code, version, display, userSelected}`.** `id` is dropped; the literal
  builder emits it as null today.

_Amended (owner, 2026-11-10), from review gap G-G8:_ a System.Quantity returned to a caller as a column
has its content fields only, `{value, unit, code, system}`. Its canonical annotations, present only where
available (decision 152), would otherwise make the returned shape depend on the data. This reverses the
owner decision of 2026-10-26 in ticket 12, which kept the annotation on a returned quantity, and is
marked for review in ticket 40.

## 151. What `=`, `distinct()` and `|` compare

Owner decision (2026-11-09), from review finding R1 of the annotations design. Replaces C10 of
`evidence/annotations-decision-record.md` (C10a, and C10b, which is not adopted). Design:
`design/annotations-in-the-engine.md` §4.4.

The engine holds a FHIR primitive as `struct(value, meta)` and a complex FHIR value as the stored struct.
Spark's own equality over either, as `array_distinct` and `array_union` apply it in `CombiningLogic` and
`Collection`, would compare stored annotations, including those of another producer. Equal values could
then compare unequal.

_Decision_:

- **A comparison key is defined by the type.** `=`, `distinct()` and a union's deduplication compare keys,
  never the element struct as such. An annotation enters a key only through its accessor, as a copy of what
  the value determines.
- **FHIR primitives compare as if converted to their System types.** The conversion may be skipped where the
  result is the same, so the comparison may read the FHIR value directly.
- **FHIR Quantity and FHIR Coding compare as if converted to their System types,** in `=`, `distinct()` and
  a union's deduplication. A union still returns the FHIR elements, deduplicated by System equality, with the
  first occurrence kept. This matches main: `QuantityComparator` and `CodingEquality` ignore `id` and
  `extension`.
- **Quantity keeps main's semantics:**
    - Precision is main's. The comparison does not round to `DECIMAL(38,6)`. _Amended (owner, 2026-11-12,
      decision 153): a UCUM quantity is compared by its canonical form, which is now computed from its
      `DECIMAL(38,6)` value._
    - A quantity with a comparator has no System form, so a comparison involving one is empty.
    - UCUM against non-UCUM is empty. So is a System quantity with a calendar unit against a non-UCUM FHIR
      quantity.
    - Two non-UCUM FHIR quantities compare their values where `code` and `system` are identical, and are
      otherwise empty. A null `system` never matches, so two such quantities without a system are empty under
      `=` and are both kept by `distinct()` and `|`.
- **Other complex FHIR types compare as the element struct.** Their nested primitives are still in the
  stored layout: a plain value beside its stored `_x`.
    - The struct keeps the annotations the engine recognises, because the value determines them. This assumes
      `trust`, under which a stored annotation agrees with its value, and an annotation step that fills a whole
      dataset or none of it. Per-row fill (ticket 38), or a mode stricter than `trust`, would require them to be
      stripped as well.
    - Another producer's `__` fields are stripped at every depth, by a projection generated from the schema at
      plan time. In data Pathling wrote there are none, and the projection does nothing.
    - Nested primitive `id` and `extension` stay in the struct, as on main.
- **Primitive `id` and `extension` do not take part.** A top-level primitive compares by its System value
  only, whatever the setting of the switch (D14, decision 141). C10b's fhirpath.js semantics are deferred.
- **A key is computed once per operation.** Deduplication pairs each element with its key, then deduplicates
  on the key, keeping the first element. A cache that lasts across operations is a candidate under
  "Profiling and optimising query performance" in ticket 26.
- **Deferred to the equality review in ticket 26,** with main's behaviour kept meanwhile:
    - primitive `id` and `extension`, at the top level and nested;
    - option C: FHIR quantities without a System form (non-UCUM, with a comparator, or without a system)
      compared structurally, as complex elements, as the FHIR binding implies and fhirpath.js does;
    - nested-primitive deviations inside complex types, such as decimal scale and partial dates;
    - moving the copied fhirpath.js cases from 3.16.4 to 5.1.0.

## 152. Every engine value is one flat struct: content fields and `__` annotation fields

Owner decision (2026-11-09), from review finding R6 of the annotations design. Amends the element form of
decision 141 (D2) and the System shapes of decisions 142 and 150. Design:
`design/annotations-in-the-engine.md` §4.1–§4.4.

The design held a primitive as `struct(value, meta)` and a System value as `struct(value, ann)`, with the
annotations in a group, while a FHIR Quantity carries its canonical fields flat on the stored struct
(§4.7). Accessors and conversion therefore read `meta` for one and the struct itself for the other.

_Decision_:

- **The rule.** An engine value's plain fields are its content, and its `__` fields are its annotations,
  all at one level. This is the stored layout's rule (§4.7) applied to the engine.
- **A FHIR primitive is `struct(value, <annotation fields>)`.** The annotation fields are the named stored
  fields of `_x` that the schema has (D2): `__start` and `__end` for a date, dateTime or instant, and
  `__numeric` for a decimal. With the switch on (D14), `id` and `extension` are content fields beside
  `value`. They are still read by name, never as the raw `_x`, so pruning is unchanged.
- **The shape is fixed by the type and the switch, not by the data.** A type with an annotation kind is
  always a struct, so a date over unannotated data is `struct(value)`. A type with no annotation kind,
  with the switch off, is the bare value, as a string is today. This settles the shape of an empty `meta`
  or `ann`.
- **A System value follows the same rule.** System.Date, DateTime and Instant are `struct(value, ...)` with
  the annotation fields available without computing. System.Quantity is `{value, unit, code, system}`
  plus its available `__canonical_code` and `__canonical_value_exact`, flat. System.Decimal, String,
  Integer, Boolean, Time and Coding are unchanged.
- **One accessor and one conversion for every type.** An accessor reads the element itself:
  `resolve_or_else(e, "__start", date_start(e.value))`, and for a FHIR or System quantity
  `resolve_or_else(e, "__canonical_code", ...)`. Conversion from FHIR to System is
  `resolve_or_none(e, [annotation fields])` plus the System type's content fields; it drops `id`,
  `extension` and any other content the System type lacks, and computes nothing (D8).
- **Any operation that converts a FHIR value before it is compared keeps the annotation fields it has.**
  A merge, `toQuantity()` or another function that accepts System types: where the stored field is
  absent, the value's text is gone, and the accessor computes from the converted value. For a quantity,
  that is the `DECIMAL(38,6)` value, which differs only beyond six fractional digits. This generalises
  decision 150's sentence on merges. _Amended (owner, 2026-11-12, decision 153): for a quantity there is
  no difference left, because the canonical form is computed from the `DECIMAL(38,6)` value everywhere,
  ingest included._
- **A comparison key strips the `__` fields** of every type alike (decision 151); for a primitive, the
  key is its System value.

_Consequences_: §4.1–§4.5 and §8 of the design, and §3–§5 of `design/annotations-by-example.md`, are
brought in line. No code was written against `meta`; the accessor prototype (order of work, step 6) uses
this form.

## 153. A quantity's canonical form is a function of its System.Decimal value

Owner decision (2026-11-12), from the review of ticket 50, Decimals and System.Quantity in the engine.
Amends decisions 142 (D8), 150, 151 and 152. Design: `design/annotations-in-the-engine.md` §4.1–§4.2,
`design/annotations-by-example.md` §3–§5.

Ticket 50 made System.Decimal a bare `DECIMAL(38,6)` while a stored decimal keeps its text. Ingest
computed `__canonical_code` and `__canonical_value_exact` from the full stored text, and the engine from
the text or, once converted, from the decimal. A stored `1.0000001 g` then compared differently over
annotated and unannotated data, and before and after a merge. Ticket 50's first answer (owner,
2026-11-11) computed the canonical form from the stored text at conversion, as an exception to D8. This
decision replaces it.

_Decision_:

- **The governing rule (owner, 2026-11-12): every computation operates on the System.Decimal value, at
  `DECIMAL(38,6)`, comparison included.** Values with more than six fractional digits are rare (the
  specification already says so), and the scale will move to eight under aehrc/pathling#2893, Consider 8
  fractional digits for System.Decimal; everything follows the one scale. A value outside the supported
  range is not available (null) for computation and wherever it is used as a System.Decimal. The rest of
  this decision applies the rule.
- **The canonical form is computed from the quantity's System.Decimal value and its unit,** at ingest and
  in the engine. The value is the quantity's `value` rounded half up to `DECIMAL(38,6)`, as the engine
  decodes it: the stored `__numeric` where there is one, else the stored text decoded, which gives the
  same number. Digits of a stored text beyond that scale take no part, so a stored `0.1234567 g`
  canonicalises to 0.123457 g and `1.0000001 g` to 1 g.
- **A literal canonicalises from its value rounded the same way,** so that its value and its canonical
  form always agree. A known limitation: `0.000000001 's'` is 0 s, so `1 'ns' = 0.000000001 's'` is
  false, though `1 'ns'` itself canonicalises to exactly 0.000000001 s.
- **`__canonical_value_exact` only keeps canonicalisation from losing digits.** `1 ns` is
  0.000000001 s, not 0 s. It does not preserve digits of the stored text beyond scale 6.
- **A value the System.Decimal cannot hold has no canonical form,** even where its canonical form would
  fit, such as `1.0E33 g`. As with any such decimal (ticket 50, owner, 2026-11-11), the quantity's value
  is absent, so the quantity has no System form: it converts to null, is not compared, and formats and
  converts to no unit, so `toString()` of it is empty.
- **A unit conversion converts the System.Decimal value (owner, 2026-11-12).** `toQuantity(unit)` and
  `convertsToQuantity(unit)` convert a stored quantity's `DECIMAL(38,6)` value, not its stored text, so a
  stored `1.0000001 g` converts to 1000 mg, and a stored `0.0000005 g`, which is 0.000001 g, converts to
  0.001 mg. Ticket 50's earlier conversion from the stored text is withdrawn. A quantity whose value is
  out of range converts to nothing, and `convertsToQuantity` of it is false. Only `toString()` gives the
  stored text.
- **A number or quantity search takes its search value as a System.Decimal too.** It is rounded the same
  way before it is used: for a number search, and for a quantity search without a UCUM system, the
  implicit range of `eq` and `ne` is that of the rounded value, so `eq0.0000002` searches as
  `eq0.000000`; under `gt`, `ge`, `lt` and `le` the rounded value is compared. A UCUM quantity search
  canonicalises the rounded value and compares canonical forms exactly, under `eq` and `ne` too, with no
  implicit range (wording corrected, owner, 2026-11-12; that it should use the range is a follow-up in
  ticket 26). A boundary of a range beyond the System.Decimal's range bounds nothing, so the largest
  value it holds is still found, and a range's half-unit is computed from the value's digits exactly. Owner decisions on the questions this raised
  (2026-11-12):
    - **A search value outside the range matches nothing, under every prefix, `ne` included,** because a
      comparison with a value that is not available is not made.
    - **An integer element's search rounds its search value too,** before the integer rule for `eq` and
      `ne` applies, so `eq1.0000001` finds the integer 1, `eq1.0000005` (1.000001) finds no integer, and
      an out-of-range value matches nothing.
    - **A quantity search value is rounded before it is canonicalised,** as written in its own unit, so
      `eq0.0002|…|mg`, exactly 0.0000002 g, does not find a stored `0.0000002 g`, which is 0 g.
- **Conversion computes no annotation again (D8).** A converted stored quantity carries the canonical
  fields its schema has, and otherwise none; the accessor computes them where they are read, from the
  System.Decimal value. Because ingest and the engine compute the same function, annotated and
  unannotated data give the same answers, and the cost of computing at conversion leaves the candidates
  for #2889, Profiling and optimising query performance.
- **The canonical form follows the System.Decimal's scale.** aehrc/pathling#2893 would move it too, and
  with it the stored annotations of values with more than six fractional digits.

_Built_: `DecimalNumericKind.decodeValue` decodes a known number as `DecimalNumericKind.decode` does in
the plan. `QuantityCanonicalKind` canonicalises the decoded value, and so do a literal and a quantity
search value, so ingest, the engine's fallback, literals and search agree by construction.
`NumericMatchingSupport.systemValue` takes a search value the same way. The element of a search is a
System.Decimal, which holds only multiples of 0.000001, so a range boundary with more fractional
digits, such as the 0.0000005 either side of a six-digit value, is raised to the next such multiple:
the range keeps the same values, and Spark does not widen the comparison to a scale at which a value
with 32 integer digits no longer fits.

## 154. Primitive metadata is always on

Owner decision (2026-11-13), in the discussion of ticket 54 (Primitive metadata in the conformance
baselines and the default build, now Primitive metadata always on). Amends decision 141 (D14).
Design: `design/annotations-in-the-engine.md`, amendment of 2026-11-13.

Ticket 52 (Primitive metadata in the engine) read a primitive's `id` and `extension` behind a switch, off by
default. Run with the switch forced on, the engine suite failed in Search and in tests that read the
engine's raw form: if the build cannot pass with it on, support for primitive metadata is not complete.

_Decision_:

- **One mode, on.** The switch is removed from the code: `FhirpathConfiguration.readPrimitiveMetadata`,
  `PathlingContext.Builder.readPrimitiveMetadata` and `isReadPrimitiveMetadata` (never released), and the
  four-argument `FhirViewExecutor` constructor. An optional off switch is ticket 55 (Optional switch to
  skip reading primitive metadata), to triage in stage 5.
- **A primitive leaves the engine as its bare value.** The structure of value, `id` and `extension` is the
  form of evaluation only, so that they can be navigated; it is converted by `toEngineForm()` wherever a
  value is handed on, and is kept only where the expression ends in `id` or `extension`. Search converts a
  wrapped primitive and leaves a stored quantity as held, whose matcher reads its stored annotations.
- **The full build passes in that mode**, including Search, Python and R, and the 18 fhirpath.js
  exclusions that primitive metadata resolves are removed. The tests that read the raw form move to the
  output form (approved by the owner for the Search and higher-level tests, 2026-11-13).
- **Server exposure is out of scope.**

## 155. `unsignedInt` and `positiveInt` are stored as signed `INT32`

Owner decision (2026-11-16), on pof-main's recommendation, recording a deviation that stage 4 built
without recording it. Section 14 of `upstream-amendments-draft.md` found it; ticket 15 (Test that
annotation use is decided from the schema, and document annotations) records it.

The specification's "Primitive elements" table gives `integer` as `INT32` with `INT(32, true)`, and
`unsignedInt` and `positiveInt` as `INT32` with `INT(32, false)`. Pathling stores all three as Spark's
`IntegerType`, a signed `INT32` (`data-model.md`; decision 68: "`unsignedInt` and `positiveInt` accept
`LongType` and store `IntegerType`"). Spark has no unsigned 32-bit type, so it cannot write
`INT(32, false)`.

_Decision_:

- **The deviation stands and is recorded**, in `contracts/storage-layout.md` and FR-001. The FHIR R4
  range of `unsignedInt` (0 to 2,147,483,647) and of `positiveInt` (1 to 2,147,483,647) fits a signed
  `INT32`, so no value is lost.
- **It is raised upstream** with section 14, proposing that the specification allow a signed `INT32` for
  both types and require readers to accept either logical type (post-stage 4 decision 21).
- **Reading a table that uses `INT(32, false)` is not covered.** Spark reads such a column as `LongType`,
  where Pathling expects `IntegerType`; what the engine does with it is untested, and belongs with the
  upstream outcome.
