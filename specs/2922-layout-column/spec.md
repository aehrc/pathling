# Identify the Parquet on FHIR layout with a versioned layout column

Issue: [#2922](https://github.com/aehrc/pathling/issues/2922), from ticket 29 of
`specs/001-parquet-on-fhir`, part of the Parquet on FHIR work of #2367.

## Problem Statement

A user who reads a stored table with Pathling cannot be sure that Pathling
knows which layout the table is in. Today Pathling classifies a table by
structural markers: fields that only one layout writes. A sparse PoF table may
carry none of them, so it is accepted as unclassifiable. A table written by a
later layout version would be read as though it were this one. And other
producers of Parquet on FHIR have no way to say which layout they wrote.

The Parquet on FHIR specification now settles this. Every table carries a root
layout column, `__pof_v1`, a nullable boolean whose values are all null
([layout column](https://github.com/aehrc/parquet-on-fhir/blob/0377d7dcff/README.md#layout-column),
merged in aehrc/parquet-on-fhir#8 on 2026-11-26). A reader refuses a table
without one, a table at a version it does not support, and a table with more
than one. A producer refuses to add data when either the data or the table
lacks one. Pathling neither writes the column nor checks it.

No Pathling release has written the PoF layout yet: 11.0.0 is the first. The
only PoF tables without the column are those written by pre-release 11.0.0
builds, and data that other tools write or that a user's own projection has
stripped. Whether anyone outside the team holds pre-release tables is not
known.

## Solution

Every dataset Pathling produces by ingest from FHIR JSON or XML carries
`__pof_v1`. Detection identifies the layout by that column before anything
else, and follows the specification strictly:

- A source refuses a stored table with no layout column, a table whose layout
  column has a version this release does not support, a table with more than
  one layout column, and a table carrying both a layout column and the legacy
  layout's root `id_versioned`.
- A sink applies the same refusals to the table it appends to or merges into.
  It does not apply them to a table it overwrites.
- A sink refuses a batch without a layout column in every save mode, so that
  Pathling never writes an unmarked table.

A user with a table from a pre-release build has two ways forward. They can
re-import it from source. Or they can read it with layout detection disabled,
recompute its annotations, add the column, and overwrite a new location with
the result, or the table itself where it is a Delta table at a path: a recipe
documented in the layout page and the release notes. The refusal names both
routes.

The column is ordinary everywhere else. Sinks write it, sources read it, the
stored schema check ignores it, and egress leaves it out of the FHIR it emits.

## User Stories

1. As a library user, I want every dataset I ingest from FHIR JSON to carry
   `__pof_v1`, so that whatever I write from it identifies its layout.
2. As a library user, I want every dataset I ingest from FHIR XML to carry
   `__pof_v1`, so that the two formats produce the same layout.
3. As a library user, I want datasets from single resources and from bundles
   both to carry the column, so that the way my data arrived does not change
   its layout.
4. As a library user, I want `encode()` and `encodeBundle()`, with or without
   a schema, to add the column, so that the encoding API and the readers
   agree.
5. As a library user ingesting with the inferred schema, I want the column kept
   even though every value is null, so that pruning unused structure does not
   remove the layout's identity.
6. As a library user ingesting with a defined schema that does not name the
   column, I want the column added anyway, so that a defined schema cannot
   produce an unmarked table.
7. As a library user ingesting with annotations switched off, I want the column
   added anyway, because it is not an annotation.
8. As a library user writing data back out as FHIR JSON or XML, I want the
   column left out without a warning, so that egress emits only FHIR content.
9. As a library user ingesting a FHIR resource that carries a key named
   `__pof_v1`, I want that key reported as undescribed content, so that source
   data cannot pose as the layout column.
10. As a library user, I want Parquet, Delta and catalog tables written from an
    ingested dataset to keep the column, so that the stored tables identify
    their layout.
11. As a library user reading a table that carries `__pof_v1`, I want it read
    as the PoF layout whatever other fields it has, so that a sparse table is
    recognised.
12. As a library user reading an empty table that carries `__pof_v1`, I want
    it recognised as the PoF layout, so that identification needs no data.
13. As a library user reading a table without a layout column, I want the read
    refused with a message naming the resource type, the missing `__pof_v1`,
    both remedies and a link to the recipe, so that I know what to do.
14. As a library user reading a table whose layout column is `__pof_v2` or
    higher, I want the read refused with a message naming the version found and
    the versions supported, so that I do not read data from a newer release as
    though it were my own.
15. As a library user reading a table with two layout columns, I want the read
    refused, so that an ambiguous table is not guessed at.
16. As a library user reading a table that carries both `__pof_v1` and the
    legacy layout's root `id_versioned`, I want it refused as mixed, so that
    legacy data is never read by the engine.
17. As a library user, I want a root field named `__pof_v1` with a type other
    than boolean not to count as a layout column, so that an unrelated field
    cannot identify a layout.
18. As a library user reading a legacy-layout table, I want the refusal to name
    the legacy export as well as re-import, so that I know about both routes.
19. As a library user appending or merging into a table without a layout
    column, I want the write refused before any schema merge, so that a marked
    batch never lands in an unmarked table.
20. As a library user appending or merging into a table at an unsupported
    layout version, I want the write refused, naming the version found and the
    versions supported.
21. As a library user overwriting a table without a layout column, I want the
    write to succeed, so that overwriting is a way to upgrade it.
22. As a library user writing a batch without a layout column, for example
    after `select("id", "gender")`, I want the write refused in every save mode,
    so that I never produce a table that other readers would refuse.
23. As a library user, I want an unmarked batch refused with
    `UnsupportedLayoutException`, the same type as every other layout refusal,
    so that I catch one type.
24. As a library user passing in-memory datasets through `datasets()`, I want
    them queryable without a layout check, so that data I build in memory is
    not refused for not being a stored table.
25. As a library user with a pre-release table, I want to read it with layout
    detection disabled, so that I can still get at my data.
26. As a library user with layout detection disabled on a source, I want every
    layout check skipped (missing column, unsupported version, more than one
    column, mixed) and the data read as PoF, with the stored schema check still
    guarding its structure, so that the switch has one meaning.
27. As a library user with a pre-release table, I want a documented recipe
    (read with detection disabled, recompute the annotations, add `__pof_v1` as
    a null boolean, overwrite a new location, or the table itself where it is a
    Delta table at a path) that works in Java, Python and R, so that I can
    upgrade without re-importing.
28. As a Python user, I want the recipe to work through `layout_detection=False`,
    so that I do not have to drop to Java.
29. As an R user, I want the recipe to work through `layout_detection = FALSE`,
    so that I do not have to drop to Java.
30. As a library user whose pre-release table carries a `DECIMAL(38,6)`
    annotation, I want it still accepted when I read the table with detection
    disabled, so that the recipe works on such tables.
31. As a library user, I want a marked table with a `DECIMAL(38,6)` annotation
    refused as non-conformant, because Pathling 11.0.0 never writes one.
32. As a user of another Parquet on FHIR producer, I want Pathling's tables to
    carry the column the specification requires, so that my reader accepts
    them.
33. As a maintainer, I want the policy recorded in ADR-0006, FR-039, FR-066,
    the storage-layout contract and the glossary, so that later work judges
    behaviour against the right norm.
34. As a maintainer, I want the writer behaviour the column depends on recorded
    as runnable probes, so that the choice of a boolean column can be revisited
    with evidence.

## Implementation Decisions

### The column

- Name `__pof_v<n>`, `<n>` the layout version, 1 in this release. A nullable
  Spark `boolean`, every value null. It is boolean rather than Spark's
  `NullType`, because Delta drops a `NullType` column from the table schema
  and Parquet and catalog tables carry it only as `void`
  (`evidence/layout-column.md`).
- It is not an annotation and not part of any PoF schema. The stored schema
  check already ignores root fields whose names start with `__` that no
  annotation defines, so it needs no change.
- The name `__layout_v1` is dropped everywhere: FR-065, FR-066, ADR-0006 and
  the glossary entry **Layout column** follow the agreed name.

### Ingest (`io` and `library-api`)

- `FhirReader` and `PathlingContext.encode`/`encodeBundle` (with and without a
  schema) add the column as the last step of producing a dataset, after the
  schema is inferred or the batch is projected onto a defined schema. It is
  added in every schema mode and whatever the annotation switches.
- Inferred-schema pruning does not touch it, because it is added after
  pruning.
- A source key named `__pof_v1` in FHIR JSON or XML is undescribed content and
  is reported as any other undescribed key is.

### Egress

- `FhirWriter` skips the column without reporting it.

### Detection (`LayoutDetector`)

- `detect(schema)` first looks for root fields named `__pof_v<n>`, `<n>` a
  positive integer, of type `boolean`. A field of that name with any other type
  is not a layout column.
- The classification gains these outcomes alongside the PoF and legacy layouts:
    - **no layout column**: refused;
    - **unsupported version**: refused, naming the version found and the
      supported versions;
    - **more than one layout column**: refused;
    - **mixed**: a layout column together with a root `id_versioned`, refused.
- With exactly one supported layout column and no `id_versioned`, the table is
  the PoF layout. The legacy markers are still collected as evidence for the
  refusal messages. The PoF-layout markers no longer classify anything.
- A schema with no layout column and a root `id_versioned` is still the legacy
  layout, with today's refusal, which now names the legacy export too.
- `check(resourceType, schema)` throws `UnsupportedLayoutException` for every
  refused outcome. The message for a missing column names the resource type
  and `__pof_v1`, gives both remedies (re-import from source, or read with
  layout detection disabled and overwrite) and links to the recipe on the
  layout page.

### Sources

- Parquet, Delta and catalog sources call `check` when they read, as today.
- With layout detection disabled (FR-040), a source makes no layout check at
  all and reads the data as PoF. The Javadoc, Python docstrings and R docs of
  the switch name pre-release tables as one of its uses, beside
  misclassification.
- `datasets()` makes no layout check, as today.

### Sinks

- Before any schema merge, an append or merge into an existing table calls
  `check` on that table, as today; an overwrite does not.
- Every sink that stores the layout (Parquet, Delta and catalog), in every
  save mode, refuses a batch whose schema has no supported layout column, with
  `UnsupportedLayoutException`, before anything is written. The NDJSON sink
  writes FHIR, which leaves the column out, and makes no such check. A batch with an unsupported version, more than one column, or a
  layout column together with `id_versioned` is refused the same way.
- Sinks have no switch that turns these checks off.

### DEV-11

- The acceptance of a stored annotation at `DECIMAL(38,6)` applies only to
  schemas without a layout column, which reach the stored schema check only
  through a source with detection disabled or through `datasets()`. A schema
  with a layout column and such an annotation fails the check. The entry's
  revisit trigger changes to "the internal test environments no longer hold
  data from pre-release builds".

### Norms and documentation

- ADR-0006 is amended in place, because it has never been released. Its
  decision paragraph says that data without a layout column is refused, and its
  last consequence is replaced to match. No new ADR, no deviation.
- FR-039 is rewritten: a schema without a layout column is refused unless
  detection is disabled. FR-066 loses its fallback to markers. FR-065 takes the
  name `__pof_v1`.
- The storage-layout and library-API contracts state the policy, the batch
  check and the switch.
- The layout page states the column, the refusals and the upgrade recipe in
  Java, Python and R. The release notes carry the recipe.
- `python3 scripts/check-norms.py` passes after the changes in `docs/`.

## Testing Decisions

A good test here calls the public library API, or `LayoutDetector.detect` for
the classification matrix, and asserts what a user sees: the schema of the
dataset returned, whether a read or write succeeds, the exception type and the
content of its message, and what is on disk afterwards. It does not assert how
the column is added or in what order the checks run.

- **Seam 1, the public library API**, as in `FileSourceDetectionTest` and
  `SinkDetectionTest`:
    - Ingest from JSON and XML, single resources and bundles, inferred and
      defined schemas, annotations on and off: the column is present, boolean
      and null.
    - Egress: the column is absent from the output and nothing is reported.
    - A source key named `__pof_v1` is reported as undescribed.
    - Parquet, Delta and catalog reads: a marked table is accepted, including an
      empty one. A table with no column, a higher version, two columns, or mixed
      is refused with the expected message. A root `__pof_v1` of another type is
      treated as no column.
    - With detection disabled, every one of those refused tables reads, except a mixed one, which the stored schema check still refuses.
    - Sinks, for each of Parquet, Delta and catalog and each save mode: an
      unmarked target is refused for append and merge and accepted for
      overwrite. An unmarked batch is refused in every mode.
    - The upgrade recipe end to end: write an unmarked table, read it with
      detection disabled, add the column, overwrite, then read it with detection
      on.
    - DEV-11: a `DECIMAL(38,6)` annotation is accepted without a layout column
      and refused with one.
- **Seam 2, `LayoutDetector.detect(schema)`**, as in `LayoutDetectorTest`:
  the full classification matrix over schemas, including the wrong-type case,
  versions 1, 2 and 10, two columns, the column with `id_versioned`, and no
  column with and without legacy markers.
- **Python and R**: one test each of the upgrade recipe through
  `layout_detection`, run through `scripts/mvn-isolated.sh`.
- **Probes**, as reproductions in `evidence/layout-column.md` rather than
  tests:
    - a `NullType` column is dropped by Delta and kept only as `void` by
      Parquet and the catalog;
    - an all-null boolean column survives a Parquet write and read, a Delta
      overwrite, append and merge, with and without `mergeSchema`, and a catalog
      table.
- Existing tests that read or write unmarked data will need the column or
  detection disabled. Any such test that is modified is listed in the pull
  request, as review-at-merge files require. YAML conformance and FHIRPath
  tests evaluate in-memory datasets and are not expected to change.

## Out of Scope

- A public API or command that upgrades a table in place. The recipe is the
  upgrade path.
- A switch on sinks that turns off the target or batch check.
- Any layout check on `datasets()`.
- Layout versions above 1, and any change to the layout itself.
- The server, which reaches this only through `library-runtime`.
- Reading the legacy layout, which is still refused (ADR-0001).

## Further Notes

- The decisions on data without the column were made in a grilling session on
  2026-12-14 and are recorded in the body of #2922.
- Strict refusal of unmarked data follows the specification as written.
  Whether anyone outside the team holds pre-release tables is not known; the
  switch and the recipe are their route.
- The probes run before detection is built. If an all-null boolean column does
  not survive one of the writes, the column's type is revisited before going
  further.
