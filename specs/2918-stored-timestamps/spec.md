# Store the range annotations at microseconds from any session

**Issue**: [#2918](https://github.com/aehrc/pathling/issues/2918) (Settle the stored timestamp type and
document the session setup), part of [#2367](https://github.com/aehrc/pathling/issues/2367) (Implement
Parquet on FHIR). The decisions are those of the owner's grilling session of 2026-12-14, posted on the
issue. **Amends** decision 138 of `specs/001-parquet-on-fhir` (A date's range is stored as INT64
microseconds, and an instant carries it), its third bullet. **Evidence**: [`evidence/`](evidence/), whose
[`sources.md`](evidence/sources.md) numbers the external requirements and facts S1 to S21.

## Problem Statement

A date's range annotations, `__start` and `__end`, must be stored as `int64` with
`TIMESTAMP(isAdjustedToUTC=true, unit=MICROS)` to comply with the PoF layout (S1). Spark writes a
timestamp in whatever type the session's `spark.sql.parquet.outputTimestampType` names, `INT96` by default,
and offers no write option to override it (S11, S13, S14).

Pathling's own sessions set the setting, but a data engineer who brings their own session, from a
Databricks cluster, `spark-submit`, Python's active session or R's `pathling_connect(spark = sc)`, has it
at Spark's default. For them Pathling logs a warning when the context is created, and then every write of
data that holds a date to Parquet, Delta or a catalog table fails, until they change a setting that applies
to their whole session and so also changes how their own timestamp columns are stored. With range
annotations disabled the warning is not logged, yet a write of data that already carries the annotations
still fails. A plain Spark write of a dataset Pathling returned stores the bounds as `INT96`, silently out
of compliance.

## Solution

Writing through Pathling just works, from any session. Where the session is not at `TIMESTAMP_MICROS`,
Pathling's Parquet, Delta and catalog sinks write from a copy of the session in which only that setting
differs. The bounds are stored in the type the layout requires, with exactly the values and the other
settings of the data engineer's session, and their session is left as it was. Nothing has to be set,
nothing is refused, and no warning is logged. Sessions already at microseconds, including every session
Pathling builds, are written from directly, as today. The documentation stops asking for the setting, and
says what a plain Spark write produces.

## User Stories

1. As a data engineer with my own Spark session, I want to write resources holding dates to Parquet
   through Pathling, so that my pipeline works without changing any session setting.
2. As a data engineer with my own Spark session, I want to write resources holding dates to Delta by path,
   so that my existing Delta pipeline keeps working.
3. As a data engineer with my own Spark session, I want to write resources holding dates to a catalog table
   in Parquet or Delta, so that my catalog-based pipeline keeps working.
4. As a data engineer, I want a Delta merge from my own session to store the bounds in the layout's type,
   so that merged and newly written files agree.
5. As a data engineer, I want every save mode (error if exists, overwrite, append, ignore, merge) to store
   the bounds the same way, so that the mode I choose does not change the stored type.
6. As a data engineer, I want the stored bounds to comply with Parquet on FHIR, so that other consumers of
   my tables read them as range annotations.
7. As a data engineer, I want my session's `spark.sql.parquet.outputTimestampType` to be unchanged after a
   Pathling write, so that my own timestamp columns are stored as they always were.
8. As a data engineer, I want every other setting of my session to be unchanged after a Pathling write, so
   that nothing else in my application is affected.
9. As a data engineer, I want my session to keep working after a Pathling write, so that the rest of my
   application can carry on with it.
10. As a data engineer whose session has a time zone of its own, I want the stored bounds to be the same
    instants my session computes, so that a date's range does not shift on writing.
11. As a data engineer whose session has a Parquet compression codec of its own, I want Pathling's files to
    use it, so that my storage settings apply to Pathling's output too.
12. As a data engineer working in a catalog database I selected, I want an unqualified table name to resolve
    in that database, so that Pathling writes where I expect.
13. As a data engineer, I want dates from year 1 to year 9999, and dates before the Gregorian cutover, to
    keep their exact bounds, so that old and far-future dates are stored correctly.
14. As a data engineer, I want no warning about the timestamp setting when I create a context over my
    session, so that my logs carry no warning I cannot act on.
15. As a data engineer who disabled range annotations, I want to write data that already carries them from
    any session, so that the write does not fail without an earlier warning.
16. As a data engineer whose session is at `TIMESTAMP_MILLIS`, I want the bounds stored at microseconds, so
    that their upper bound is not truncated and comparisons stay correct.
17. As a data engineer whose session is already at `TIMESTAMP_MICROS`, I want Pathling to write exactly as
    before, so that I pay nothing for this change.
18. As a user of a session Pathling builds in Java, Python or R, I want it to keep writing timestamps at
    microseconds, so that nothing changes for me.
19. As a data engineer, I want a write that fails partway to leave my session as it was, so that a failure
    does not leave my application in a changed state.
20. As a data engineer who added artifacts to my session, I want Pathling's writes not to hold on to them,
    so that cached artifact blocks are released as they would be without Pathling.
21. As a data engineer on Spark Connect, I want a Pathling write to fail with an error saying the session
    is not supported, so that I know why rather than seeing a class cast error.
22. As a Python user who created a context over my own session, I want writes to store the bounds at
    microseconds, so that the Python library behaves as the Java one.
23. As an R user who connected with my own `sparklyr` connection, I want writes to store the bounds at
    microseconds, so that the R library behaves as the Java one.
24. As a Databricks user on a dedicated cluster, I want to write without adding a line to my cluster's Spark
    configuration, so that setting up Pathling takes one step fewer.
25. As a data engineer who writes a dataset from Pathling with a plain Spark write, I want the documentation
    to tell me that this stores the bounds as `INT96` from a session at the default, so that I can choose
    a Pathling sink instead.
26. As an operator debugging a pipeline, I want a DEBUG log line when a write goes through a copy of the
    session, naming the resource type and the session's setting, so that I can see what happened.
27. As a maintainer, I want the copy of a session to be reachable only for the duration of the write, so
    that no code can close it, which would stop the shared Spark context, or keep it after the write.
28. As a maintainer, I want a test that fails when a Spark upgrade breaks the internal calls the copy relies
    on, so that the upgrade cannot silently reintroduce non-compliant files or failures.
29. As a maintainer, I want the copying of a session kept in one place behind a public signature, so that
    the Spark-internal calls are not spread through the sinks.
30. As a consumer of the PoF layout's specification, I want a rule on how a reader treats an annotation of
    the wrong type, so that a file with `INT96` bounds is read the same way by every consumer.

## Implementation Decisions

- **Write from a copy of the session.** Where the session is not at `TIMESTAMP_MICROS`, the Parquet, Delta
  and catalog sinks perform the write, and a Delta merge, from a copy of it with
  `spark.sql.parquet.outputTimestampType` set to `TIMESTAMP_MICROS` and nothing else changed. A session
  already at `TIMESTAMP_MICROS` is written from directly. The decision is taken once per write, from the
  session, not from the data. The NDJSON sink is unaffected.
- **The copy carries all the session's state.** It is made with Spark's `cloneSession()`, which copies the
  settings, the current catalog and database, temporary views, registered functions and artifacts (S16),
  rather than the public `newSession()`, which starts from the cluster's defaults (S15).
- **The data moves to the copy as its analysed plan.** The dataset is re-bound to the copy with
  `Dataset.ofRows(copy, analysedPlan)` (S17). The analysed plan has already fixed the values that depend on
  the session, such as the time zone; an unanalysed plan, re-analysed in the copy, changed one in a probe.
  No row is converted.
- **A loan pattern.** A new class `SessionOverrides` in the `au.csiro.pathling.sql` package of `encoders`
  has one public method, `withOverrides(Dataset<Row>, Map<String, String>, SessionAction<R>)`. It makes
  the copy, applies the settings, re-binds the dataset, gives the re-bound dataset and the copy to the
  action, and returns its result. `SessionAction<R>` is a functional interface of its own,
  `R apply(Dataset<Row> dataset, SparkSession session)`. The copy is passed so that a Delta merge can bind
  its `DeltaTable` to it. The action must complete its work before it returns.
- **The copy is never closed, and its artifact references are released.** Closing a session stops the
  `SparkContext` it shares with its parent (S18). Instead, the copy's artifact manager is closed in a
  `finally` block, releasing the references to cached artifact blocks that `cloneSession()` took from the
  parent, which nothing else releases in classic Spark (S19).
- **Only classic sessions.** A dataset whose session is not a classic Spark session, such as a Spark Connect
  one, is refused with an `IllegalStateException` saying that Pathling stores the range annotations only
  from a classic Spark session.
- **Java, in `encoders`.** `cloneSession()`, `Dataset.ofRows` and the artifact manager are `private[sql]`.
  The Scala compiler refuses them outside Spark's package, but in bytecode they are public, so the class is
  Java, as `encoders` already does for `sql.classic` in `ColumnFunctions` and `ValueFunctions`. `encoders`
  is the legacy module of ADR-0004, which is to be split into its legacy part and its query-time part; this
  class belongs to the part that survives (owner, 2026-12-14). The method takes any settings: the setting's
  name stays with `TimestampStorage` in `io`, and the sinks pass it.
- **The sinks.** `ParquetSink`, `DeltaSink` and `CatalogSink` run their write or merge inside
  `withOverrides` where the session is not at microseconds, using the session the action receives for the
  write and for binding a `DeltaTable`. `CatalogSink` binds its merge target with the form of
  `DeltaTable.forName` that takes a session, not the one that uses the active session. Listing, renaming and
  deleting files, dropping a table, and reading existing data stay on the user's session. Each write through
  a copy is logged at DEBUG with the resource type and the session's setting.
- **The guard and the warning are removed.** The check that refuses to write a timestamp from a session not
  at microseconds, and the warning logged at context creation, existed only because such a session could
  not write the bounds.
- **Pathling's own sessions are unchanged.** Java's default session, Python's managed defaults and R's
  `pathling_connect` keep setting `TIMESTAMP_MICROS`, so they never need a copy.
- **Decision 138 is amended, not rewritten.** Its third bullet ("A session the user supplies keeps its
  setting, and a write refuses anything but microseconds") gains a note that this specification replaces
  it with: a session the user supplies keeps its setting, and the sinks write the bounds from a copy of it
  at microseconds. This is consistent with its rule that Pathling never changes a session's settings at run
  time, because the copy is a different session from the user's. The storage-layout contract of
  `specs/001-parquet-on-fhir` is updated to match.
- **Documentation.** The schema documentation's section on timestamps says that the sinks store the bounds
  as `INT64 TIMESTAMP(isAdjustedToUTC=true, MICROS)` whatever the session's setting, and that a plain Spark
  write from a session at the default stores them as `INT96`, which does not comply. The Databricks and
  pre-release installation pages stop asking for the setting. The Python and R documentation, which
  describes the sessions those libraries build, is unchanged.

## Testing Decisions

- **A good test observes only what a user can**: the types in the Parquet footers of the files written, the
  values read back, the settings of the user's session, and whether that session still runs a query. No
  test inspects the copy, the plan, or which path a sink took.
- **The main seam is Pathling's public write API**, from a `PathlingContext` over a session the test
  supplies at `INT96`: Parquet, Delta by path, and catalog tables in Parquet and Delta, in each save mode
  including merge. It also covers a session at `TIMESTAMP_MILLIS`, one already at `TIMESTAMP_MICROS`,
  a session with its own time zone and compression codec set at run time, bounds from year 1 to year 9999
  and before the Gregorian cutover, no warning at context creation, range annotations disabled with data
  that carries them, and a session Pathling builds. Prior art: `RangeAnnotationTypeTest` in `library-api`,
  which is rewritten from asserting refusals and warnings to asserting these outcomes, and
  `SystemDateTimeCutoverTest` for pre-cutover dates.
- **The same seam in Python and R**: a write from a session the user supplied at `INT96`, whose footer
  types are read. Prior art: `test_context_configuration.py`, which already keeps an existing `INT96`
  session, and the R context tests. They run through `scripts/mvn-isolated.sh` so that they exercise the
  rebuilt library.
- **A second, narrow seam is `withOverrides`**, in a `SessionOverridesTest` in `encoders`, only for what no
  sink shows: that the copy's artifact references are released after the action, also when it throws; that
  a Spark Connect session is refused; and, as a guard against Spark upgrades, that a write inside it from an
  `INT96` session gives microsecond footers while the parent keeps its settings and still runs a query.
- **The probes in `evidence/`** reproduce the findings the decisions rest on, and are not part of the build.

## Out of Scope

- **Databricks serverless and standard access mode.** Pathling requires dedicated access mode, because
  these give no access to the driver JVM, and serverless does not allow this setting to be changed (S21).
- **Writes that do not pass through Pathling's sinks**, including a plain `dataset.write()` of a dataset
  Pathling returned. They are documented, not intercepted.
- **The server's own Parquet and Delta writes**, which do not use the sinks (its update, delete and schema
  migration writes, and its export and SQL query result writes): #3142 (Store the range annotations at
  microseconds in the server's own writes), which blocks the server's move to library 11.0.0. Its imports
  use the sinks and are covered here.
- **How a reader treats an annotation of the wrong type.** The PoF layout's specification defines
  recognition by name and type only for the layout column (S5, S6). A rule is proposed in
  [aehrc/parquet-on-fhir#19](https://github.com/aehrc/parquet-on-fhir/issues/19) (Say how a consumer
  treats an annotation whose type is not the one defined).
- **Spark Connect support** in general.

## Further Notes

- **Rejected alternatives.**
    - Requiring the setting, option A of #2918, breaks every existing pipeline until it changes a setting
      that also moves the user's own timestamp columns from `INT96` to `int64`.
    - Leaving the bounds out where the session is not at microseconds, option B, complies (S2, S3, ADR-0003),
      but every query then computes its ranges, and one table mixes data with and without them.
    - Setting the setting on the user's session around the write changes a shared session at run time, which
      decision 138 forbids, and races with concurrent writes.
    - A write option naming the setting is overridden by the session (probe).
    - `TimestampNTZType` is written with `isAdjustedToUTC=false`, `LongType` without a logical type, and
      `TIMESTAMP_MILLIS` with `unit=MILLIS`: none complies (S7, S13).
    - The public route (`newSession()` with the user's modifiable settings copied, and the rows moved by
      `createDataFrame(javaRDD, schema)`) gives the same footers and values in a probe. It converts every row
      and does not carry the current catalog and database.
- **The internal calls can change in any Spark release.** `SessionOverridesTest` is the guard.
- **Spark 4.2 makes the copy unnecessary.** From Spark 4.2.0 a write option sets
  `spark.sql.parquet.outputTimestampType` for that write
  ([SPARK-56414](https://issues.apache.org/jira/browse/SPARK-56414), commit `ff7da372d0`: `ParquetUtils`
  uses `setConfIfAbsent` at v4.2.0 and sets the session's value unconditionally at v4.1.1). It is not
  backported to 4.1, and `cloneSession()` is still `private[sql]` in 4.2. Delta supports Spark 4.2 from
  Delta 4.4.0. The owner chose to build on Spark 4.1 as specified (2026-12-14). When Pathling moves to
  Spark 4.2 or later, the sinks can pass the option and `SessionOverrides` can be removed, provided the key's
  casing survives ([SPARK-60887](https://github.com/apache/spark/pull/60101), open) and the runtime's
  Spark is 4.2 or later, since on 4.1 the option is ignored.
- **Branch.** `issue/2918`, from and targeting `release/11.0.0`, separate from #2922 (Identify the Parquet
  on FHIR layout with a versioned layout column).
- **Filed** (owner, 2026-12-14): [aehrc/parquet-on-fhir#19](https://github.com/aehrc/parquet-on-fhir/issues/19)
  on annotations of the wrong type, with a rule for consumers and one for producers, and
  [#3142](https://github.com/aehrc/pathling/issues/3142) for the server's own writes.
