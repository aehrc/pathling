# Sources

The requirements and facts the decisions in [`../spec.md`](../spec.md) rest on, each checked
against its primary source on 2026-12-14. Line numbers refer to the version named in each heading.

## Parquet on FHIR

[`aehrc/parquet-on-fhir` README.md at `89db5a35f2`](https://github.com/aehrc/parquet-on-fhir/blob/89db5a35f2/README.md)
(2026-12-07). The "Date ranges" section is unchanged since `0377d7dcff`, the commit #2918 cites.

| #   | Requirement                                                                                                                                                            | Lines   |
| --- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| S1  | `start` and `end` use the `int64` primitive type and the `TIMESTAMP(isAdjustedToUTC=true, unit=MICROS)` logical type, with values on the proleptic Gregorian calendar. | 543–545 |
| S2  | An element of type `date`, `dateTime` or `instant` **can** be annotated with range annotations: they are optional.                                                     | 530–531 |
| S3  | Every field other than `resourceType` and the layout column is optional, and consuming applications SHALL tolerate its absence.                                        | 62–67   |
| S4  | `start` is the earliest and `end` the latest instant included in the value, at microsecond precision.                                                                  | 533–541 |
| S5  | A consumer SHALL ignore any layout field that it does not recognise.                                                                                                   | 22–23   |
| S6  | Recognition by name and type is defined for the layout column alone; a root field of that name but another type is not a layout column.                                | 108–110 |
| S7  | A consumer SHALL accept `INT(32, false)` for `positiveInt` and `unsignedInt`, and integers without a logical type. No such allowance exists for the range annotations. | 155–166 |

The type was set by [aehrc/parquet-on-fhir#5](https://github.com/aehrc/parquet-on-fhir/pull/5) (Use
int64 TIMESTAMP(MICROS) for date range annotations), merged 2026-11-26 as `f636a0d6c1`. Its description
says the earlier `int96` with `TIMESTAMP(MILLIS)` "is not a valid Parquet schema", and that "Annotations
are optional, so a reader that does not find the type it expects computes the range from the element, as
it must for data written without annotations". That reading is not in the specification's text (S5, S6).

## Apache Parquet format

`apache/parquet-format` at `66d99f6df6` (2026-12-10).

| #   | Fact                                                                                                                  | Source                              |
| --- | --------------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| S8  | `INT96` is deprecated: "new Parquet writers should not write data in INT96".                                          | `src/main/thrift/parquet.thrift:36` |
| S9  | `INT96` is "only used for legacy timestamps"; writers may omit its statistics.                                        | `parquet.thrift:1153-1161`          |
| S10 | A `TIMESTAMP` with `isAdjustedToUTC=true` counts units since 1970-01-01 00:00:00 UTC and identifies a single instant. | `LogicalTypes.md:369-370, 384-388`  |

## Apache Spark 4.1.0

Pathling builds against 4.1.0 (`pathling.sparkVersion`). The probes ran on PySpark 4.1.1, whose
`classic/SparkSession.scala` and `classic/Dataset.scala` declare the same methods at the same lines.

| #   | Fact                                                                                                                                                                                                                                                                                                                                                                        | Source                                                                  |
| --- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| S11 | `spark.sql.parquet.outputTimestampType` defaults to `INT96`, which its documentation calls "non-standard"; it is a runtime SQL setting.                                                                                                                                                                                                                                     | `sql/catalyst/.../internal/SQLConf.scala:1412-1420`                     |
| S12 | Spark reads `INT96` as a timestamp by default (`spark.sql.parquet.int96AsTimestamp`, `true`).                                                                                                                                                                                                                                                                               | `SQLConf.scala:1391-1398`                                               |
| S13 | `TimestampType` is written as plain `INT96`, or as `INT64` with `TIMESTAMP(true, MICROS)` or `(true, MILLIS)`, as the session setting says. `TimestampNTZType` is always `INT64` with `TIMESTAMP(false, MICROS)`.                                                                                                                                                           | `sql/core/.../parquet/ParquetSchemaConverter.scala:683-702`             |
| S14 | The write takes the setting from the session alone: `prepareWrite` copies `sqlConf.parquetOutputTimestampType` into the job configuration, over any write option. `ParquetOptions` has no option for it.                                                                                                                                                                    | `ParquetUtils.scala:514-516`; `ParquetOptions.scala`                    |
| S15 | `newSession()` is public and starts from the `SparkContext`'s configuration with an empty session state.                                                                                                                                                                                                                                                                    | `sql/core/.../classic/SparkSession.scala:237-245`                       |
| S16 | `cloneSession()` is `private[sql]`, and copies the session state: SQL settings, temporary views, registered functions, artifacts and managed job tags.                                                                                                                                                                                                                      | `classic/SparkSession.scala:247-271`                                    |
| S17 | `Dataset.ofRows(session, logicalPlan)` is in `private[sql] object Dataset`, and analyses the plan in the session given.                                                                                                                                                                                                                                                     | `classic/Dataset.scala:74, 111-115`                                     |
| S18 | `SparkSession.close()` stops the `SparkContext`, which a cloned session shares with its parent.                                                                                                                                                                                                                                                                             | `classic/SparkSession.scala:826-828`                                    |
| S19 | A cloned session's `ArtifactManager` copies the parent's artifact folder and takes a reference to each of its cached artifact blocks. The folder is deleted by a `java.lang.ref.Cleaner` once the manager is unreachable; the block references are released only by `ArtifactManager.close()`, which classic Spark never calls (only Spark Connect's `SessionHolder` does). | `sql/core/.../artifact/ArtifactManager.scala:361-380, 418-472, 539-566` |

## Databricks

[Set Spark configuration properties on Databricks](https://docs.databricks.com/aws/en/spark/conf), last
updated 2026-09-11.

| #   | Fact                                                                                                                 |
| --- | -------------------------------------------------------------------------------------------------------------------- |
| S20 | On classic compute, a Spark property can be set in the compute configuration or in a notebook.                       |
| S21 | Serverless notebooks and jobs accept six properties, and `spark.sql.parquet.outputTimestampType` is not one of them. |

Pathling already requires dedicated access mode, because serverless and standard access mode give no access
to the driver JVM (`site/docs/libraries/installation/databricks.md`, "Access mode"). S21 therefore does not
bear on Pathling as it is.

## Probes

Each was run on PySpark 4.1.1 and Delta 4.2.0, from a user session at Spark's default `INT96` with two
settings of its own made at run time (time zone `America/New_York`, `gzip` compression). Footers were read
with pyarrow. Run each with `DELTA_JARS` set to the two Delta jars, comma-separated, and an output directory
as its argument.

- [`w4-internal-probe.py`](w4-internal-probe.py), output in
  [`w4-internal-probe-output.txt`](w4-internal-probe-output.txt): the dataset's plan re-bound to a child
  session with `Dataset.ofRows`. With `cloneSession()` and the analysed plan, Parquet, Delta (save and
  append) and a catalog table store the bounds as `INT64 TIMESTAMP(isAdjustedToUTC=true, MICROS)`, with
  the values and the compression of the user session, which stays at `INT96`. `newSession()` loses the
  user's runtime settings (compression `snappy`, the default time zone), and the unanalysed plan,
  re-analysed in the child, changes a value that depends on the session time zone.
- [`w4-public-probe.py`](w4-public-probe.py), output in
  [`w4-public-probe-output.txt`](w4-public-probe-output.txt): a write option naming the setting is
  overridden by the session (the bounds stay `INT96`, for Parquet and Delta). A child from `newSession()`,
  given the user's modifiable settings and the rows through `createDataFrame(javaRDD, schema)`, gives the
  same footers and the same stored microseconds, from year 1 to year 9999, with the Java 8 date-time API
  off or on.
