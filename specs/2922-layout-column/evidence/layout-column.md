# Layout column through the writers

## Purpose

Backs the decision in `spec.md` ("The column") that the layout column `__pof_v1`
is a nullable Spark `boolean` with every value null, rather than Spark
`NullType`, and the "Probes" requirement that an all-null boolean column survives
Parquet, Delta and catalog writes. The spec claimed that the Parquet and Delta
writers refuse or drop a `NullType` column; this records what they do.

## Environment

- Spark 4.1.0 (`pathling.sparkVersion`) and delta-spark 4.2.0
  (`pathling.deltaVersion`) from the root `pom.xml`, via PySpark and
  delta-spark from PyPI. Local mode, Java 21.0.3, `spark_catalog` set to
  `DeltaCatalog` with the Delta SQL extension.

## How to run

The script is `layout-column-probe.py` in this directory. It needs `uv` and
Java 21, and writes only to a temporary directory it removes.

```bash
cd specs/2922-layout-column/evidence
uv run --with pyspark==4.1.0 --with delta-spark==4.2.0 python layout-column-probe.py 2>/dev/null | grep -v WARN
```

## Script

The same text as `layout-column-probe.py`.

```python
"""Probes whether a root layout column `__pof_v1` survives Spark's writers.

Run: uv run --with pyspark==4.1.0 --with delta-spark==4.2.0 python layout-column-probe.py
"""

import shutil
import tempfile
import traceback

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

COL = "__pof_v1"
work = tempfile.mkdtemp(prefix="layout-probe-")


def build_spark():
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("layout-column-probe")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", work + "/warehouse")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def show(label, fn):
    """Runs a case and prints the outcome, trimming errors to the exception line."""
    try:
        out = fn()
        print(f"[{label}] OK: {out}")
    except Exception as e:  # noqa: BLE001 - a probe reports every failure.
        lines = [l for l in str(e).strip().splitlines() if l.strip()]
        print(f"[{label}] ERROR: {type(e).__name__}: {lines[0][:300] if lines else ''}")


def fields(df):
    """Describes the layout column in a schema, or reports it absent."""
    f = [x for x in df.schema.fields if x.name == COL]
    if not f:
        return f"column ABSENT; schema={df.schema.simpleString()}"
    return f"{COL}: type={f[0].dataType.simpleString()} nullable={f[0].nullable}; cols={df.columns}"


def read_state(fmt, path):
    spark = SparkSession.getActiveSession()
    df = spark.read.format(fmt).load(path)
    nonnull = df.filter(F.col(COL).isNotNull()).count() if COL in df.columns else "n/a"
    return f"{fields(df)}; rows={df.count()}; nonNullMarker={nonnull}"


def batch(spark, ids, marker="bool", extra=None):
    df = spark.createDataFrame([(i, f"n{i}") for i in ids], "id int, name string")
    if marker == "bool":
        df = df.withColumn(COL, F.lit(None).cast("boolean"))
    elif marker == "null":
        df = df.withColumn(COL, F.lit(None))
    return df


spark = build_spark()
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version)

# a. NullType column.
nt = batch(spark, [1, 2], "null")
print("NullType schema:", nt.schema.simpleString())
show("a.parquet write", lambda: nt.write.mode("overwrite").parquet(work + "/a_pq"))
show("a.parquet read", lambda: read_state("parquet", work + "/a_pq"))
show(
    "a.delta write",
    lambda: nt.write.format("delta").mode("overwrite").save(work + "/a_dl"),
)
show("a.delta read", lambda: read_state("delta", work + "/a_dl"))

# b. Boolean column.
b = batch(spark, [1, 2])
print("Boolean schema:", b.schema.simpleString())
show(
    "b.parquet write+read",
    lambda: (
        b.write.mode("overwrite").parquet(work + "/b_pq"),
        read_state("parquet", work + "/b_pq"),
    )[1],
)
show(
    "b.parquet read with schema merge",
    lambda: fields(spark.read.option("mergeSchema", "true").parquet(work + "/b_pq")),
)
show(
    "b.delta overwrite",
    lambda: (
        b.write.format("delta").mode("overwrite").save(work + "/b_dl"),
        read_state("delta", work + "/b_dl"),
    )[1],
)
show(
    "b.delta append marked",
    lambda: (
        batch(spark, [3, 4]).write.format("delta").mode("append").save(work + "/b_dl"),
        read_state("delta", work + "/b_dl"),
    )[1],
)


def merge(path, auto):
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", str(auto).lower())
    try:
        src = batch(spark, [4, 5]).withColumn("name", F.lit("merged"))
        (
            DeltaTable.forPath(spark, path)
            .alias("t")
            .merge(src.alias("s"), "t.id = s.id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        return read_state("delta", path)
    finally:
        spark.conf.unset("spark.databricks.delta.schema.autoMerge.enabled")


for auto in (False, True):
    p = f"{work}/b_merge_{auto}"
    batch(spark, [1, 2, 3, 4]).write.format("delta").save(p)
    show(
        f"b.delta merge marked->marked autoMerge={auto}",
        lambda p=p, auto=auto: merge(p, auto),
    )
    p2 = f"{work}/b_merge_unmarked_target_{auto}"
    batch(spark, [1, 2, 3, 4], marker=None).write.format("delta").save(p2)
    show(
        f"b.delta merge marked->unmarked target autoMerge={auto}",
        lambda p=p2, auto=auto: merge(p, auto),
    )

# Append with mergeSchema=true.
p = work + "/b_ms1"
batch(spark, [1, 2]).write.format("delta").save(p)
show(
    "b.delta append unmarked batch into marked table, mergeSchema=true",
    lambda: (
        batch(spark, [3], marker=None)
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(p),
        read_state("delta", p),
        spark.read.format("delta").load(p).filter("id = 3").select(COL).collect(),
    )[1:],
)
show(
    "b.delta append unmarked batch into marked table, no mergeSchema",
    lambda: (
        batch(spark, [4], marker=None).write.format("delta").mode("append").save(p),
        read_state("delta", p),
    )[1],
)
p = work + "/b_ms2"
batch(spark, [1, 2], marker=None).write.format("delta").save(p)
show(
    "b.delta append marked batch into unmarked table, mergeSchema=true",
    lambda: (
        batch(spark, [3])
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(p),
        read_state("delta", p),
    )[1],
)
p = work + "/b_ms3"
batch(spark, [1, 2], marker=None).write.format("delta").save(p)
show(
    "b.delta append marked batch into unmarked table, no mergeSchema",
    lambda: (
        batch(spark, [3]).write.format("delta").mode("append").save(p),
        read_state("delta", p),
    )[1],
)

# Catalog tables.
spark.sql("DROP TABLE IF EXISTS probe_tbl")
show(
    "b.saveAsTable delta",
    lambda: (
        b.write.format("delta").mode("overwrite").saveAsTable("probe_tbl"),
        fields(spark.table("probe_tbl")),
    )[1],
)
show(
    "b.saveAsTable delta append",
    lambda: (
        batch(spark, [3]).write.format("delta").mode("append").saveAsTable("probe_tbl"),
        fields(spark.table("probe_tbl")),
    )[1],
)
show(
    "b.DESCRIBE TABLE",
    lambda: [
        (r.col_name, r.data_type)
        for r in spark.sql("DESCRIBE TABLE probe_tbl").collect()
    ],
)
spark.sql("DROP TABLE IF EXISTS probe_pq")
show(
    "b.saveAsTable parquet",
    lambda: (
        b.write.format("parquet").mode("overwrite").saveAsTable("probe_pq"),
        fields(spark.table("probe_pq")),
    )[1],
)
spark.sql("DROP TABLE IF EXISTS probe_null")
show(
    "a.saveAsTable delta NullType",
    lambda: (
        nt.write.format("delta").mode("overwrite").saveAsTable("probe_null"),
        fields(spark.table("probe_null")),
    )[1],
)

# c. Empty marked DataFrame.
e = batch(spark, [1, 2]).filter("id < 0")
print("Empty rows:", e.count())
show(
    "c.parquet empty",
    lambda: (
        e.write.mode("overwrite").parquet(work + "/c_pq"),
        read_state("parquet", work + "/c_pq"),
    )[1],
)
show(
    "c.delta empty",
    lambda: (
        e.write.format("delta").mode("overwrite").save(work + "/c_dl"),
        read_state("delta", work + "/c_dl"),
    )[1],
)
show(
    "c.parquet empty, single partition",
    lambda: (
        e.coalesce(1).write.mode("overwrite").parquet(work + "/c_pq1"),
        read_state("parquet", work + "/c_pq1"),
    )[1],
)

spark.stop()
shutil.rmtree(work, ignore_errors=True)
```

## Observed output

```
spark 4.1.0
NullType schema: struct<id:int,name:string,__pof_v1:void>
[a.parquet write] OK: None
[a.parquet read] OK: __pof_v1: type=void nullable=True; cols=['id', 'name', '__pof_v1']; rows=2; nonNullMarker=0
[a.delta write] OK: None
[a.delta read] OK: column ABSENT; schema=struct<id:int,name:string>; rows=2; nonNullMarker=n/a
Boolean schema: struct<id:int,name:string,__pof_v1:boolean>
[b.parquet write+read] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=2; nonNullMarker=0
[b.parquet read with schema merge] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']
[b.delta overwrite] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=2; nonNullMarker=0
[b.delta append marked] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=4; nonNullMarker=0
[b.delta merge marked->marked autoMerge=False] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=5; nonNullMarker=0
[b.delta merge marked->unmarked target autoMerge=False] OK: column ABSENT; schema=struct<id:int,name:string>; rows=5; nonNullMarker=n/a
[b.delta merge marked->marked autoMerge=True] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=5; nonNullMarker=0
[b.delta merge marked->unmarked target autoMerge=True] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=5; nonNullMarker=0
[b.delta append unmarked batch into marked table, mergeSchema=true] OK: ("__pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=3; nonNullMarker=0", [Row(__pof_v1=None)])
[b.delta append unmarked batch into marked table, no mergeSchema] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=4; nonNullMarker=0
[b.delta append marked batch into unmarked table, mergeSchema=true] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=3; nonNullMarker=0
[b.delta append marked batch into unmarked table, no mergeSchema] ERROR: AnalysisException: [DELTA_METADATA_MISMATCH] A metadata mismatch was detected when writing to the Delta table.
[b.saveAsTable delta] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']
[b.saveAsTable delta append] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']
[b.DESCRIBE TABLE] OK: [('id', 'int'), ('name', 'string'), ('__pof_v1', 'boolean')]
[b.saveAsTable parquet] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']
[a.saveAsTable delta NullType] OK: __pof_v1: type=void nullable=True; cols=['id', 'name', '__pof_v1']
Empty rows: 0
[c.parquet empty] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=0; nonNullMarker=0
[c.delta empty] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=0; nonNullMarker=0
[c.parquet empty, single partition] OK: __pof_v1: type=boolean nullable=True; cols=['id', 'name', '__pof_v1']; rows=0; nonNullMarker=0
```

## Results

| Case | Writer / operation                                                                   | NullType (`lit(null)`)                                        | Boolean (`lit(null).cast("boolean")`)              |
| ---- | ------------------------------------------------------------------------------------ | ------------------------------------------------------------- | -------------------------------------------------- |
| a/b  | Parquet write, read                                                                  | Written; read back as type `void`, column present             | Column kept, `boolean`, nullable, all null         |
| a/b  | Delta overwrite                                                                      | Write succeeds, column silently dropped from the table schema | Kept, `boolean`, nullable                          |
| b    | Delta append of a marked batch                                                       | not run                                                       | Kept, 4 rows, all null                             |
| b    | Delta MERGE, marked source, marked target, autoMerge off or on                       | not run                                                       | Kept, all null                                     |
| b    | Delta MERGE, marked source, unmarked target, autoMerge off                           | not run                                                       | Succeeds but the column is NOT added to the target |
| b    | Delta MERGE, marked source, unmarked target, autoMerge on                            | not run                                                       | Column added, all null                             |
| b    | Delta append of an unmarked batch into a marked table, with or without `mergeSchema` | not run                                                       | Succeeds; column kept, null for the new rows       |
| b    | Delta append of a marked batch into an unmarked table, `mergeSchema=true`            | not run                                                       | Column added, all null                             |
| b    | Same, without `mergeSchema`                                                          | not run                                                       | Refused: `DELTA_METADATA_MISMATCH`                 |
| b    | `saveAsTable` Delta, then append, then `DESCRIBE TABLE`                              | Table schema reports `void` (data files dropped it)           | Kept, `boolean`                                    |
| b    | `saveAsTable` Parquet                                                                | not run                                                       | Kept, `boolean`                                    |
| c    | Empty marked frame to Parquet (default and single partition)                         | not run                                                       | Column kept, `boolean`, 0 rows                     |
| c    | Empty marked frame to Delta overwrite                                                | not run                                                       | Column kept, `boolean`, 0 rows                     |

## Verdict

An all-null nullable `boolean` layout column survives every write probed: a
Parquet write and read, Delta overwrite, append (marked, and unmarked with or
without `mergeSchema`), MERGE, `saveAsTable` into a Delta and a Parquet catalog
table, and an empty DataFrame in Parquet and Delta, keeping its name, its type
and its null values. Two behaviours are not failures of the type but bear on
detection: a Delta MERGE of a marked source into an unmarked target with
`autoMerge` off succeeds without adding the column, and a marked append into an
unmarked table is refused unless `mergeSchema` is set, so a marker can be absent
from a table whose writers supplied it. The spec's claim about `NullType` is only
half right on Spark 4.1.0 and Delta 4.2.0: the Parquet writer does not refuse it
(the column is written and read back as type `void`), but the Delta writer
silently drops it from the table schema on a path write, and a catalog table
reports it as `void` with no data column behind it. `NullType` is therefore
unreliable rather than refused, so the boolean choice stands, though the
rationale in `spec.md` should say "dropped by Delta, and typed `void` by
Parquet" rather than "refused or dropped" by both.
