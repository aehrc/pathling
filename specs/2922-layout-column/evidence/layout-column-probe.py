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
