"""Probe of option W4 for issue 2918: write the date range bounds from a child session.

The user's session stays at Spark's default timestamp type, INT96. The dataset is built in that
session, then its analysed plan is re-bound to a child session whose only change is
spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS, and written from there. The Parquet
footers are then read with pyarrow.
"""

import glob
import os
import shutil
import sys

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame

OUT = sys.argv[1]
# The Delta 4.2.0 jars, delta-spark_2.13 and delta-storage, comma-separated.
JARS = os.environ["DELTA_JARS"]
KEY = "spark.sql.parquet.outputTimestampType"

shutil.rmtree(OUT, ignore_errors=True)
os.makedirs(OUT)

spark = (
    SparkSession.builder.master("local[2]")
    .config("spark.jars", JARS)
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .config("spark.sql.warehouse.dir", f"{OUT}/warehouse")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("Spark", spark.version)

# The user's session: default timestamp type, plus runtime settings of the user's own, set
# after the session was built, that a child session might or might not keep.
spark.conf.set("spark.sql.session.timeZone", "America/New_York")
spark.conf.set("spark.sql.parquet.compression.codec", "gzip")
print("user session:", KEY, "=", spark.conf.get(KEY))

# Bounds as Pathling stores them, in the element's own group. __start of birthDate is computed
# from a zone-less string, so its value depends on the session time zone at analysis.
df = spark.sql(
    """
    SELECT 'p1' AS id, '1970-01-01' AS birthDate,
      named_struct(
        '__start', to_timestamp('1970-01-01 00:00:00'),
        '__end', TIMESTAMP '2014-06-01 12:05:59.999999Z') AS _birthDate
    UNION ALL
    SELECT 'p2', '1500-03-01',
      named_struct(
        '__start', TIMESTAMP '1500-03-01 00:00:00Z',
        '__end', TIMESTAMP '1500-03-01 23:59:59.999999Z')
    """
)
expected = [r.asDict(recursive=True) for r in df.orderBy("id").collect()]

jvm = spark._jvm
jspark = spark._jsparkSession


def rebind(child_jsession, plan_kind):
    """Re-binds df's plan to a child session through the internal Dataset.ofRows."""
    qe = df._jdf.queryExecution()
    plan = qe.analyzed() if plan_kind == "analyzed" else qe.logical()
    jdf = jvm.org.apache.spark.sql.classic.Dataset.ofRows(child_jsession, plan)
    return DataFrame(jdf, spark)


def child(kind):
    """A child of the user's session with only the timestamp type changed."""
    s = jspark.newSession() if kind == "newSession" else jspark.cloneSession()
    s.conf().set(KEY, "TIMESTAMP_MICROS")
    return s


def footer(path):
    files = sorted(glob.glob(f"{path}/**/*.parquet", recursive=True))
    f = pq.ParquetFile(files[0])
    cols = {}
    for i in range(len(f.schema)):
        c = f.schema.column(i)
        if c.path.startswith("_birthDate"):
            cols[c.path] = f"{c.physical_type} {c.logical_type}"
    codec = f.metadata.row_group(0).column(0).compression
    return cols, codec


def report(name, path, read_back):
    cols, codec = footer(path)
    got = [r.asDict(recursive=True) for r in read_back.orderBy("id").collect()]
    print(f"\n== {name}")
    for k, v in cols.items():
        print(f"   {k}: {v}")
    print(f"   compression: {codec}")
    print(f"   values equal to the user session's: {got == expected}")
    if got != expected:
        print(f"   expected {expected}\n   got      {got}")
    print(f"   user session {KEY} afterwards: {spark.conf.get(KEY)}")


# 1. Baseline: written from the user's session.
p = f"{OUT}/baseline"
df.write.parquet(p)
report("1 baseline: user session (INT96 default)", p, spark.read.parquet(p))

# 2. W4, newSession, analysed plan, Parquet.
p = f"{OUT}/new_analyzed"
rebind(child("newSession"), "analyzed").write.parquet(p)
report("2 W4 newSession + analysed plan, Parquet", p, spark.read.parquet(p))

# 3. W4, newSession, unanalysed plan: re-analysis in the child.
p = f"{OUT}/new_logical"
rebind(child("newSession"), "logical").write.parquet(p)
report("3 W4 newSession + unanalysed plan, Parquet", p, spark.read.parquet(p))

# 4. W4, cloneSession, analysed plan, Parquet.
p = f"{OUT}/clone_analyzed"
rebind(child("cloneSession"), "analyzed").write.parquet(p)
report("4 W4 cloneSession + analysed plan, Parquet", p, spark.read.parquet(p))

# 5. W4, cloneSession, Delta path.
p = f"{OUT}/delta"
rebind(child("cloneSession"), "analyzed").write.format("delta").save(p)
report("5 W4 cloneSession, Delta", p, spark.read.format("delta").load(p))

# 6. W4, cloneSession, Delta append from the child to the table written in 5.
rebind(child("cloneSession"), "analyzed").write.format("delta").mode("append").save(p)
n = spark.read.format("delta").load(p).count()
print(f"\n== 6 W4 Delta append: rows now {n} (expected 4)")

# 7. W4, cloneSession, catalog table, visible to the user's session.
rebind(child("cloneSession"), "analyzed").write.format("parquet").saveAsTable(
    "w4_patient"
)
p = f"{OUT}/warehouse/w4_patient"
report("7 W4 cloneSession, catalog table (parquet)", p, spark.table("w4_patient"))

# 8. Baseline Delta from the user's session, for comparison.
p = f"{OUT}/delta_baseline"
df.write.format("delta").save(p)
report("8 baseline Delta: user session", p, spark.read.format("delta").load(p))

print(
    "\nchild settings: newSession tz =",
    jspark.newSession().conf().get("spark.sql.session.timeZone"),
    "| cloneSession tz =",
    jspark.cloneSession().conf().get("spark.sql.session.timeZone"),
)
spark.stop()
