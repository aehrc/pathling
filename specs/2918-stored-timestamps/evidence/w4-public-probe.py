"""Probe of public-API routes to W4 for issue 2918.

A. A write option naming the timestamp type, from the user's INT96 session.
B. A child session from the public newSession(), given the user's modifiable runtime settings
   through RuntimeConfig, with the data moved by the public createDataFrame(JavaRDD, schema).

Only public Spark methods are called on the JVM objects: newSession, conf, getAll,
isModifiable, set, javaRDD, schema, createDataFrame, write.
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
spark.conf.set("spark.sql.session.timeZone", "America/New_York")
spark.conf.set("spark.sql.parquet.compression.codec", "gzip")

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
    UNION ALL
    SELECT 'p3', '0001-01-01',
      named_struct(
        '__start', TIMESTAMP '0001-01-01 00:00:00Z',
        '__end', TIMESTAMP '9999-12-31 23:59:59.999999Z')
    """
)
# Compare the stored microseconds, which do not depend on how Python renders a datetime.
MICROS = "id, unix_micros(_birthDate.__start) AS s, unix_micros(_birthDate.__end) AS e"
expected = [
    tuple(r) for r in df.selectExpr(*MICROS.split(", ")).orderBy("id").collect()
]
print("expected micros:", expected)


def footer(path):
    files = sorted(glob.glob(f"{path}/**/*.parquet", recursive=True))
    f = pq.ParquetFile(files[0])
    cols = {
        f.schema.column(i).path: f"{f.schema.column(i).physical_type} "
        f"{str(f.schema.column(i).logical_type).split(',')[0:2]}"
        for i in range(len(f.schema))
        if f.schema.column(i).path.startswith("_birthDate")
    }
    return cols, f.metadata.row_group(0).column(0).compression


def report(name, path, read_back):
    cols, codec = footer(path)
    got = [
        tuple(r)
        for r in read_back.selectExpr(*MICROS.split(", ")).orderBy("id").collect()
    ]
    print(f"\n== {name}")
    for k, v in cols.items():
        print(f"   {k}: {v}")
    print(f"   compression: {codec}")
    print(
        f"   stored micros equal: {got == expected}"
        + ("" if got == expected else f" got {got}")
    )
    print(f"   user session {KEY} afterwards: {spark.conf.get(KEY)}")


# A. Write option from the user's session.
p = f"{OUT}/option"
df.write.option(KEY, "TIMESTAMP_MICROS").parquet(p)
report("A write option from the user's session, Parquet", p, spark.read.parquet(p))
p = f"{OUT}/option_delta"
df.write.format("delta").option(KEY, "TIMESTAMP_MICROS").save(p)
report(
    "A write option from the user's session, Delta",
    p,
    spark.read.format("delta").load(p),
)

# B. Public child session.
jspark = spark._jsparkSession


def public_child():
    child = jspark.newSession()
    settings = jspark.conf().getAll()
    it = settings.iterator()
    copied = skipped = 0
    while it.hasNext():
        kv = it.next()
        k, v = kv._1(), kv._2()
        if child.conf().isModifiable(k):
            child.conf().set(k, v)
            copied += 1
        else:
            skipped += 1
    child.conf().set(KEY, "TIMESTAMP_MICROS")
    return child, copied, skipped


def moved(child):
    return DataFrame(child.createDataFrame(df._jdf.javaRDD(), df._jdf.schema()), spark)


child, copied, skipped = public_child()
print(
    f"\nsettings copied to the child: {copied}, not modifiable: {skipped}; child tz = "
    f"{child.conf().get('spark.sql.session.timeZone')}"
)

p = f"{OUT}/public_parquet"
moved(child).write.parquet(p)
report("B public child session, Parquet", p, spark.read.parquet(p))

p = f"{OUT}/public_delta"
moved(child).write.format("delta").save(p)
report("B public child session, Delta", p, spark.read.format("delta").load(p))

moved(child).write.format("parquet").saveAsTable("public_patient")
report(
    "B public child session, catalog table",
    f"{OUT}/warehouse/public_patient",
    spark.table("public_patient"),
)

# B with the Java 8 date-time API on in the user's session, which changes the external type the
# rows pass through (Instant in place of java.sql.Timestamp).
spark.conf.set("spark.sql.datetime.java8API.enabled", "true")
child, _, _ = public_child()
p = f"{OUT}/public_java8"
moved(child).write.parquet(p)
report("B public child session, java8API on, Parquet", p, spark.read.parquet(p))

spark.stop()
