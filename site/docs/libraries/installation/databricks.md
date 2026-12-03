---
sidebar_position: 3
description: Instructions for installing the Pathling library on a Databricks cluster.
---

# Databricks installation

To install the Pathling library on a [Databricks](https://www.databricks.com/)
cluster, navigate to the "Compute" section and click on the cluster. Click on
the "Libraries" tab, and click "Install new".

Pathling is built for
[Databricks Runtime 18 LTS](https://docs.databricks.com/aws/en/release-notes/runtime/18),
which runs Spark 4.1 and uses Java 21 by default, the version Pathling requires.

Install the core Pathling functionality by selecting "Maven" as the library
source and installing
the [library runtime Maven package](https://central.sonatype.com/artifact/au.csiro.pathling/library-runtime).

You can the optionally install
the [PyPI package](https://pypi.org/project/pathling/) for Python support,
and/or the [R package](https://cran.r-project.org/package=pathling).

Once the cluster is restarted, Pathling should be available for use within
notebooks.

See the Databricks documentation
on [Libraries](https://docs.databricks.com/libraries/index.html) for more
information.

## Access mode

Pathling requires a cluster in
[dedicated access mode](https://docs.databricks.com/aws/en/compute/dedicated-overview)
(formerly single user access mode). Standard access mode and serverless compute
do not give libraries access to the Spark driver JVM: in Python, `spark._jvm` is
not available, so `PathlingContext.create` fails, and in Scala and Java,
`spark.sparkContext` is not available. See
[Standard compute requirements and limitations](https://docs.databricks.com/aws/en/compute/standard-limitations).

## Spark configuration

Spark writes timestamps to Parquet as `INT96` by default. Pathling stores
the range annotations of dates as `INT64` microsecond timestamps (see
[Timestamps](../io/schema.md#timestamps)), so writing to Parquet, Delta or a
catalog table fails unless `spark.sql.parquet.outputTimestampType` is set to
`TIMESTAMP_MICROS`. Add the following line to the Spark config of the cluster:

```text
spark.sql.parquet.outputTimestampType TIMESTAMP_MICROS
```

Alternatively, set it in the notebook before writing:

```python
spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
```

## Unity Catalog

### Tables

Use the managed tables [source](../io/index.md#managed-tables) and
[sink](../io/index.md#managed-tables-1) to read and write tables in
[Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/).
Pass the catalog and schema together as the schema name, and choose the Delta
[table format](../io/index.md#table-format):

```python
data = pc.read.tables("my_catalog.source_schema")
data.write.tables("my_catalog.target_schema", format="delta")
```

Databricks creates tables in Delta format by default, but the sink only drops
and recreates a table when overwriting it if the format is given as `delta`.
Without it, overwriting a table with data whose schema has changed fails with a
`DELTA_METADATA_MISMATCH` error. An overwrite with the Delta format drops the
table before writing, so do not write data back to the schema it was read from.

Unity Catalog stores table names in lower case, for example `patient`. The
source matches table names to resource types regardless of case.

### Files

The NDJSON, FHIR Bundles, Parquet and Delta Lake sources, and the NDJSON and
Parquet sinks, do not support
[volume](https://docs.databricks.com/aws/en/volumes/) paths such as
`/Volumes/my_catalog/my_schema/my_volume/fhir`. These sources and sinks list,
rename and delete files through the Hadoop FileSystem API, and Databricks does
not support access to volumes by file path from JVM libraries (see
[Work with files on Databricks](https://docs.databricks.com/aws/en/files/)).
Reading from or writing to a volume path fails with an `INVALID_DBFS_MOUNT`
error caused by `UC_VOLUMES_NOT_SUPPORTED`.

Use the cloud storage URI of the files instead, within an
[external location](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage#external-locations)
that you have access to. For example, to load NDJSON files into Unity Catalog
tables:

```python
data = pc.read.ndjson("s3://my-bucket/fhir/ndjson")
data.write.tables("my_catalog.my_schema", format="delta")
```
