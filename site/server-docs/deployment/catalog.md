---
sidebar_position: 2
sidebar_label: Catalog tables
description: Run Pathling server over tables in a Spark catalog, such as Databricks Unity Catalog, instead of a warehouse directory.
---

# Catalog tables

By default, Pathling server keeps its data as Delta tables in a directory, at
`[warehouseUrl]/[databaseName]/[resource type].parquet`. It can instead keep
its data as tables within a schema in a
[Spark catalog](https://spark.apache.org/docs/latest/sql-ref-syntax-ddl-create-table.html).
This is the layout written by `write.tables` in the
[library API](/docs/libraries/io), so the server can be run over a set of tables
that were written that way.

This is useful when the location of each table is chosen by the catalog rather
than by you. An example is a managed table in
[Unity Catalog](https://www.unitycatalog.io/), which is stored at a path that
contains generated identifiers and does not fit the warehouse layout.

## Configuration

Set `pathling.storage.catalogSchema` to the name of the schema. The name can be
qualified with the name of its catalog:

```yaml
pathling:
    storage:
        catalogSchema: synthea.au_core_1k
```

With this configuration, the Patient resources are read from and written to the
table `synthea.au_core_1k.patient`, the Observation resources to
`synthea.au_core_1k.observation`, and so on.

The catalog is configured through the `spark.sql.catalog.*` settings, in the
same way as any other [Spark configuration](../configuration#apache-spark). A
schema name without a catalog refers to the Spark session catalog.

The following rules apply:

- The schema must exist when the server starts. The server does not create
  schemas, and it will not start if the schema is missing.
- A table is matched to its resource type by name, without regard to case.
  Tables with other names are ignored.
- The tables must be Delta tables in the
  [Parquet on FHIR layout](/docs/libraries/io/schema), which is the layout that
  this release of the library writes. A table in another format is not served,
  and is named in a warning in the log at startup. An
  [import](../operations/import) with the `overwrite` save mode replaces such a
  table, and other writes to its resource type fail.
- Tables in the layout written by earlier versions of the library are converted
  to the Parquet on FHIR layout when the server starts. See
  [Tables written by an earlier version](#tables-written-by-an-earlier-version).
- A resource type that has no table is served as empty. Its table is created
  the first time a resource of that type is written.
- `pathling.storage.warehouseUrl` and `pathling.storage.databaseName` are still
  used, but only for the output of asynchronous jobs such as
  [export](../operations/export), and for the staging area used by
  [ping and pull import](../operations/import-pnp). No tables are written there.
- The server assumes that it is the only writer of the tables while it is
  running, as it does with a warehouse directory. Changes made to the tables by
  another process are picked up reliably only after a restart.
- An [import](../operations/import) with the `overwrite` save mode drops each
  table and creates it again. Privileges that were granted on the table within
  the catalog are lost when this happens, and requests for the resource type
  can fail until the table has been created again.

All of the operations of the server are available, and the
`pathling.storage.cacheDatasets` setting behaves in the same way as it does
with a warehouse directory.

## Tables written by an earlier version

Earlier versions of the library wrote tables in a layout that the current
version does not read. When the server starts, it converts each table in the
schema that is in the earlier layout to the Parquet on FHIR layout, before it
serves any request. This is the same conversion that is applied to a warehouse
directory, and
[Upgrading a warehouse written by an earlier version](../configuration#upgrading-a-warehouse-written-by-an-earlier-version)
describes what it keeps, how long it takes and the memory that it needs.

Each table is replaced in place, as a new version of the same table. Its
history and the privileges that were granted on it within the catalog are kept.

Before it replaces a table, the server copies the table as it was to a second
table in the same schema, named `[resource type]_legacy_layout`, and logs a
warning naming the copy. For example, `synthea.au_core_1k.patient` is copied to
`synthea.au_core_1k.patient_legacy_layout`. The following rules apply to the
copy:

- It is a full copy, with data files of its own. It takes up as much storage as
  the table did, and it can be dropped once the conversion has been checked.
- It is not served, and it is not converted when the server next starts.
- A table of the same name that is already in the schema is dropped and
  replaced.
- The server needs to be able to create a table in the schema to write it.

To recover a table for use with an earlier version of the library, stop the
server and overwrite the table from its copy with Spark and Delta Lake, for
example:

```python
spark.read.table("synthea.au_core_1k.patient_legacy_layout") \
    .write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("synthea.au_core_1k.patient")
```

A table recovered in this way is converted again the next time the server
starts.

If a table cannot be converted, the server stops with an error naming the table
and the cause. Tables converted before the failure stay converted, and the next
start continues with the rest. A copy that was written before the failure is
left in the schema, and is replaced at the next start.

## Unity Catalog and Databricks

The server image includes the
[Unity Catalog Spark client](https://docs.unitycatalog.io/integrations/unity-catalog-spark/),
which can be used to connect to a Unity Catalog server, including the one within
a Databricks workspace.

The following configuration runs the server over the `au_core_1k` schema in the
`synthea` catalog of a Databricks workspace:

```yaml
pathling:
    storage:
        catalogSchema: synthea.au_core_1k
spark:
    sql:
        catalog:
            synthea: io.unitycatalog.spark.UCSingleCatalog
            synthea.uri: https://[workspace URL]
            synthea.token: [token]
    hadoop:
        fs:
            s3:
                impl: org.apache.hadoop.fs.s3a.S3AFileSystem
```

The name of the catalog in the Spark configuration (`synthea` in this example)
must be the name of the catalog in Unity Catalog. The `spark.hadoop.fs.s3.impl`
setting is needed because Unity Catalog reports the location of each table as
an `s3://` URL. The client obtains temporary credentials for the storage of
each table from Unity Catalog, so no storage credentials need to be given to
the server.

If you are using the [Helm chart](./kubernetes), put the token in
`pathling.secretConfig` so that it is stored in a Kubernetes secret:

```yaml
pathling:
    config:
        pathling.storage.catalogSchema: synthea.au_core_1k
        spark.sql.catalog.synthea: io.unitycatalog.spark.UCSingleCatalog
        spark.sql.catalog.synthea.uri: https://[workspace URL]
        spark.hadoop.fs.s3.impl: org.apache.hadoop.fs.s3a.S3AFileSystem
    secretConfig:
        spark.sql.catalog.synthea.token: [token]
```

Databricks describes the requirements for access from outside of Databricks in
[Access Databricks tables from Delta clients](https://docs.databricks.com/aws/en/external-access/unity-rest).
In summary:

- External data access must be enabled on the metastore.
- The principal that the token belongs to needs the `EXTERNAL USE SCHEMA`
  privilege on the schema. This is not implied by ownership of the schema.
- The principal needs `SELECT` on each table to read it, `MODIFY` to write to
  it, and `CREATE TABLE` on the schema for the server to create the table of a
  resource type that does not have one yet.
- A managed table can only be written to from outside of Databricks if it has
  [catalog commits](https://docs.databricks.com/aws/en/tables/features/catalog-commits)
  enabled. Tables that the server creates have this enabled.
- External clients cannot run table maintenance operations such as `OPTIMIZE`
  and `VACUUM` on managed tables. These need to be run from within Databricks.

The same page describes how to authenticate with an OAuth service principal
instead of a personal access token, which is the better option for a server
that runs for longer than the lifetime of a token.

The conversion of
[tables written by an earlier version](#tables-written-by-an-earlier-version)
replaces the schema of each table. Databricks accepts this from outside of
Databricks only for a table that meets both of these conditions:

- The table has catalog commits enabled. Databricks Runtime 18.0 and above can
  [enable catalog commits on an existing table](https://docs.databricks.com/aws/en/tables/features/catalog-commits#enable-existing).
- The table does not use
  [automatic liquid clustering](https://docs.databricks.com/aws/en/tables/automatic-liquid-clustering).
  A table that was created within Databricks can have this turned on. It can be
  turned off with `ALTER TABLE [table] CLUSTER BY NONE`.

The server stops with the error from Databricks if a table does not meet them.
The alternative is to write the table again from within Databricks, using the
current version of the library.
