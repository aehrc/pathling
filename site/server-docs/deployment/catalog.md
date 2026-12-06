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
- Tables in the layout written by earlier releases of Pathling are not migrated
  at startup, as tables in a warehouse directory are. The server will not start
  while the schema holds such a table. Write the table again with this release
  of the library, or remove it.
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
