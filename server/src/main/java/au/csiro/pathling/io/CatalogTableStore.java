/*
 * Copyright © 2018-2026 Commonwealth Scientific and Industrial Research
 * Organisation (CSIRO) ABN 41 687 119 230.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package au.csiro.pathling.io;

import au.csiro.pathling.encoders.ResourceTypes;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.sink.DataSinkBuilder;
import au.csiro.pathling.library.io.sink.WriteDetails;
import au.csiro.pathling.library.io.source.DatasetSource;
import au.csiro.pathling.library.io.source.LayoutDetector;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import au.csiro.pathling.library.io.source.UnsupportedLayoutException;
import io.delta.tables.DeltaTable;
import jakarta.annotation.Nonnull;
import java.util.Arrays;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

/**
 * A {@link TableStore} that keeps the Delta table for each resource type as a table named after the
 * resource type within a Spark catalog schema, e.g. {@code synthea.au_core_1k.patient}. This is the
 * layout written by {@code write().tables(schema)} in the library API.
 *
 * <p>The catalog is whichever one the schema name resolves to in the Spark session: the session
 * catalog, or a catalog registered through a {@code spark.sql.catalog.[name]} setting such as the
 * Unity Catalog client.
 *
 * <p>Catalogs fold table names to lower case, so a table is listed under its resource type without
 * regard to the case of its name. A table that is not in Delta format is treated as absent, because
 * merge, delete, history and time travel all depend on Delta.
 *
 * @author John Grimes
 */
@Slf4j
public class CatalogTableStore implements TableStore {

  /**
   * The form a resource type code must take to be used as a table name. Resource type codes reach
   * this class from request URLs, so anything else is refused rather than quoted.
   */
  private static final Pattern RESOURCE_CODE = Pattern.compile("[A-Za-z][A-Za-z0-9]*");

  /**
   * The suffix of the name of the table in which {@link #preserve} keeps a copy of a table. No
   * resource type code contains an underscore, so the copy is never taken for a resource table.
   */
  private static final String COPY_SUFFIX = "_legacy_layout";

  @Nonnull private final SparkSession spark;

  /** The schema name as configured, e.g. {@code synthea.au_core_1k}. */
  @Nonnull private final String schema;

  /** The schema name with each part quoted, for use in SQL and table identifiers. */
  @Nonnull private final String quotedSchema;

  /**
   * Constructs a new CatalogTableStore, checking that the schema exists.
   *
   * @param spark the Spark session
   * @param schema the name of the schema, optionally qualified with the name of its catalog
   * @throws IllegalStateException if the schema does not exist
   */
  public CatalogTableStore(@Nonnull final SparkSession spark, @Nonnull final String schema) {
    this.spark = spark;
    this.schema = schema;
    this.quotedSchema =
        Arrays.stream(schema.split("\\."))
            .map(CatalogTableStore::quote)
            .collect(Collectors.joining("."));
    // The server does not create schemas. A schema that is absent is almost always a mistake in
    // the setting, and serving an empty dataset in its place would hide that.
    if (!spark.catalog().databaseExists(quotedSchema)) {
      throw new IllegalStateException(
          "The catalog schema '"
              + schema
              + "' named by pathling.storage.catalogSchema does not exist");
    }
  }

  /**
   * Lists the tables in the schema whose names match a supported resource type.
   *
   * @return the canonical resource type code of each matching table
   * @throws IllegalStateException if the schema cannot be listed
   */
  @Nonnull
  @Override
  public Set<String> list() {
    try {
      // SHOW TABLES is a single request to the catalog, where the Spark catalog API loads the
      // metadata of every table it lists. It also returns temporary views, which belong to the
      // session rather than the schema.
      return spark
          .sql("SHOW TABLES IN " + quotedSchema)
          .filter("NOT isTemporary")
          .select("tableName")
          .collectAsList()
          .stream()
          .map(row -> row.getString(0))
          .map(ResourceTypes::matchSupportedResourceType)
          .flatMap(Optional::stream)
          .collect(Collectors.toUnmodifiableSet());
    } catch (final Exception e) {
      // Spark raises analysis failures, such as a schema that no longer exists, as checked
      // exceptions that Scala does not declare. Callers that tolerate a listing failure catch
      // unchecked exceptions.
      throw new IllegalStateException("Failed to list the tables in the schema " + schema, e);
    }
  }

  @Override
  public boolean exists(@Nonnull final String resourceCode) {
    // The catalog resolves a table name in any case, so that "patient" and "Patient" would both
    // find the Patient table. Only the canonical code has a table, as it does under the warehouse
    // path. This also rules out anything that is not a resource type code.
    final boolean canonical =
        ResourceTypes.matchSupportedResourceType(resourceCode)
            .filter(resourceCode::equals)
            .isPresent();
    if (!canonical) {
      return false;
    }
    final String tableName = tableName(resourceCode);
    try {
      DeltaTable.forName(spark, tableName);
      return true;
    } catch (final Exception e) {
      // Delta reports a missing table, and a table in another format, as an analysis failure.
      // Anything else, such as a catalog that cannot be reached, is not evidence that the table
      // is absent.
      if (e instanceof AnalysisException) {
        return false;
      }
      throw e;
    }
  }

  @Nonnull
  @Override
  public DeltaTable deltaTable(@Nonnull final String resourceCode) {
    return DeltaTable.forName(spark, tableName(resourceCode));
  }

  @Nonnull
  @Override
  public Dataset<Row> read(@Nonnull final String resourceCode) {
    return spark.read().table(tableName(resourceCode));
  }

  @Nonnull
  @Override
  public Dataset<Row> readVersion(@Nonnull final String resourceCode, final long version) {
    return spark.read().option("versionAsOf", version).table(tableName(resourceCode));
  }

  @Nonnull
  @Override
  public WriteDetails save(@Nonnull final DataSinkBuilder sink) {
    // The catalog sink looks up existing tables through the active session of the calling thread,
    // which request and job threads do not necessarily have.
    SparkSession.setActiveSession(spark);
    return sink.tables(quotedSchema, "delta");
  }

  /**
   * Creates a data source holding the Delta table of each resource type in the schema. The tables
   * are resolved once, here, so that reading a resource type does not go back to the catalog to
   * find out which tables exist.
   *
   * <p>A table in another format is left out, with a warning.
   *
   * @param context the Pathling context
   * @return a data source over the Delta tables in the schema
   * @throws IllegalStateException if a table is in a layout the library does not read, such as the
   *     layout written by earlier releases of Pathling, which {@link LayoutMigrator} converts when
   *     the server starts
   */
  @Nonnull
  @Override
  public QueryableDataSource source(@Nonnull final PathlingContext context) {
    final DatasetSource source = new DatasetSource(context);
    for (final String resourceCode : list()) {
      if (!exists(resourceCode)) {
        log.warn(
            "The table {} is not a Delta table. It will not be served. An import with the "
                + "overwrite save mode will replace it, and other writes to the {} resource type "
                + "will fail until it is removed or converted to Delta.",
            describe(resourceCode),
            resourceCode);
        continue;
      }
      final Dataset<Row> table = read(resourceCode);
      try {
        LayoutDetector.check(resourceCode, table.schema());
      } catch (final UnsupportedLayoutException e) {
        throw new IllegalStateException(
            "The table " + describe(resourceCode) + " cannot be served. " + e.getMessage(), e);
      }
      source.dataset(resourceCode, table);
    }
    return source;
  }

  /**
   * Keeps the table as a copy in a second table in the schema, named {@code [resource
   * type]_legacy_layout}. The copy holds data files of its own, so it takes up as much storage as
   * the table does, and it does not depend on the table. Catalogs do not all offer anything
   * cheaper: the Unity Catalog client refuses a shallow clone, and cannot rename a table.
   *
   * <p>A table of that name left by an earlier call is dropped first.
   */
  @Nonnull
  @Override
  public String preserve(@Nonnull final String resourceCode, final long version) {
    final Dataset<Row> table = readVersion(resourceCode, version);
    final String copyName = resourceCode + COPY_SUFFIX;
    final String quotedCopyName = quotedSchema + "." + quote(copyName);
    spark.sql("DROP TABLE IF EXISTS " + quotedCopyName);
    table.write().format("delta").saveAsTable(quotedCopyName);
    return "a copy in the table "
        + schema
        + "."
        + copyName
        + ", which holds data files of its own and can be dropped once it is no longer needed";
  }

  @Override
  public void replace(
      @Nonnull final PathlingContext context,
      @Nonnull final String resourceCode,
      @Nonnull final Dataset<Row> data) {
    // The library's catalog sink overwrites a table by dropping it and creating it again. That
    // loses the history of the table and the privileges granted on it, and leaves no table at all
    // if the server stops in between. An overwrite of the schema replaces the table in one commit.
    data.write()
        .format("delta")
        .mode(SaveMode.Overwrite)
        .option("overwriteSchema", "true")
        .saveAsTable(tableName(resourceCode));
  }

  @Nonnull
  @Override
  public String describe(@Nonnull final String resourceCode) {
    return schema + "." + resourceCode;
  }

  @Override
  public String toString() {
    return schema;
  }

  /**
   * Builds the quoted, qualified name of the table for a resource type.
   *
   * @param resourceCode the resource type code
   * @return the table name, e.g. {@code `synthea`.`au_core_1k`.`Patient`}
   * @throws IllegalArgumentException if the resource type code is not a plain identifier
   */
  @Nonnull
  private String tableName(@Nonnull final String resourceCode) {
    if (!RESOURCE_CODE.matcher(resourceCode).matches()) {
      throw new IllegalArgumentException("Not a resource type code: " + resourceCode);
    }
    return quotedSchema + "." + quote(resourceCode);
  }

  @Nonnull
  private static String quote(@Nonnull final String identifier) {
    return "`" + identifier.replace("`", "``") + "`";
  }
}
