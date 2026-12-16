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

import static org.apache.spark.sql.functions.lit;

import au.csiro.pathling.library.PathlingContext;
import io.delta.tables.DeltaTable;
import jakarta.annotation.Nonnull;
import java.util.Arrays;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;

/**
 * Migrates the resource tables of a {@link TableStore}, at startup, from the layout written before
 * Parquet on FHIR (the legacy layout) to the Parquet on FHIR layout, which is the only layout the
 * library reads.
 *
 * <p>Each resource table in the legacy layout is converted by {@link LegacyLayoutConversion} and
 * replaced in place. Before it is replaced, the store keeps the table as it was ({@link
 * TableStore#preserve}): as a shallow clone beside a table under the warehouse path, and as a copy
 * in a second table for a table in a catalog schema. Time travel on the table itself is not enough:
 * Delta removes log files older than its log retention period when it writes a checkpoint, which
 * the replacement can do, and the version before the migration then cannot be read. Tables already
 * in the Parquet on FHIR layout, or in no recognisable layout, are not written.
 *
 * <p>Each table is migrated by a single atomic replacement, so a migration that stops part of the
 * way through leaves every table in one layout or the other, and running it again continues with
 * the tables still in the legacy layout. A table that cannot be migrated fails the migration,
 * because the server cannot serve it.
 *
 * @author John Grimes
 */
@Slf4j
public class LayoutMigrator {

  /** The column holding the logical id of each resource. */
  private static final String ID = "id";

  @Nonnull private final PathlingContext context;

  @Nonnull private final TableStore store;

  /**
   * Constructs a new LayoutMigrator.
   *
   * @param context the Pathling context, used to convert the tables
   * @param store the store holding one table per resource type
   */
  public LayoutMigrator(@Nonnull final PathlingContext context, @Nonnull final TableStore store) {
    this.context = context;
    this.store = store;
  }

  /**
   * Migrates every resource table in the store that is in the legacy layout.
   *
   * @throws IllegalStateException if a table cannot be migrated, naming the table and the cause
   * @throws RuntimeException if the store cannot be listed
   */
  public void migrate() {
    store.list().stream()
        .filter(context::isResourceTypeSupported)
        .sorted()
        .forEach(this::migrateTable);
  }

  /**
   * Converts and replaces the table of one resource type if it is a Delta table in the legacy
   * layout.
   */
  private void migrateTable(@Nonnull final String resourceType) {
    final String tableName = store.describe(resourceType);
    try {
      if (!store.exists(resourceType)) {
        log.debug("Skipping {}, which is not a Delta table", tableName);
        return;
      }
      final DeltaTable table = store.deltaTable(resourceType);
      final Dataset<Row> data = table.toDF();
      if (!LegacyLayoutConversion.isLegacy(data.schema())) {
        return;
      }

      final long previousVersion = table.history(1).select("version").first().getLong(0);
      log.info(
          "Migrating the {} table at {} to the Parquet on FHIR layout", resourceType, tableName);
      // The conversion refuses a table that it cannot read before anything is kept or written.
      final Dataset<Row> converted =
          withIdColumn(LegacyLayoutConversion.convertIfLegacy(context, resourceType, data));
      final String kept = store.preserve(resourceType, previousVersion);
      store.replace(context, resourceType, converted);

      log.warn(
          "The {} table at {} has been migrated from the layout written by earlier releases of"
              + " Pathling to the Parquet on FHIR layout. {}. The table as it was before the"
              + " migration is kept as {}.",
          resourceType,
          tableName,
          LegacyLayoutConversion.LOSSES,
          kept);
      log.info(
          "Migrated the {} table, which now holds {} resources",
          resourceType,
          store.read(resourceType).count());
    } catch (final Exception e) {
      // Spark raises checked exceptions such as SparkException from Scala without declaring them,
      // so the catch is broad enough to name the table whatever the failure.
      throw new IllegalStateException(
          "Failed to migrate the "
              + resourceType
              + " table at "
              + tableName
              + " to the Parquet on FHIR layout: "
              + e.getMessage(),
          e);
    }
  }

  /**
   * Adds an id column to converted data that lacks one. The layout fits its schema to the data, so
   * an empty table converts to one without an id column, which the server selects and filters on
   * for every type - as {@link ResourceEncoding#empty} provides for a type with no table.
   */
  @Nonnull
  private static Dataset<Row> withIdColumn(@Nonnull final Dataset<Row> converted) {
    return Arrays.asList(converted.columns()).contains(ID)
        ? converted
        : converted.withColumn(ID, lit(null).cast(DataTypes.StringType));
  }
}
