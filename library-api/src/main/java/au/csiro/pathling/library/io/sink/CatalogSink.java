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

package au.csiro.pathling.library.io.sink;

import static au.csiro.pathling.library.io.sink.DeltaSink.merge;

import au.csiro.pathling.io.source.DataSource;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.SaveMode;
import au.csiro.pathling.library.io.source.LayoutDetector;
import io.delta.tables.DeltaTable;
import jakarta.annotation.Nonnull;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * A data sink that writes data to a managed table within the Spark catalog.
 *
 * @author John Grimes
 */
class CatalogSink implements DataSink {

  @Nonnull private final PathlingContext context;

  @Nonnull private final SaveMode saveMode;

  @Nonnull private final Optional<String> schema;

  @Nonnull private final Optional<String> format;

  /**
   * Constructs a CatalogSink with the specified PathlingContext and import mode.
   *
   * @param context the PathlingContext to use
   * @param saveMode the SaveMode to use when writing data
   */
  CatalogSink(@Nonnull final PathlingContext context, @Nonnull final SaveMode saveMode) {
    this.context = context;
    this.saveMode = saveMode;
    this.schema = Optional.empty(); // Schema not specified
    this.format = Optional.empty(); // Format not specified
  }

  /**
   * Constructs a CatalogSink with the specified PathlingContext, import mode, and schema.
   *
   * @param context the PathlingContext to use
   * @param saveMode the SaveMode to use when writing data
   * @param schema the schema to qualify the table names, if any
   */
  CatalogSink(
      @Nonnull final PathlingContext context,
      @Nonnull final SaveMode saveMode,
      @Nonnull final String schema) {
    this.context = context;
    this.saveMode = saveMode;
    this.schema = Optional.of(schema);
    this.format = Optional.empty(); // Format not specified
  }

  /**
   * Constructs a CatalogSink with the specified PathlingContext, import mode, schema, and format.
   *
   * @param context the PathlingContext to use
   * @param saveMode the SaveMode to use when writing data
   * @param schema the schema to qualify the table names, if any
   * @param format the format to use when writing data
   */
  CatalogSink(
      @Nonnull final PathlingContext context,
      @Nonnull final SaveMode saveMode,
      @Nonnull final String schema,
      @Nonnull final String format) {
    this.context = context;
    this.saveMode = saveMode;
    this.schema = Optional.of(schema);
    this.format = Optional.of(format);
  }

  /**
   * Writes every resource type of the source to its table.
   *
   * <p>Every resource type is read and its data classified, and every table an append or a merge
   * would write into is classified, before anything is written, so that a refusal of any kind
   * leaves every table as it was rather than some written and some not (FR-037a, FR-067).
   *
   * <p>The tables are written, and merged into, so that they store timestamps as {@code INT64}
   * microseconds adjusted to UTC, whatever the session writes timestamps as (decision 138).
   * Dropping a table, and reading the tables that exist, stay on the user's session, which is made
   * to see each table as it is after the write.
   *
   * @param source the data to write
   * @return the tables written
   * @throws au.csiro.pathling.library.io.source.UnsupportedLayoutException if the data of a type
   *     has no supported layout column, if a table the write would append to or merge into is in a
   *     layout this release does not read, or if the source refuses its own data
   */
  @Override
  @Nonnull
  public WriteDetails write(@Nonnull final DataSource source) {
    final Map<String, Dataset<Row>> datasets = new LinkedHashMap<>();
    source.getResourceTypes().forEach(type -> datasets.put(type, source.read(type)));
    // Data without a supported layout column is refused in every save mode, so that every table
    // this sink writes identifies its layout (FR-067).
    datasets.forEach((type, dataset) -> LayoutDetector.checkBatch(type, dataset.schema()));
    if (saveMode == SaveMode.APPEND || saveMode == SaveMode.MERGE) {
      datasets.keySet().forEach(this::checkTargetLayout);
    }

    final List<FileInformation> fileInfos = new ArrayList<>();
    for (final Map.Entry<String, Dataset<Row>> entry : datasets.entrySet()) {
      final String resourceType = entry.getKey();
      final Dataset<Row> dataset = entry.getValue();
      final String tableName = getTableName(resourceType);

      fileInfos.add(new FileInformation(resourceType, tableName));

      switch (saveMode) {
        case ERROR_IF_EXISTS, IGNORE ->
            writeTable(
                tableName,
                resourceType,
                dataset,
                (data, session) -> writeDataset(data, tableName, saveMode));
        case APPEND -> append(resourceType, dataset, tableName);
        case OVERWRITE -> {
          if (format.isPresent() && "delta".equals(format.get())) {
            // This is to work around a bug relating to Delta tables not being able to be
            // overwritten,
            // due to their inability to handle the truncate operation that Spark performs when
            // overwriting a table.
            // The table is dropped inside the write, so that a session the write refuses leaves
            // the table as it was.
            writeTable(
                tableName,
                resourceType,
                dataset,
                (data, session) -> {
                  context.getSpark().sql("DROP TABLE IF EXISTS " + tableName);
                  writeDataset(data, tableName, SaveMode.ERROR_IF_EXISTS);
                });
          } else {
            // Use standard overwrite for non-Delta formats.
            writeTable(
                tableName,
                resourceType,
                dataset,
                (data, session) -> writeDataset(data, tableName, saveMode));
          }
        }
        case MERGE -> {
          if (deltaTableExists(tableName)) {
            // If the table already exists, merge the data in, binding the table to the session
            // the merge is written from.
            writeTable(
                tableName,
                resourceType,
                dataset,
                (data, session) ->
                    merge(context, resourceType, DeltaTable.forName(session, tableName), data));
          } else {
            // If the table does not exist, create it.
            writeTable(
                tableName,
                resourceType,
                dataset,
                (data, session) -> writeDataset(data, tableName, SaveMode.ERROR_IF_EXISTS));
          }
        }
        default -> throw new IllegalStateException("Unexpected save mode: " + saveMode);
      }
    }
    return new WriteDetails(fileInfos);
  }

  /**
   * Appends to a table, widening it where it is a Delta table and refusing a batch whose schema
   * differs from it where it is not (decision 86, FR-042).
   *
   * <p>A Delta table is widened to admit fields only the batch carries, as every other write into
   * an existing Delta table is. A table in another format cannot be: Spark refuses a differing
   * append at every level, narrower included, and there is no public route to add a nested field to
   * its stored schema. Such an append is refused here instead, before anything is written, with a
   * message naming the difference and the remedy. Field order is not a difference, because an
   * append places fields by name.
   *
   * @param resourceType the resource type of the batch
   * @param dataset the batch to append
   * @param tableName the name of the table to append to
   * @throws IllegalArgumentException if the table exists, is not a Delta table, and its schema
   *     differs from the batch's
   */
  private void append(
      @Nonnull final String resourceType,
      @Nonnull final Dataset<Row> dataset,
      @Nonnull final String tableName) {
    if (context.getSpark().catalog().tableExists(tableName)) {
      if (deltaTableExists(tableName)) {
        writeTable(
            tableName,
            resourceType,
            dataset,
            (data, session) -> writeDataset(data, tableName, SaveMode.APPEND, true));
        return;
      }
      final List<String> differences =
          SchemaDifferences.between(context.getSpark().table(tableName).schema(), dataset.schema());
      if (!differences.isEmpty()) {
        throw new IllegalArgumentException(
            "Cannot append to table "
                + tableName
                + ", which is not a Delta table, because the schema of the data differs from the"
                + " table's: "
                + String.join("; ", differences)
                + ". Only a Delta table can be widened to admit the data. Write to a Delta table"
                + " instead, or write to a path and read it with the Parquet source, which"
                + " merges the schemas of its files.");
      }
    }
    writeTable(
        tableName,
        resourceType,
        dataset,
        (data, session) -> writeDataset(data, tableName, SaveMode.APPEND));
  }

  /**
   * Runs a write or a merge into a table so that it stores timestamps as microseconds, then
   * refreshes the user's session's view of the table.
   *
   * <p>The write may run from a copy of the user's session, and a session keeps its own cache of
   * the tables it has read, which the copy does not share. Without the refresh, the user's session
   * would go on reading the table as it was before the write: missing appended rows, or failing on
   * files an overwrite removed. The refresh only invalidates cached metadata, so it is made after
   * every write, whichever session it ran from, and after a write that fails too, as it may have
   * changed the table before failing.
   *
   * @param tableName the name of the table written
   * @param resourceType the resource type written, for the log
   * @param dataset the data to write
   * @param write the write, which receives the data and the session to write it from
   */
  private void writeTable(
      @Nonnull final String tableName,
      @Nonnull final String resourceType,
      @Nonnull final Dataset<Row> dataset,
      @Nonnull final BiConsumer<Dataset<Row>, SparkSession> write) {
    try {
      MicrosecondWrites.write(resourceType, dataset, write);
    } finally {
      // A failed write may leave no table to refresh, and a refresh that failed for that reason
      // would hide the write's own error.
      if (context.getSpark().catalog().tableExists(tableName)) {
        context.getSpark().catalog().refreshTable(tableName);
      }
    }
  }

  private void writeDataset(
      @Nonnull final Dataset<Row> dataset,
      @Nonnull final String tableName,
      @Nonnull final SaveMode saveMode) {
    writeDataset(dataset, tableName, saveMode, false);
  }

  private void writeDataset(
      @Nonnull final Dataset<Row> dataset,
      @Nonnull final String tableName,
      @Nonnull final SaveMode saveMode,
      final boolean mergeSchema) {
    final DataFrameWriter<Row> writer = dataset.write();

    // Widen an existing Delta table to admit the fields only the data carries.
    if (mergeSchema) {
      writer.option("mergeSchema", "true");
    }

    // Apply save mode if it has a Spark equivalent.
    saveMode.getSparkSaveMode().ifPresent(writer::mode);

    // Apply format if specified.
    format.ifPresent(writer::format);

    writer.saveAsTable(tableName);
  }

  /**
   * Refuses a write into an existing table in a layout this release does not read, before the write
   * could widen the table to carry both layouts, or fail on the difference between them. The
   * table's schema is read from the catalog.
   *
   * <p>An append writes into any existing table and a merge into an existing Delta table. A merge
   * into an existing table of another format fails regardless, so checking every existing table
   * refuses nothing that would otherwise have been written.
   *
   * @param resourceType the resource type whose table is checked
   */
  private void checkTargetLayout(@Nonnull final String resourceType) {
    final String tableName = getTableName(resourceType);
    if (context.getSpark().catalog().tableExists(tableName)) {
      LayoutDetector.check(resourceType, context.getSpark().table(tableName).schema());
    }
  }

  /**
   * Gets the table name for the given resource type.
   *
   * @param resourceType the resource type to get the table name for
   * @return the name of the table for the given resource type, qualified by the specified schema if
   *     one is provided
   */
  @Nonnull
  private String getTableName(@Nonnull final String resourceType) {
    return schema.map(s -> String.join(".", s, resourceType)).orElse(resourceType);
  }

  /**
   * Checks if a Delta table exists by attempting to access it via DeltaTable.forName, from the
   * user's session. This method catches any exceptions that occur during table access to determine
   * existence.
   *
   * @param tableName the name of the table to check
   * @return true if the Delta table exists, false otherwise
   */
  private boolean deltaTableExists(@Nonnull final String tableName) {
    try {
      DeltaTable.forName(context.getSpark(), tableName);
      return true;
    } catch (final Exception e) {
      // Table does not exist or is not a Delta table.
      return false;
    }
  }
}
