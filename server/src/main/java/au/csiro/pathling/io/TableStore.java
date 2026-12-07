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

import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.sink.DataSinkBuilder;
import au.csiro.pathling.library.io.sink.WriteDetails;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import io.delta.tables.DeltaTable;
import jakarta.annotation.Nonnull;
import java.util.Set;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/**
 * The place where the server keeps one Delta table per resource type. Every component that reads or
 * writes resource tables goes through this interface, so that it behaves the same whether the
 * tables are directories within the warehouse ({@link PathTableStore}) or tables within a Spark
 * catalog schema ({@link CatalogTableStore}).
 *
 * <p>For example, {@code store.deltaTable("Patient")} resolves to {@code
 * [warehouseUrl]/[databaseName]/Patient.parquet} in a path store, and to {@code
 * [catalogSchema].Patient} in a catalog store.
 *
 * @author John Grimes
 */
public interface TableStore {

  /**
   * Lists the resource type codes that have an entry in the store. An entry is not guaranteed to be
   * a Delta table, or to name a resource type the encoders support; callers check with {@link
   * #exists} and the encoders as they need to.
   *
   * @return the resource type codes present in the store
   * @throws RuntimeException if the store cannot be listed
   */
  @Nonnull
  Set<String> list();

  /**
   * Checks whether a Delta table exists for a resource type.
   *
   * @param resourceCode the resource type code, e.g. "Patient"
   * @return true if a Delta table exists for the resource type
   */
  boolean exists(@Nonnull String resourceCode);

  /**
   * Gets the Delta table for a resource type, for merges, deletes and history queries. The table
   * must exist.
   *
   * @param resourceCode the resource type code
   * @return the Delta table
   */
  @Nonnull
  DeltaTable deltaTable(@Nonnull String resourceCode);

  /**
   * Reads the current contents of the table for a resource type. The table must exist.
   *
   * @param resourceCode the resource type code
   * @return the current contents of the table
   */
  @Nonnull
  Dataset<Row> read(@Nonnull String resourceCode);

  /**
   * Reads the contents of the table for a resource type as they were at a Delta version. The table
   * must exist.
   *
   * @param resourceCode the resource type code
   * @param version the Delta version to read
   * @return the contents of the table at the given version
   */
  @Nonnull
  Dataset<Row> readVersion(@Nonnull String resourceCode, long version);

  /**
   * Writes every resource type held by a sink builder into the store, using the save mode set on
   * the builder.
   *
   * @param sink the sink builder holding the source data and save mode
   * @return the details of what was written
   */
  @Nonnull
  WriteDetails save(@Nonnull DataSinkBuilder sink);

  /**
   * Creates a data source holding the table of each resource type present in the store when this
   * method is called.
   *
   * @param context the Pathling context
   * @return a data source over the tables in the store
   */
  @Nonnull
  QueryableDataSource source(@Nonnull PathlingContext context);

  /**
   * Keeps the table for a resource type as it is at a Delta version, somewhere that {@link
   * #replace} does not reach, so that the table can be replaced without losing what it held.
   * Whatever an earlier call kept for the resource type is replaced. The table must exist.
   *
   * <p>For example, {@code store.preserve("Patient", 3)} keeps version 3 of the Patient table at
   * {@code [warehouseUrl]/[databaseName]/Patient.legacy-layout} in a path store, and in the table
   * {@code [catalogSchema].Patient_legacy_layout} in a catalog store.
   *
   * @param resourceCode the resource type code
   * @param version the Delta version of the table to keep
   * @return what was kept and where, as a phrase for log messages that completes "The table as it
   *     was is kept as ..."
   */
  @Nonnull
  String preserve(@Nonnull String resourceCode, long version);

  /**
   * Replaces the contents and the schema of the table for a resource type in a single commit. The
   * table itself is kept, along with its history. The table must exist.
   *
   * @param context the Pathling context
   * @param resourceCode the resource type code
   * @param data the new contents of the table
   */
  void replace(
      @Nonnull PathlingContext context, @Nonnull String resourceCode, @Nonnull Dataset<Row> data);

  /**
   * Names the table for a resource type, for use in log and error messages.
   *
   * @param resourceCode the resource type code
   * @return the path or name of the table
   */
  @Nonnull
  String describe(@Nonnull String resourceCode);
}
