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

import static au.csiro.pathling.library.io.FileSystemPersistence.safelyJoinPaths;

import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.sink.DataSinkBuilder;
import au.csiro.pathling.library.io.sink.WriteDetails;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import io.delta.tables.DeltaTable;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * A {@link TableStore} that keeps the Delta table for each resource type in a directory named
 * {@code [resource type].parquet} under the warehouse database path, e.g. {@code
 * s3a://warehouse/default/Patient.parquet}.
 *
 * @author John Grimes
 */
public class PathTableStore implements TableStore {

  /** The directory-name suffix under which each resource type's Delta table is stored. */
  private static final String TABLE_SUFFIX = ".parquet";

  @Nonnull private final SparkSession spark;

  @Nonnull private final String databasePath;

  /**
   * Constructs a new PathTableStore.
   *
   * @param spark the Spark session
   * @param databasePath the path to the database directory, which need not exist yet
   */
  public PathTableStore(@Nonnull final SparkSession spark, @Nonnull final String databasePath) {
    this.spark = spark;
    this.databasePath = databasePath;
  }

  /**
   * Lists the directories in the database path that carry the table suffix. A database path that
   * does not exist has no entries.
   *
   * @return the directory names, with the suffix removed
   * @throws UncheckedIOException if the database path cannot be listed
   */
  @Nonnull
  @Override
  public Set<String> list() {
    try {
      final Path databaseDir = new Path(databasePath);
      final FileSystem fileSystem =
          databaseDir.getFileSystem(spark.sparkContext().hadoopConfiguration());
      if (!fileSystem.exists(databaseDir)) {
        return Set.of();
      }
      return Arrays.stream(fileSystem.listStatus(databaseDir))
          .filter(FileStatus::isDirectory)
          .map(status -> status.getPath().getName())
          .filter(name -> name.endsWith(TABLE_SUFFIX))
          .map(name -> name.substring(0, name.length() - TABLE_SUFFIX.length()))
          .collect(Collectors.toUnmodifiableSet());
    } catch (final IOException e) {
      throw new UncheckedIOException("Failed to list " + databasePath, e);
    }
  }

  @Override
  public boolean exists(@Nonnull final String resourceCode) {
    return DeltaTable.isDeltaTable(spark, describe(resourceCode));
  }

  @Nonnull
  @Override
  public DeltaTable deltaTable(@Nonnull final String resourceCode) {
    return DeltaTable.forPath(spark, describe(resourceCode));
  }

  @Nonnull
  @Override
  public Dataset<Row> read(@Nonnull final String resourceCode) {
    return spark.read().format("delta").load(describe(resourceCode));
  }

  @Nonnull
  @Override
  public Dataset<Row> readVersion(@Nonnull final String resourceCode, final long version) {
    return spark.read().format("delta").option("versionAsOf", version).load(describe(resourceCode));
  }

  @Override
  public void save(@Nonnull final DataFrameWriter<Row> writer, @Nonnull final String resourceCode) {
    writer.format("delta").save(describe(resourceCode));
  }

  @Nonnull
  @Override
  public WriteDetails save(@Nonnull final DataSinkBuilder sink) {
    return sink.delta(databasePath);
  }

  @Nonnull
  @Override
  public QueryableDataSource source(@Nonnull final PathlingContext context) {
    return context.read().delta(databasePath);
  }

  @Nonnull
  @Override
  public String describe(@Nonnull final String resourceCode) {
    return safelyJoinPaths(databasePath, resourceCode + TABLE_SUFFIX);
  }

  @Override
  public String toString() {
    return databasePath;
  }
}
