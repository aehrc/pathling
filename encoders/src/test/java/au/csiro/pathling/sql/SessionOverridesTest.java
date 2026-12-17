/*
 * This is a modified version of the Bunsen library, originally published at
 * https://github.com/cerner/bunsen.
 *
 * Bunsen is copyright 2017 Cerner Innovation, Inc., and is licensed under
 * the Apache License, version 2.0 (http://www.apache.org/licenses/LICENSE-2.0).
 *
 * These modifications are copyright 2018-2026 Commonwealth Scientific
 * and Industrial Research Organisation (CSIRO) ABN 41 687 119 230.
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
package au.csiro.pathling.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import au.csiro.pathling.encoders.AnsiTestSupport;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.spark.SparkEnv;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.BlockManager;
import org.apache.spark.storage.CacheId;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import scala.Option;

/**
 * Tests for {@link SessionOverrides}, covering only what a write through a sink does not show: the
 * release of the copy's artifact references, the refusal of a session that is not classic, and a
 * guard against Spark upgrades changing how a write from the copy is stored.
 */
class SessionOverridesTest {

  private static final String OUTPUT_TIMESTAMP_TYPE = "spark.sql.parquet.outputTimestampType";

  private static SparkSession spark;

  @TempDir Path tempDir;

  @BeforeAll
  static void setUp() {
    spark =
        AnsiTestSupport.configureAnsiMode(
            SparkSession.builder()
                .master("local[*]")
                .appName("testing")
                .config("spark.driver.bindAddress", "localhost")
                .config("spark.driver.host", "localhost")
                .config("spark.ui.enabled", "false")
                .getOrCreate());
  }

  /**
   * Makes a session of its own for a test, so that its settings and artifacts do not reach the
   * shared session.
   */
  @Nonnull
  private static org.apache.spark.sql.classic.SparkSession newParent() {
    return ((org.apache.spark.sql.classic.SparkSession) spark).cloneSession();
  }

  /** Adds a cached artifact block to a session, and returns the identifier of its block. */
  @Nonnull
  private CacheId addCachedArtifact(
      @Nonnull final org.apache.spark.sql.classic.SparkSession session, @Nonnull final String hash)
      throws IOException {
    final Path staging = Files.write(tempDir.resolve(hash), new byte[] {1, 2, 3});
    session.artifactManager().addArtifact(Path.of("cache", hash), staging, Option.empty(), true);
    return CacheId.apply(session.sessionUUID(), hash);
  }

  private static boolean blockExists(@Nonnull final CacheId blockId) {
    final BlockManager blockManager = SparkEnv.get().blockManager();
    return blockManager.getStatus(blockId).isDefined();
  }

  @Test
  void releasesArtifactReferencesOfTheCopyAfterTheAction() throws IOException {
    final org.apache.spark.sql.classic.SparkSession parent = newParent();
    final CacheId blockId = addCachedArtifact(parent, "released-after-action");

    final long count =
        SessionOverrides.withOverrides(
            parent.range(3).toDF(), Map.of(), (dataset, session) -> dataset.count());
    assertEquals(3, count);
    // The parent still holds its own reference, so the block is still there.
    assertTrue(blockExists(blockId));

    // Once the parent releases its reference, no reference is left, so the block is removed.
    parent.artifactManager().close();
    assertFalse(blockExists(blockId));
  }

  @Test
  void releasesArtifactReferencesOfTheCopyWhenTheActionThrows() throws IOException {
    final org.apache.spark.sql.classic.SparkSession parent = newParent();
    final CacheId blockId = addCachedArtifact(parent, "released-after-failure");
    final Dataset<Row> dataset = parent.range(3).toDF();
    final Map<String, String> settings = Map.of();
    final SessionAction<Long> failing =
        (data, session) -> {
          throw new IllegalArgumentException("Action failed.");
        };

    assertThrows(
        IllegalArgumentException.class,
        () -> SessionOverrides.withOverrides(dataset, settings, failing));
    assertTrue(blockExists(blockId));

    parent.artifactManager().close();
    assertFalse(blockExists(blockId));
  }

  @Test
  void refusesADatasetWhoseSessionIsNotClassic() {
    final SparkSession connectSession = mock(SparkSession.class);
    @SuppressWarnings("unchecked")
    final Dataset<Row> dataset = mock(Dataset.class);
    when(dataset.sparkSession()).thenReturn(connectSession);
    final Map<String, String> settings = Map.of();
    final SessionAction<Long> action = (data, session) -> data.count();

    final IllegalStateException error =
        assertThrows(
            IllegalStateException.class,
            () -> SessionOverrides.withOverrides(dataset, settings, action));
    assertTrue(error.getMessage().contains("classic Spark session"), error.getMessage());
  }

  @Test
  void writesMicrosecondTimestampsFromAnInt96SessionAndLeavesItUnchanged() throws IOException {
    final org.apache.spark.sql.classic.SparkSession parent = newParent();
    parent.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    final Dataset<Row> data =
        parent.sql(
            "SELECT TIMESTAMP '2020-03-04 05:06:07.123456' AS ts"
                + " UNION ALL SELECT TIMESTAMP '0001-01-01 00:00:00' AS ts");
    final String output = tempDir.resolve("output").toString();

    SessionOverrides.withOverrides(
        data,
        Map.of(OUTPUT_TIMESTAMP_TYPE, "TIMESTAMP_MICROS"),
        (dataset, session) -> {
          dataset.write().parquet(output);
          return null;
        });

    // Every file written stores the column as INT64 microseconds adjusted to UTC.
    final List<PrimitiveType> columnTypes = readColumnTypes(Path.of(output), "ts");
    assertFalse(columnTypes.isEmpty());
    for (final PrimitiveType columnType : columnTypes) {
      assertEquals(PrimitiveTypeName.INT64, columnType.getPrimitiveTypeName());
      assertEquals(
          LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS),
          columnType.getLogicalTypeAnnotation());
    }
    // The values read back are those written.
    assertEquals(
        data.orderBy("ts").collectAsList(),
        parent.read().parquet(output).orderBy("ts").collectAsList());
    // The parent keeps its setting, and still runs a query.
    assertEquals("INT96", parent.conf().get(OUTPUT_TIMESTAMP_TYPE));
    assertEquals(3, parent.range(3).count());
  }

  /** Reads the type of a column from the footer of each Parquet file in a directory. */
  @Nonnull
  private static List<PrimitiveType> readColumnTypes(
      @Nonnull final Path directory, @Nonnull final String column) throws IOException {
    final List<Path> files;
    try (final Stream<Path> paths = Files.list(directory)) {
      files = paths.filter(path -> path.toString().endsWith(".parquet")).toList();
    }
    final Configuration configuration = new Configuration();
    final List<PrimitiveType> types = new ArrayList<>();
    for (final Path file : files) {
      try (final ParquetFileReader reader =
          ParquetFileReader.open(
              HadoopInputFile.fromPath(
                  new org.apache.hadoop.fs.Path(file.toUri()), configuration))) {
        types.add(
            reader.getFooter().getFileMetaData().getSchema().getType(column).asPrimitiveType());
      }
    }
    return types;
  }
}
