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
package au.csiro.pathling.library.io.source;

import static au.csiro.pathling.library.io.LayoutFixtures.PATIENT_TABLE;
import static au.csiro.pathling.library.io.LayoutFixtures.newPatients;
import static au.csiro.pathling.library.io.LayoutFixtures.previousPatients;
import static au.csiro.pathling.library.io.LayoutFixtures.writeDelta;
import static au.csiro.pathling.library.io.LayoutFixtures.writeParquet;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.encoders.AnsiTestSupport;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.TestHelpers;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.StorageStatistics;
import org.apache.spark.sql.DataFrameReader;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.delta.DeltaLog;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Tests layout detection as data is read through the Parquet, Delta and catalog sources (US7,
 * FR-037 to FR-040, FR-066, T041 to T044). Detection cannot be disabled, so every refusal applies
 * to every source (FR-040).
 *
 * <p>The previous-layout data is written by the previous encoder, and the conforming data by
 * encoding FHIR JSON, so that each source is exercised on what is actually stored.
 *
 * @author Piotr Szul
 */
class FileSourceDetectionTest {

  /** The opening of the message refusing the previous encoder's Patients. */
  private static final String PREVIOUS_PATIENT_MESSAGE_START =
      "The Patient data is stored in the layout written by earlier releases of Pathling, "
          + "not the Parquet on FHIR layout this release expects. "
          + "Fields identifying the earlier layout: ";

  /** The remedy the message closes with, for data in the previous layout alone. */
  private static final String REMEDY =
      ". Re-import the data from its source with this release, into a new location or "
          + "by overwriting this one. Where there is no source, the legacy export, the "
          + "au.csiro.pathling:legacy-export artifact, converts the data to NDJSON for "
          + "re-import. Data in the earlier layout cannot be converted in place.";

  /** The opening of the message refusing Patients without a layout column. */
  private static final String NO_LAYOUT_COLUMN_MESSAGE_START =
      "The Patient data has no layout column: it does not carry __pof_v1, ";

  /** The remedy for data mixing the two layouts. */
  private static final String MIXED_REMEDY =
      "Re-import the data from its source with this release, into a new location or "
          + "by overwriting this one, because appending to or merging into this data is "
          + "refused, and data in the "
          + "earlier layout cannot be converted in place. Where the data is a directory of "
          + "files, the directory holds files of the earlier layout: remove them, or "
          + "re-import their data from its source.";

  /** The SQL that gives a table the layout column. */
  private static final String MARKED = "CAST(NULL AS BOOLEAN) AS __pof_v1";

  @TempDir static Path root;

  private static SparkSession spark;
  private static PathlingContext context;

  /** The data each test reads, in each layout and through each kind of source. */
  private static Path previousParquet;

  private static Path previousDelta;
  private static Path newParquet;
  private static Path newDelta;
  private static String previousDatabase;
  private static String newDatabase;

  /** The kinds of source that classify the layout of what they read. */
  enum Kind {
    PARQUET,
    DELTA,
    CATALOG
  }

  /** Set up Spark with a warehouse of its own, and write the data in each layout. */
  @BeforeAll
  static void setUp() {
    spark =
        AnsiTestSupport.configureAnsiMode(
            TestHelpers.sparkBuilder()
                .config("spark.sql.warehouse.dir", root.resolve("spark-warehouse").toString())
                .getOrCreate());
    context = PathlingContext.create(spark);

    previousParquet = root.resolve("previous-parquet");
    writeParquet(previousPatients(spark, "p1"), previousParquet, PATIENT_TABLE);
    previousDelta = root.resolve("previous-delta");
    writeDelta(previousPatients(spark, "p1"), previousDelta, PATIENT_TABLE);
    newParquet = root.resolve("new-parquet");
    writeParquet(newPatients(context, "n1"), newParquet, PATIENT_TABLE);
    newDelta = root.resolve("new-delta");
    writeDelta(newPatients(context, "n1"), newDelta, PATIENT_TABLE);

    previousDatabase = database();
    previousPatients(spark, "p1")
        .write()
        .format("delta")
        .saveAsTable(previousDatabase + ".Patient");
    newDatabase = database();
    newPatients(context, "n1").write().format("delta").saveAsTable(newDatabase + ".Patient");
  }

  /** Stop Spark. */
  @AfterAll
  static void tearDown() {
    spark.stop();
  }

  // T041: data with a supported layout column is read unchanged.

  /** Data in the Parquet on FHIR layout is read, and is the data that was written. */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void conformingDataIsRead(@Nonnull final Kind kind) {
    final Dataset<Row> patients = source(kind, false).read("Patient");

    assertEquals(
        List.of("n1"),
        patients.select("id").as(org.apache.spark.sql.Encoders.STRING()).collectAsList());
  }

  /**
   * A sparse schema carrying the layout column and no other field the layout alone writes is read,
   * and keeps the column (FR-039, FR-066).
   */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void sparseMarkedDataIsRead(@Nonnull final Kind kind) {
    final Dataset<Row> patients = read(kind, table("'s1' AS id, " + MARKED));

    assertEquals(1, patients.count());
    assertTrue(List.of(patients.columns()).contains("__pof_v1"));
  }

  /** An empty table carrying the layout column is read, since identifying it needs no data. */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void emptyMarkedTableIsRead(@Nonnull final Kind kind) {
    assertEquals(0, read(kind, newPatients(context, "e1").limit(0)).count());
  }

  /**
   * A table without a supported, single, unmixed layout column is refused when it is read, with the
   * message for what it carries. A root {@code __pof_v1} that is not a boolean is no layout column.
   */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void tablesWithoutOneSupportedLayoutColumnAreRefused(@Nonnull final Kind kind) {
    final String missing =
        assertRefused(kind, table("'u1' AS id, 'male' AS gender"), StorageLayout.NO_LAYOUT_COLUMN);
    assertTrue(missing.startsWith(NO_LAYOUT_COLUMN_MESSAGE_START), missing);
    final String wrongType =
        assertRefused(kind, table("'u1' AS id, 'x' AS __pof_v1"), StorageLayout.NO_LAYOUT_COLUMN);
    assertTrue(
        wrongType.startsWith(
            "The Patient data has no layout column: it carries __pof_v1 of type string, but "
                + "__pof_v1, the root column that identifies the Parquet on FHIR layout this "
                + "release expects, must be a boolean."),
        wrongType);
    final String higher =
        assertRefused(
            kind,
            table("'u1' AS id, CAST(NULL AS BOOLEAN) AS __pof_v2"),
            StorageLayout.UNSUPPORTED_VERSION);
    assertTrue(higher.contains("__pof_v2, which identifies version 2"), higher);
    final String two =
        assertRefused(
            kind,
            table("'u1' AS id, " + MARKED + ", CAST(NULL AS BOOLEAN) AS __pof_v2"),
            StorageLayout.MULTIPLE_LAYOUT_COLUMNS);
    assertTrue(two.contains("more than one layout column (__pof_v1, __pof_v2)"), two);
    final String mixed =
        assertRefused(
            kind, table("'u1' AS id, 'u1' AS id_versioned, " + MARKED), StorageLayout.MIXED);
    assertTrue(mixed.contains("so it mixes the two layouts"), mixed);
  }

  /**
   * A source with a schema set classifies each table before projecting it onto the set's schema, so
   * a table it cannot identify is refused rather than given the supported layout column by the
   * projection (FR-040, FR-065).
   */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void schemaSetDoesNotRelabelATableItCannotIdentify(@Nonnull final Kind kind) {
    final Function<DataSourceBuilder, DataSourceBuilder> withSchemas =
        builder -> builder.withSchemas(Map.of("Patient", newPatients(context, "s1").schema()));
    final Dataset<Row> higher = table("'u1' AS id, CAST(NULL AS BOOLEAN) AS __pof_v2");
    final Dataset<Row> unmarked = table("'u1' AS id, 'male' AS gender");

    assertSame(
        StorageLayout.UNSUPPORTED_VERSION,
        assertThrows(UnsupportedLayoutException.class, () -> read(kind, withSchemas, higher))
            .getDetection()
            .getLayout());
    assertSame(
        StorageLayout.NO_LAYOUT_COLUMN,
        assertThrows(UnsupportedLayoutException.class, () -> read(kind, withSchemas, unmarked))
            .getDetection()
            .getLayout());
  }

  // T042: data in the previous layout is refused at read time with the actionable message.

  /**
   * Data written by the previous encoder is refused when it is read, with a message naming the
   * resource type, the detected layout, the expected layout, the evidence and the remedy.
   */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void previousLayoutIsRefusedAtReadTime(@Nonnull final Kind kind) {
    final QueryableDataSource source = source(kind, true);
    // The refusal is made when the data is read, not when the source is created.
    assertEquals(Set.of("Patient"), source.getResourceTypes());

    final UnsupportedLayoutException error =
        assertThrows(UnsupportedLayoutException.class, () -> source.read("Patient"));

    assertEquals(
        PREVIOUS_PATIENT_MESSAGE_START
            + "id_versioned, meta.security._fid, meta.tag._fid, meta._fid, text._fid and 51 more"
            + REMEDY,
        error.getMessage());
    assertEquals("Patient", error.getResourceType());
    assertSame(StorageLayout.PREVIOUS, error.getDetection().getLayout());
  }

  /** Every read of a refused type is refused, not only the first. */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void everyReadOfARefusedTypeIsRefused(@Nonnull final Kind kind) {
    final QueryableDataSource source = source(kind, true);

    assertThrows(UnsupportedLayoutException.class, () -> source.read("Patient"));
    assertThrows(UnsupportedLayoutException.class, () -> source.read("Patient"));
  }

  /** Operations that resolve every type, such as caching, are refused too. */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void operationsOverEveryTypeAreRefused(@Nonnull final Kind kind) {
    final QueryableDataSource source = source(kind, true);

    assertThrows(UnsupportedLayoutException.class, () -> readThroughCache(source));
  }

  /**
   * A directory holding files of both layouts, as an append of new data beside earlier files
   * produces, is refused with the remedy for mixed data.
   */
  @Test
  void directoryMixingBothLayoutsIsRefused() {
    final Path mixed = root.resolve("mixed-parquet");
    writeParquet(previousPatients(spark, "p1"), mixed, PATIENT_TABLE);
    writeParquet(newPatients(context, "n1"), mixed, PATIENT_TABLE);

    final QueryableDataSource source = context.read().parquet(mixed.toString());

    final UnsupportedLayoutException error =
        assertThrows(UnsupportedLayoutException.class, () -> source.read("Patient"));

    assertSame(StorageLayout.MIXED, error.getDetection().getLayout());
    assertTrue(error.getMessage().endsWith(MIXED_REMEDY), error.getMessage());
    assertTrue(
        error
            .getMessage()
            .startsWith(
                "The Patient data carries the layout column __pof_v1 and also id_versioned"),
        error.getMessage());
  }

  // T044: detection adds no file access to the read.

  /**
   * A read that detection refuses performs exactly the file access that resolving the schema of the
   * same files with the source's reader performs, because detection classifies the schema the read
   * has already resolved (FR-038).
   */
  @ParameterizedTest
  @EnumSource(
      value = Kind.class,
      names = {"PARQUET", "DELTA"})
  void detectionAddsNoFileAccess(@Nonnull final Kind kind) {
    final String[] files =
        FileSource.retrieveFilesFromPath(
                (kind == Kind.PARQUET ? previousParquet : previousDelta).toString(),
                context,
                FileSource::resourceNameWithQualifierMapper)
            .get("Patient")
            .toArray(new String[0]);
    final DataFrameReader reader =
        kind == Kind.PARQUET
            ? spark.read().format("parquet").option("mergeSchema", "true")
            : spark.read().format("delta");
    // A first read warms whatever the session caches, so that both measured reads start alike.
    final QueryableDataSource warming = source(kind, true);
    measure(() -> assertThrows(UnsupportedLayoutException.class, () -> warming.read("Patient")));

    final List<Long> withoutDetection = measure(() -> reader.load(files).schema());
    final QueryableDataSource source = source(kind, true);
    final List<Long> withDetection =
        measure(() -> assertThrows(UnsupportedLayoutException.class, () -> source.read("Patient")));

    assertTrue(withDetection.get(0) > 0, "The measurement observed no file access.");
    assertEquals(withoutDetection, withDetection);
  }

  // Helpers.

  /**
   * Builds a source of the given kind over the Patients of either layout.
   *
   * @param kind the kind of source
   * @param previous whether to read the previous layout's data rather than the new layout's
   * @return the source
   */
  @Nonnull
  private static QueryableDataSource source(@Nonnull final Kind kind, final boolean previous) {
    final DataSourceBuilder builder = context.read();
    return switch (kind) {
      case PARQUET -> builder.parquet((previous ? previousParquet : newParquet).toString());
      case DELTA -> builder.delta((previous ? previousDelta : newDelta).toString());
      case CATALOG -> builder.tables(previous ? previousDatabase : newDatabase);
    };
  }

  /**
   * Caches a source and reads the patients from it. A file source resolves every type as it is
   * cached, and a catalog source as the type is read, so either call may be refused.
   */
  @Nonnull
  private static Dataset<Row> readThroughCache(@Nonnull final QueryableDataSource source) {
    return source.cache().read("Patient");
  }

  /**
   * Filters a source to the patients and reads them from it. A file source resolves the types it
   * keeps as it is filtered, and a catalog source as the type is read, so either call may be
   * refused.
   */
  @Nonnull
  private static Dataset<Row> readThroughFilter(@Nonnull final QueryableDataSource source) {
    return source.filterByResourceType("Patient"::equals).read("Patient");
  }

  /** Returns a table of one Patient holding the given SQL columns. */
  @Nonnull
  private static Dataset<Row> table(@Nonnull final String columns) {
    return spark.sql("SELECT 'Patient' AS resourceType, " + columns);
  }

  /**
   * Reads a table through a source of the given kind, and asserts that it is refused with the given
   * layout.
   *
   * @return the message of the refusal
   */
  @Nonnull
  private static String assertRefused(
      @Nonnull final Kind kind,
      @Nonnull final Dataset<Row> data,
      @Nonnull final StorageLayout layout) {
    final UnsupportedLayoutException error =
        assertThrows(UnsupportedLayoutException.class, () -> read(kind, data));
    assertSame(layout, error.getDetection().getLayout(), error::getMessage);
    assertEquals("Patient", error.getResourceType());
    return error.getMessage();
  }

  /** Writes the data where a source of the given kind reads it, and reads it back. */
  @Nonnull
  private static Dataset<Row> read(@Nonnull final Kind kind, @Nonnull final Dataset<Row> data) {
    return read(kind, Function.identity(), data);
  }

  /**
   * Writes the data where a source of the given kind reads it, and reads it back through a source
   * created by the builder the given function makes of a new one.
   */
  @Nonnull
  private static Dataset<Row> read(
      @Nonnull final Kind kind,
      @Nonnull final Function<DataSourceBuilder, DataSourceBuilder> configure,
      @Nonnull final Dataset<Row> data) {
    final Path directory = root.resolve(UUID.randomUUID().toString());
    final Function<DataSourceBuilder, QueryableDataSource> open =
        switch (kind) {
          case PARQUET -> {
            writeParquet(data, directory, PATIENT_TABLE);
            yield builder -> builder.parquet(directory.toString());
          }
          case DELTA -> {
            writeDelta(data, directory, PATIENT_TABLE);
            yield builder -> builder.delta(directory.toString());
          }
          case CATALOG -> {
            final String database = database();
            data.write().format("delta").saveAsTable(database + ".Patient");
            yield builder -> builder.tables(database);
          }
        };
    return open.apply(configure.apply(context.read())).read("Patient");
  }

  /**
   * Performs an action and returns the local file system's bytes read, read operations and large
   * read operations over it.
   */
  @Nonnull
  private static List<Long> measure(@Nonnull final Runnable action) {
    // Delta keeps the snapshot of a table it has read, so it is dropped, or the read would find
    // the schema without touching a file and there would be nothing to compare.
    DeltaLog.clearCache();
    final List<Long> before = fileStatistics();
    action.run();
    final List<Long> after = fileStatistics();
    return List.of(
        after.get(0) - before.get(0), after.get(1) - before.get(1), after.get(2) - before.get(2));
  }

  @Nonnull
  private static List<Long> fileStatistics() {
    final StorageStatistics statistics = FileSystem.getGlobalStorageStatistics().get("file");
    if (statistics == null) {
      return List.of(0L, 0L, 0L);
    }
    return List.of(
        value(statistics, "bytesRead"),
        value(statistics, "readOps"),
        value(statistics, "largeReadOps"));
  }

  private static long value(
      @Nonnull final StorageStatistics statistics, @Nonnull final String key) {
    final Long value = statistics.getLong(key);
    return value == null ? 0L : value;
  }

  @Nonnull
  private static String database() {
    final String database = "db_" + UUID.randomUUID().toString().replace("-", "");
    spark.sql("CREATE DATABASE " + database);
    return database;
  }
}
