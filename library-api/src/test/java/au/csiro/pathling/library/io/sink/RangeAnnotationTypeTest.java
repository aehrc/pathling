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

import static au.csiro.pathling.io.TimestampStorage.OUTPUT_TIMESTAMP_TYPE;
import static au.csiro.pathling.io.TimestampStorage.TIMESTAMP_MICROS;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.unix_micros;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.encoders.AnsiTestSupport;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.TestHelpers;
import au.csiro.pathling.library.io.source.DatasetSource;
import au.csiro.pathling.schema.SchemaConfiguration;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

/**
 * Tests how the range annotations of a date are stored (decision 138): as Parquet {@code INT64}
 * with {@code TIMESTAMP(isAdjustedToUTC=true, MICROS)} to Parquet, to Delta and to catalog tables
 * in both formats, including a merge, whatever the session writes timestamps as, leaving the
 * session's own settings as they were and without a warning when the context is created.
 */
class RangeAnnotationTypeTest {

  /** The type of a bound in the footer of a file written in microseconds. */
  private static final String MICROS = "optional int64 %s (TIMESTAMP(MICROS,true))";

  /** The settings for timestamps a session may have when the sinks write from it. */
  private static final String[] SESSION_TYPES = {"INT96", "TIMESTAMP_MILLIS", "TIMESTAMP_MICROS"};

  /**
   * Birth dates at the edges of what can be stored: the first year, the last day, and a day before
   * the Gregorian cutover, where the Julian and proleptic Gregorian calendars differ.
   */
  private static final String[] EDGE_DATES = {"p1:0001", "p2:9999-12-31", "p3:1500-02-03"};

  /** The Spark setting for the time zone of a session. */
  private static final String SESSION_TIME_ZONE = "spark.sql.session.timeZone";

  /** The Spark setting for the codec Parquet files are compressed with. */
  private static final String COMPRESSION_CODEC = "spark.sql.parquet.compression.codec";

  /** A time zone far from UTC, set on the session at run time. */
  private static final String OWN_TIME_ZONE = "Pacific/Kiritimati";

  /** A codec other than the default, set on the session at run time. */
  private static final String OWN_CODEC = "gzip";

  @TempDir Path directory;

  /** The directory the catalog keeps its managed tables in. */
  @TempDir static Path warehouse;

  private static SparkSession spark;

  private static PathlingContext context;

  private static String originalTimeZone;

  private static String originalCodec;

  private ListAppender<ILoggingEvent> logs;

  @BeforeAll
  static void setUp() {
    spark =
        AnsiTestSupport.configureAnsiMode(
            TestHelpers.sparkBuilder()
                .config("spark.sql.warehouse.dir", warehouse.resolve("spark-warehouse").toString())
                .getOrCreate());
    context = PathlingContext.create(spark);
    originalTimeZone = spark.conf().get(SESSION_TIME_ZONE);
    originalCodec = spark.conf().get(COMPRESSION_CODEC);
  }

  @AfterAll
  static void tearDown() {
    spark.stop();
  }

  @AfterEach
  void restoreTheSession() {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, TIMESTAMP_MICROS);
    spark.conf().set(SESSION_TIME_ZONE, originalTimeZone);
    spark.conf().set(COMPRESSION_CODEC, originalCodec);
    if (logs != null) {
      logger().detachAppender(logs);
    }
  }

  /** Returns every session setting for timestamps paired with every Parquet save mode. */
  @Nonnull
  static Stream<Arguments> parquetWrites() {
    return Stream.of(SESSION_TYPES)
        .flatMap(
            type ->
                Stream.of("error", "overwrite", "append", "ignore")
                    .map(mode -> Arguments.of(type, mode)));
  }

  /** Returns every session setting for timestamps paired with every Delta save mode. */
  @Nonnull
  static Stream<Arguments> deltaWrites() {
    return Stream.of(SESSION_TYPES)
        .flatMap(
            type ->
                Stream.of("error", "overwrite", "append", "ignore", "merge")
                    .map(mode -> Arguments.of(type, mode)));
  }

  @ParameterizedTest
  @MethodSource("parquetWrites")
  void parquetStoresTheBoundsAsMicrosecondsFromAnySession(
      @Nonnull final String type, @Nonnull final String mode) throws IOException {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, type);

    new DataSinkBuilder(context, patients(context, "p1:1980"))
        .saveMode(mode)
        .parquet(directory.toString());
    new DataSinkBuilder(context, patients(context, "p2:1980-06"))
        .saveMode(rewriteMode(mode))
        .parquet(directory.toString());

    assertBounds(directory, MICROS);
    assertEquals(expectedIds(mode), ids(spark.read().parquet(directory.toString()).select("id")));
    assertSessionUnchanged(type);
  }

  @ParameterizedTest
  @MethodSource("deltaWrites")
  void deltaStoresTheBoundsAsMicrosecondsFromAnySession(
      @Nonnull final String type, @Nonnull final String mode) throws IOException {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, type);
    final String path = directory.resolve("delta").toString();

    new DataSinkBuilder(context, patients(context, "p1:1980")).saveMode(mode).delta(path);
    new DataSinkBuilder(context, patients(context, "p2:1980-06"))
        .saveMode(rewriteMode(mode))
        .delta(path);

    assertBounds(directory.resolve("delta"), MICROS);
    assertEquals(
        expectedIds(mode),
        ids(spark.read().format("delta").load(path + "/Patient.parquet").select("id")));
    assertSessionUnchanged(type);
  }

  /**
   * Returns every session setting for timestamps paired with every catalog save mode in Parquet.
   */
  @Nonnull
  static Stream<Arguments> parquetTableWrites() {
    return parquetWrites();
  }

  /** Returns every session setting for timestamps paired with every catalog save mode in Delta. */
  @Nonnull
  static Stream<Arguments> deltaTableWrites() {
    return deltaWrites();
  }

  @ParameterizedTest
  @MethodSource("parquetTableWrites")
  void parquetTablesStoreTheBoundsAsMicrosecondsFromAnySession(
      @Nonnull final String type, @Nonnull final String mode) throws IOException {
    final String database = createDatabase();
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, type);

    new DataSinkBuilder(context, patients(context, "p1:1980"))
        .saveMode(mode)
        .tables(database, "parquet");
    new DataSinkBuilder(context, patients(context, "p2:1980-06"))
        .saveMode(rewriteMode(mode))
        .tables(database, "parquet");

    assertBounds(databaseDirectory(database), MICROS);
    assertEquals(expectedIds(mode), ids(table(database).select("id")));
    assertSessionUnchanged(type);
  }

  @ParameterizedTest
  @MethodSource("deltaTableWrites")
  void deltaTablesStoreTheBoundsAsMicrosecondsFromAnySession(
      @Nonnull final String type, @Nonnull final String mode) throws IOException {
    final String database = createDatabase();
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, type);

    new DataSinkBuilder(context, patients(context, "p1:1980"))
        .saveMode(mode)
        .tables(database, "delta");
    new DataSinkBuilder(context, patients(context, "p2:1980-06"))
        .saveMode(rewriteMode(mode))
        .tables(database, "delta");

    assertBounds(databaseDirectory(database), MICROS);
    assertEquals(expectedIds(mode), ids(table(database).select("id")));
    assertSessionUnchanged(type);
  }

  @ParameterizedTest
  @ValueSource(strings = {"INT96", "TIMESTAMP_MILLIS", "TIMESTAMP_MICROS"})
  void deltaTablesStoreBoundsFromYearOneToYear9999AndBeforeTheCutover(@Nonnull final String type)
      throws IOException {
    final String database = createDatabase();
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, type);

    new DataSinkBuilder(context, patients(context, EDGE_DATES)).tables(database, "delta");
    new DataSinkBuilder(context, patients(context, EDGE_DATES))
        .saveMode("merge")
        .tables(database, "delta");

    assertBounds(databaseDirectory(database), MICROS);
    assertEquals(edgeBounds(), bounds(table(database)), "bounds read back");
    assertSessionUnchanged(type);
  }

  @ParameterizedTest
  @ValueSource(strings = {"INT96", "TIMESTAMP_MILLIS", "TIMESTAMP_MICROS"})
  void parquetStoresBoundsFromYearOneToYear9999AndBeforeTheCutover(@Nonnull final String type)
      throws IOException {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, type);

    new DataSinkBuilder(context, patients(context, EDGE_DATES)).parquet(directory.toString());

    assertBounds(directory, MICROS);
    assertEquals(
        edgeBounds(), bounds(spark.read().parquet(directory.toString())), "bounds read back");
    assertSessionUnchanged(type);
  }

  @ParameterizedTest
  @ValueSource(strings = {"INT96", "TIMESTAMP_MILLIS", "TIMESTAMP_MICROS"})
  void deltaStoresBoundsFromYearOneToYear9999AndBeforeTheCutover(@Nonnull final String type)
      throws IOException {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, type);
    final String path = directory.resolve("delta").toString();

    new DataSinkBuilder(context, patients(context, EDGE_DATES)).delta(path);
    new DataSinkBuilder(context, patients(context, EDGE_DATES)).saveMode("merge").delta(path);

    assertBounds(directory.resolve("delta"), MICROS);
    assertEquals(
        edgeBounds(),
        bounds(spark.read().format("delta").load(path + "/Patient.parquet")),
        "bounds read back");
    assertSessionUnchanged(type);
  }

  @Test
  void parquetKeepsTheTimeZoneAndCodecOfTheSession() throws IOException {
    useOwnTimeZoneAndCodec();
    final DatasetSource source = patients(context, EDGE_DATES);
    final Set<List<Long>> expected = bounds(source.read("Patient"));

    new DataSinkBuilder(context, source).parquet(directory.toString());

    assertBounds(directory, MICROS);
    assertCodec(directory, CompressionCodecName.GZIP);
    assertEquals(expected, bounds(spark.read().parquet(directory.toString())));
    assertEquals(OWN_TIME_ZONE, spark.conf().get(SESSION_TIME_ZONE));
    assertEquals(OWN_CODEC, spark.conf().get(COMPRESSION_CODEC));
    assertSessionUnchanged("INT96");
  }

  @Test
  void deltaKeepsTheTimeZoneAndCodecOfTheSession() throws IOException {
    useOwnTimeZoneAndCodec();
    final DatasetSource source = patients(context, EDGE_DATES);
    final Set<List<Long>> expected = bounds(source.read("Patient"));
    final String path = directory.resolve("delta").toString();

    new DataSinkBuilder(context, source).delta(path);
    new DataSinkBuilder(context, source).saveMode("merge").delta(path);

    assertBounds(directory.resolve("delta"), MICROS);
    assertCodec(directory.resolve("delta"), CompressionCodecName.GZIP);
    assertEquals(expected, bounds(spark.read().format("delta").load(path + "/Patient.parquet")));
    assertEquals(OWN_TIME_ZONE, spark.conf().get(SESSION_TIME_ZONE));
    assertEquals(OWN_CODEC, spark.conf().get(COMPRESSION_CODEC));
    assertSessionUnchanged("INT96");
  }

  @Test
  void aSessionNotInMicrosecondsWritesDataWithoutDates() {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    final DatasetSource source =
        context
            .read()
            .datasets()
            .dataset(
                "Patient",
                context.encode(
                    spark
                        .createDataset(
                            List.of("{\"resourceType\":\"Patient\",\"id\":\"p1\"}"),
                            Encoders.STRING())
                        .toDF(),
                    "Patient"));

    assertDoesNotThrow(() -> new DataSinkBuilder(context, source).parquet(directory.toString()));
  }

  @Test
  void anAppendToAParquetTableIsSeenByTheSessionThatReadItBefore() {
    final String database = createDatabase();
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    new DataSinkBuilder(context, patients(context, "p1:1980")).tables(database, "parquet");
    assertEquals(Set.of("p1"), ids(table(database).select("id")));

    new DataSinkBuilder(context, patients(context, "p2:1980-06"))
        .saveMode("append")
        .tables(database, "parquet");

    assertEquals(Set.of("p1", "p2"), ids(table(database).select("id")));
  }

  @Test
  void anOverwriteOfAParquetTableIsSeenByTheSessionThatReadItBefore() {
    final String database = createDatabase();
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    new DataSinkBuilder(context, patients(context, "p1:1980")).tables(database, "parquet");
    assertEquals(Set.of("p1"), ids(table(database).select("id")));

    new DataSinkBuilder(context, patients(context, "p2:1980-06"))
        .saveMode("overwrite")
        .tables(database, "parquet");

    assertEquals(Set.of("p2"), ids(table(database).select("id")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"append", "overwrite"})
  void aWriteToParquetFilesIsSeenByTheSessionThatReadThemBefore(@Nonnull final String mode) {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    new DataSinkBuilder(context, patients(context, "p1:1980")).parquet(directory.toString());
    assertEquals(Set.of("p1"), ids(spark.read().parquet(directory.toString()).select("id")));

    new DataSinkBuilder(context, patients(context, "p2:1980-06"))
        .saveMode(mode)
        .parquet(directory.toString());

    assertEquals(expectedIds(mode), ids(spark.read().parquet(directory.toString()).select("id")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"append", "overwrite", "merge"})
  void aWriteToDeltaFilesIsSeenByTheSessionThatReadThemBefore(@Nonnull final String mode) {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    final String path = directory.resolve("delta").toString();
    new DataSinkBuilder(context, patients(context, "p1:1980")).delta(path);
    final Dataset<Row> before = spark.read().format("delta").load(path + "/Patient.parquet");
    assertEquals(Set.of("p1"), ids(before.select("id")));

    new DataSinkBuilder(context, patients(context, "p2:1980-06")).saveMode(mode).delta(path);

    assertEquals(
        expectedIds(mode),
        ids(spark.read().format("delta").load(path + "/Patient.parquet").select("id")));
  }

  @Test
  void tablesWithoutASchemaAreWrittenToTheCurrentDatabaseOfTheSession() {
    final String database = createDatabase();
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    spark.sql("USE " + database);
    try {
      new DataSinkBuilder(context, patients(context, "p1:1980")).tables();
    } finally {
      spark.sql("USE default");
    }

    assertTrue(spark.catalog().tableExists(database, "Patient"));
    assertFalse(spark.catalog().tableExists("default", "Patient"));
    assertEquals(Set.of("p1"), ids(table(database).select("id")));
  }

  @Test
  void parquetStoresMicrosecondsFromDataInAnotherSessionAtInt96() throws IOException {
    final SparkSession other = anotherSessionAtInt96();

    new DataSinkBuilder(context, patients(context, other, "p1:1980")).parquet(directory.toString());

    assertBounds(directory, MICROS);
    assertEquals("INT96", other.conf().get(OUTPUT_TIMESTAMP_TYPE));
    assertSessionUnchanged(TIMESTAMP_MICROS);
  }

  @Test
  void deltaStoresMicrosecondsFromDataInAnotherSessionAtInt96() throws IOException {
    final SparkSession other = anotherSessionAtInt96();

    new DataSinkBuilder(context, patients(context, other, "p1:1980"))
        .delta(directory.resolve("delta").toString());

    assertBounds(directory.resolve("delta"), MICROS);
    assertEquals("INT96", other.conf().get(OUTPUT_TIMESTAMP_TYPE));
    assertSessionUnchanged(TIMESTAMP_MICROS);
  }

  @Test
  void deltaTablesStoreMicrosecondsFromDataInAnotherSessionAtInt96() throws IOException {
    final String database = createDatabase();
    final SparkSession other = anotherSessionAtInt96();

    new DataSinkBuilder(context, patients(context, other, "p1:1980")).tables(database, "delta");

    assertBounds(databaseDirectory(database), MICROS);
    assertEquals(Set.of("p1"), ids(table(database).select("id")));
    assertEquals("INT96", other.conf().get(OUTPUT_TIMESTAMP_TYPE));
    assertSessionUnchanged(TIMESTAMP_MICROS);
  }

  @ParameterizedTest
  @ValueSource(strings = {"INT96", "TIMESTAMP_MILLIS", "TIMESTAMP_MICROS"})
  void aSuppliedSessionIsNotWarnedOfWhateverItWritesTimestampsAs(@Nonnull final String type) {
    captureLogs();
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, type);
    PathlingContext.create(spark);

    assertFalse(
        logs.list.stream()
            .anyMatch(event -> event.getFormattedMessage().contains(OUTPUT_TIMESTAMP_TYPE)));
  }

  @Test
  void withoutRangeAnnotationsDataThatCarriesThemIsStoredAsMicroseconds() throws IOException {
    final String database = createDatabase();
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    final PathlingContext withoutRanges =
        PathlingContext.builder(spark)
            .schemaConfiguration(SchemaConfiguration.builder().enableRangeAnnotation(false).build())
            .build();

    // The data is encoded with the range annotations, and written through the context without them.
    new DataSinkBuilder(withoutRanges, patients(context, "p1:1980")).tables(database, "delta");

    assertBounds(databaseDirectory(database), MICROS);
    assertEquals(Set.of("p1"), ids(table(database).select("id")));
    assertSessionUnchanged("INT96");
  }

  @Test
  void aBuiltSessionWritesMicroseconds() throws IOException {
    // Without an active or default session, the context builds one, which shares the test's
    // SparkContext and so is not stopped.
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    SparkSession.clearActiveSession();
    SparkSession.clearDefaultSession();
    try {
      final PathlingContext builtContext = PathlingContext.create();

      assertNotSame(spark, builtContext.getSpark());
      assertEquals(TIMESTAMP_MICROS, builtContext.getSpark().conf().get(OUTPUT_TIMESTAMP_TYPE));
      new DataSinkBuilder(builtContext, patients(builtContext, "p1:1980"))
          .parquet(directory.toString());
      assertBounds(directory, MICROS);
    } finally {
      SparkSession.setActiveSession(spark);
      SparkSession.setDefaultSession(spark);
    }
  }

  @Test
  void anActiveSessionIsUsedAsItIs() {
    // The default session is the active one where there is one, and its settings are the user's.
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    final PathlingContext defaultContext = PathlingContext.create();

    assertSame(spark, defaultContext.getSpark());
    assertEquals("INT96", spark.conf().get(OUTPUT_TIMESTAMP_TYPE));
  }

  /** Creates a database of its own for a test, so that tests do not share tables. */
  @Nonnull
  private static String createDatabase() {
    final String database = "db_" + UUID.randomUUID().toString().replace("-", "");
    spark.sql("CREATE DATABASE " + database);
    return database;
  }

  /** Returns the directory the catalog keeps the managed tables of a database in. */
  @Nonnull
  private static Path databaseDirectory(@Nonnull final String database) {
    return warehouse.resolve("spark-warehouse").resolve(database + ".db");
  }

  /** Returns the Patient table of a database, as the user's session reads it. */
  @Nonnull
  private static Dataset<Row> table(@Nonnull final String database) {
    return spark.table(database + ".Patient");
  }

  /**
   * Returns a session of its own that shares the test's SparkContext and catalog, and writes
   * timestamps to Parquet as INT96.
   */
  @Nonnull
  private static SparkSession anotherSessionAtInt96() {
    final SparkSession other = spark.newSession();
    other.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    return other;
  }

  /** Sets a time zone and a codec of its own on the session, which writes timestamps as INT96. */
  private static void useOwnTimeZoneAndCodec() {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, "INT96");
    spark.conf().set(SESSION_TIME_ZONE, OWN_TIME_ZONE);
    spark.conf().set(COMPRESSION_CODEC, OWN_CODEC);
  }

  /**
   * Returns the save mode of a second write after one in the given mode: the same mode where it
   * writes into what is there, and an append where the first write was refused or skipped beside
   * existing data, so that the second write still writes.
   */
  @Nonnull
  private static String rewriteMode(@Nonnull final String mode) {
    return switch (mode) {
      case "error", "ignore" -> "append";
      default -> mode;
    };
  }

  /** Returns the ids two writes in the given save mode leave, the first p1 and the second p2. */
  @Nonnull
  private static Set<String> expectedIds(@Nonnull final String mode) {
    return "overwrite".equals(mode) ? Set.of("p2") : Set.of("p1", "p2");
  }

  /** Returns the ids of the rows of a dataset. */
  @Nonnull
  private static Set<String> ids(@Nonnull final Dataset<Row> dataset) {
    return Set.copyOf(dataset.as(Encoders.STRING()).collectAsList());
  }

  /** Returns the start and end of the birth date of each row, in microseconds since the epoch. */
  @Nonnull
  private static Set<List<Long>> bounds(@Nonnull final Dataset<Row> dataset) {
    return dataset
        .select(unix_micros(col("_birthDate.__start")), unix_micros(col("_birthDate.__end")))
        .collectAsList()
        .stream()
        .map(row -> List.of(row.getLong(0), row.getLong(1)))
        .collect(Collectors.toSet());
  }

  /** Returns the bounds of the edge dates, in the proleptic Gregorian calendar, in UTC. */
  @Nonnull
  private static Set<List<Long>> edgeBounds() {
    return Set.of(
        List.of(micros("0001-01-01T00:00:00Z"), micros("0001-12-31T23:59:59.999999Z")),
        List.of(micros("9999-12-31T00:00:00Z"), micros("9999-12-31T23:59:59.999999Z")),
        List.of(micros("1500-02-03T00:00:00Z"), micros("1500-02-03T23:59:59.999999Z")));
  }

  /** Returns an instant in microseconds since the epoch. */
  private static long micros(@Nonnull final String instant) {
    return ChronoUnit.MICROS.between(Instant.EPOCH, Instant.parse(instant));
  }

  /** Asserts that the session keeps its own setting for timestamps and still runs a query. */
  private static void assertSessionUnchanged(@Nonnull final String type) {
    assertEquals(type, spark.conf().get(OUTPUT_TIMESTAMP_TYPE));
    assertEquals(3, spark.range(3).count());
  }

  /** Asserts that every column of every Parquet file under a directory is compressed so. */
  private static void assertCodec(
      @Nonnull final Path root, @Nonnull final CompressionCodecName codec) throws IOException {
    final List<Path> files = parquetFiles(root);
    assertFalse(files.isEmpty());
    for (final Path file : files) {
      try (final ParquetFileReader reader = open(file)) {
        reader
            .getFooter()
            .getBlocks()
            .forEach(
                block ->
                    block
                        .getColumns()
                        .forEach(
                            column -> assertEquals(codec, column.getCodec(), file.toString())));
      }
    }
  }

  /** Returns the Parquet data files under a directory. */
  @Nonnull
  private static List<Path> parquetFiles(@Nonnull final Path root) throws IOException {
    try (final Stream<Path> walk = Files.walk(root)) {
      return walk.filter(Files::isRegularFile)
          .filter(file -> file.toString().endsWith(".parquet"))
          .toList();
    }
  }

  /** Opens the footer of a Parquet file. */
  @Nonnull
  private static ParquetFileReader open(@Nonnull final Path file) throws IOException {
    return ParquetFileReader.open(
        HadoopInputFile.fromPath(
            new org.apache.hadoop.fs.Path(file.toString()), new Configuration()));
  }

  private void captureLogs() {
    logs = new ListAppender<>();
    logs.start();
    logger().addAppender(logs);
  }

  @Nonnull
  private static Logger logger() {
    return (Logger) LoggerFactory.getLogger(PathlingContext.class);
  }

  /**
   * Returns Patients, each given as its id and its birth date, separated by a colon, from the
   * session of the given context.
   */
  @Nonnull
  private static DatasetSource patients(
      @Nonnull final PathlingContext pathling, @Nonnull final String... patients) {
    return patients(pathling, pathling.getSpark(), patients);
  }

  /**
   * Returns Patients, each given as its id and its birth date, separated by a colon, encoded by the
   * given context from data in the given session.
   */
  @Nonnull
  private static DatasetSource patients(
      @Nonnull final PathlingContext pathling,
      @Nonnull final SparkSession session,
      @Nonnull final String... patients) {
    return pathling
        .read()
        .datasets()
        .dataset(
            "Patient",
            pathling.encode(
                session
                    .createDataset(
                        Stream.of(patients)
                            .map(patient -> patient.split(":"))
                            .map(
                                patient ->
                                    "{\"resourceType\":\"Patient\",\"id\":\""
                                        + patient[0]
                                        + "\",\"birthDate\":\""
                                        + patient[1]
                                        + "\"}")
                            .toList(),
                        Encoders.STRING())
                    .toDF(),
                "Patient"));
  }

  /** Asserts that every Parquet file under a directory stores both bounds as the given type. */
  private static void assertBounds(@Nonnull final Path root, @Nonnull final String type)
      throws IOException {
    final List<Path> files = parquetFiles(root);
    assertFalse(files.isEmpty());
    for (final Path file : files) {
      try (final ParquetFileReader reader = open(file)) {
        final String group =
            reader.getFooter().getFileMetaData().getSchema().getType("_birthDate").toString();
        assertEquals(
            List.of(String.format(type, "__start"), String.format(type, "__end")),
            group
                .lines()
                .map(String::trim)
                .filter(line -> line.startsWith("optional int"))
                .map(line -> line.replace(";", ""))
                .toList(),
            file.toString());
      }
    }
  }
}
