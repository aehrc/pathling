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

import static au.csiro.pathling.io.TimestampStorage.OUTPUT_TIMESTAMP_TYPE;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.struct;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import au.csiro.pathling.encoders.AnsiTestSupport;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.TestHelpers;
import au.csiro.pathling.schema.SchemaConfiguration;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.LoggerFactory;

/**
 * Tests that range annotations stored in Parquet as {@code INT96} or in milliseconds are used as
 * they are stored. The Parquet on FHIR specification gives {@code __start} and {@code __end} the
 * type {@code INT64} in microseconds, so a field of another type is not the annotation, and its
 * values must not be read. Using them is an accepted departure from the specification: Spark reads
 * all three types as {@code TIMESTAMP}, so the schema does not tell them apart (#3042).
 */
class StoredTimestampPrecisionTest {

  private static final String OBSERVATION = "Observation";

  /** The bounds each Observation is read with, to the microsecond. */
  private static final String[] BOUNDS = {
    "id",
    "date_format(_effectiveDateTime.__start, 'yyyy-MM-dd HH:mm:ss.SSSSSS')",
    "date_format(_effectiveDateTime.__end, 'yyyy-MM-dd HH:mm:ss.SSSSSS')"
  };

  private static final String VIEW =
      "{\"resource\":\"Observation\",\"select\":[{\"column\":[{\"name\":\"id\",\"path\":\"id\"},"
          + "{\"name\":\"after\",\"path\":\"effective.ofType(dateTime) > @2000-01-01\"}]}]}";

  /** Compares each Observation with the day that the first of them is given to. */
  private static final String SAME_DAY_VIEW =
      "{\"resource\":\"Observation\",\"select\":[{\"column\":[{\"name\":\"id\",\"path\":\"id\"},"
          + "{\"name\":\"equal\",\"path\":\"effective.ofType(dateTime) = @2020-01-01\"},"
          + "{\"name\":\"notAfter\",\"path\":\"effective.ofType(dateTime) <= @2020-01-01\"}]}]}";

  private static SparkSession spark;
  private static PathlingContext context;
  private static Dataset<Row> observations;

  @TempDir Path directory;

  private String originalType;
  private ListAppender<ILoggingEvent> logs;

  /** Set up Spark, the Pathling context, and Observations given to the day and to the second. */
  @BeforeAll
  static void setUp() {
    spark = AnsiTestSupport.configureAnsiMode(TestHelpers.sparkBuilder().getOrCreate());
    context = PathlingContext.create(spark);
    observations =
        context.encode(
            spark
                .createDataset(
                    List.of(
                        "{\"resourceType\":\"Observation\",\"id\":\"o1\","
                            + "\"effectiveDateTime\":\"2020-01-01\"}",
                        "{\"resourceType\":\"Observation\",\"id\":\"o2\","
                            + "\"effectiveDateTime\":\"2020-01-01T10:11:12Z\"}"),
                    Encoders.STRING())
                .toDF(),
            OBSERVATION);
  }

  /** Stop Spark. */
  @AfterAll
  static void tearDown() {
    spark.stop();
  }

  /** Note the type the session stores timestamps at, and capture what Pathling logs. */
  @BeforeEach
  void captureLogs() {
    originalType = spark.conf().get(OUTPUT_TIMESTAMP_TYPE);
    logs = new ListAppender<>();
    logs.start();
    logger().addAppender(logs);
  }

  /** Restore the session and stop capturing the log. */
  @AfterEach
  void restore() {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, originalType);
    logger().detachAppender(logs);
  }

  /**
   * The bounds are read with no error and no warning. Those stored as {@code INT96} are exact.
   * Those stored in milliseconds lose their microseconds, so the end of a day is 999 microseconds
   * early, while both bounds of a value given to the second, which are that second, are exact.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "INT96, int96 %s, 999999",
    "TIMESTAMP_MILLIS, 'int64 %s (TIMESTAMP(MILLIS,true))', 999000"
  })
  void theBoundsAreReadAsTheyAreStored(
      @Nonnull final String type, @Nonnull final String footerType, @Nonnull final String fraction)
      throws IOException {
    final QueryableDataSource source = store(observations, type, footerType);

    assertEquals(
        List.of(
            "[o1,2020-01-01 00:00:00.000000,2020-01-01 23:59:59." + fraction + "]",
            "[o2,2020-01-01 10:11:12.000000,2020-01-01 10:11:12.000000]"),
        source.read(OBSERVATION).orderBy("id").selectExpr(BOUNDS).collectAsList().stream()
            .map(Row::toString)
            .toList());
    assertEquals(
        observations.schema().simpleString(), source.read(OBSERVATION).schema().simpleString());
    assertEquals(List.of("[o1,true]", "[o2,true]"), answers(source));
    assertEquals(List.of(), warnings());
  }

  /** A query takes the stored bounds, even where they are wrong, and does not compute them. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({"INT96, int96 %s", "TIMESTAMP_MILLIS, 'int64 %s (TIMESTAMP(MILLIS,true))'"})
  void aQueryUsesTheStoredBounds(@Nonnull final String type, @Nonnull final String footerType)
      throws IOException {
    final Column wrong = lit("1900-01-01 00:00:00").cast(DataTypes.TimestampType);
    final Dataset<Row> altered =
        observations.withColumn(
            "_effectiveDateTime", struct(wrong.alias("__start"), wrong.alias("__end")));

    final QueryableDataSource source = store(altered, type, footerType);

    assertEquals(List.of("[o1,false]", "[o2,false]"), answers(source));
    assertEquals(List.of(), warnings());
  }

  /**
   * A day is equal to itself where its end is stored as {@code INT96}. Stored in milliseconds, the
   * end is early, so the stored range is another one than that of the literal, and the comparisons
   * are empty. This is part of the accepted departure from the specification, and computing the
   * annotations again restores the answers. The Observation given to the second is within the day,
   * so its comparisons are empty whatever is stored.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "INT96, int96 %s, true",
    "TIMESTAMP_MILLIS, 'int64 %s (TIMESTAMP(MILLIS,true))', null"
  })
  void aDayStoredInMillisecondsIsNotEqualToItself(
      @Nonnull final String type, @Nonnull final String footerType, @Nonnull final String answer)
      throws IOException {
    final QueryableDataSource source = store(observations, type, footerType);

    assertEquals(
        List.of("[o1," + answer + "," + answer + "]", "[o2,null,null]"),
        answers(source, SAME_DAY_VIEW));

    final Dataset<Row> recomputed =
        PathlingContext.builder(spark)
            .schemaConfiguration(SchemaConfiguration.builder().recomputeAnnotations(true).build())
            .build()
            .annotate(source.read(OBSERVATION), OBSERVATION);
    assertEquals(
        List.of("[o1,true,true]", "[o2,null,null]"),
        answers(context.read().datasets().dataset(OBSERVATION, recomputed), SAME_DAY_VIEW));
  }

  /**
   * Stores Observations with their timestamps at a Parquet type, which it checks, and opens them.
   */
  @Nonnull
  private QueryableDataSource store(
      @Nonnull final Dataset<Row> dataset,
      @Nonnull final String type,
      @Nonnull final String footerType)
      throws IOException {
    spark.conf().set(OUTPUT_TIMESTAMP_TYPE, type);
    final Path files = directory.resolve("Observation.parquet");
    dataset.write().parquet(files.toString());
    try (final Stream<Path> paths = Files.list(files)) {
      final List<Path> parts = paths.filter(p -> p.toString().endsWith(".parquet")).toList();
      assertFalse(parts.isEmpty());
      for (final Path part : parts) {
        final String footer = footer(part);
        for (final String bound : List.of("__start", "__end")) {
          assertEquals(
              "optional " + footerType.formatted(bound),
              footer
                  .lines()
                  .map(String::strip)
                  .filter(line -> line.contains(bound))
                  .map(line -> line.replace(";", ""))
                  .findFirst()
                  .orElse(""));
        }
      }
    }
    return context.read().parquet(directory.toString());
  }

  @Nonnull
  private static String footer(@Nonnull final Path file) throws IOException {
    try (final ParquetFileReader reader =
        ParquetFileReader.open(
            HadoopInputFile.fromPath(
                new org.apache.hadoop.fs.Path(file.toUri()), new Configuration()))) {
      return reader.getFooter().getFileMetaData().getSchema().toString();
    }
  }

  @Nonnull
  private static List<String> answers(@Nonnull final QueryableDataSource source) {
    return answers(source, VIEW);
  }

  @Nonnull
  private static List<String> answers(
      @Nonnull final QueryableDataSource source, @Nonnull final String view) {
    return source.view(OBSERVATION).json(view).execute().orderBy("id").collectAsList().stream()
        .map(Row::toString)
        .toList();
  }

  /** Returns the warnings Pathling has logged since the test began. */
  @Nonnull
  private List<String> warnings() {
    return logs.list.stream()
        .filter(event -> event.getLevel().isGreaterOrEqual(Level.WARN))
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  @Nonnull
  private static Logger logger() {
    return (Logger) LoggerFactory.getLogger("au.csiro.pathling");
  }
}
