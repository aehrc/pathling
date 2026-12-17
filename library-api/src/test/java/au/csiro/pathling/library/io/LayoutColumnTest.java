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

package au.csiro.pathling.library.io;

import static au.csiro.pathling.library.PathlingContext.FHIR_JSON;
import static au.csiro.pathling.library.PathlingContext.FHIR_XML;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.encoders.AnsiTestSupport;
import au.csiro.pathling.io.NonConformantSchemaException;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.TestHelpers;
import au.csiro.pathling.library.io.source.DatasetSource;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import au.csiro.pathling.schema.SchemaConfiguration;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

/**
 * Tests the layout column, {@code __pof_v1}, through the public library API: that ingest adds it,
 * that egress leaves it out, that a document cannot supply it, and that it decides whether a stored
 * annotation at the type pre-release builds wrote is accepted (ADR-0006, FR-065, DEV-11).
 *
 * @author Piotr Szul
 */
class LayoutColumnTest {

  private static final String COLUMN = "__pof_v1";

  private static final String PATIENT_JSON =
      "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"gender\":\"male\","
          + "\"birthDate\":\"2000-01-01\"}";

  private static final String PATIENT_XML =
      "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p1\"/><gender value=\"male\"/>"
          + "<birthDate value=\"2000-01-01\"/></Patient>";

  /** An Observation whose numeric annotation is at the type pre-release builds stored it at. */
  private static final String LEGACY_ANNOTATED_OBSERVATION =
      "SELECT 'Observation' AS resourceType, 'o1' AS id, named_struct('value', '1.5', '_value',"
          + " named_struct('__numeric', CAST(1.5 AS DECIMAL(38,6)))) AS valueQuantity";

  @TempDir static Path directory;

  private static SparkSession spark;
  private static PathlingContext context;

  /** A context that stores no annotation and drops those it does not know. */
  private static PathlingContext unannotated;

  /** A schema defined up front, which does not name the layout column. */
  private static StructType defined;

  /** Set up Spark, a context with each annotation setting, and a defined schema. */
  @BeforeAll
  static void setUp() {
    spark = AnsiTestSupport.configureAnsiMode(TestHelpers.spark());
    context = PathlingContext.create(spark);
    unannotated =
        PathlingContext.builder(spark)
            .schemaConfiguration(
                SchemaConfiguration.builder()
                    .enableNumericAnnotation(false)
                    .enableRangeAnnotation(false)
                    .enableCanonicalAnnotation(false)
                    .dropUnknownAnnotations(true)
                    .build())
            .build();
    defined = context.encode(documents(PATIENT_JSON), "Patient").drop(COLUMN).schema();
  }

  /** Stop Spark. */
  @AfterAll
  static void tearDown() {
    spark.stop();
  }

  static Stream<Arguments> ingestRoutes() {
    return Stream.of("json", "xml")
        .flatMap(
            format ->
                Stream.of(false, true)
                    .flatMap(
                        bundle ->
                            Stream.of(false, true)
                                .flatMap(
                                    schema ->
                                        Stream.of(true, false)
                                            .map(
                                                annotations ->
                                                    arguments(
                                                        format, bundle, schema, annotations)))));
  }

  /**
   * Every dataset ingest produces carries the layout column as its last field, a nullable boolean
   * whose every value is null: from JSON and XML, from resources and bundles, with the schema
   * inferred or defined without the column, and with annotations on or off and unknown ones
   * dropped.
   */
  @ParameterizedTest(name = "{0} bundle={1} defined={2} annotations={3}")
  @MethodSource("ingestRoutes")
  void ingestAddsTheLayoutColumn(
      @Nonnull final String format,
      final boolean bundle,
      final boolean definedSchema,
      final boolean annotations) {
    final PathlingContext pc = annotations ? context : unannotated;
    final String mimeType = "json".equals(format) ? FHIR_JSON : FHIR_XML;
    final String resource = "json".equals(format) ? PATIENT_JSON : PATIENT_XML;
    final Dataset<Row> documents = documents(bundle ? bundle(format, resource) : resource);
    final StructType schema = definedSchema ? defined : null;

    final Dataset<Row> encoded =
        bundle
            ? pc.encodeBundleWithSchema(documents, "Patient", mimeType, schema)
            : pc.encodeWithSchema(documents, "Patient", mimeType, schema);

    final StructField[] fields = encoded.schema().fields();
    final StructField last = fields[fields.length - 1];
    assertEquals(COLUMN, last.name());
    assertEquals(DataTypes.BooleanType, last.dataType());
    assertTrue(last.nullable());
    assertEquals(1, encoded.count());
    assertEquals(0, encoded.filter(functions.col(COLUMN).isNotNull()).count());
  }

  /** Egress leaves the layout column out of the FHIR it writes, without reporting it. */
  @ParameterizedTest
  @ValueSource(strings = {FHIR_JSON, FHIR_XML})
  void egressLeavesTheColumnOutSilently(@Nonnull final String mimeType) {
    final Dataset<Row> encoded = context.encode(documents(PATIENT_JSON), "Patient");

    final List<ILoggingEvent> events = new ArrayList<>();
    final List<String> written =
        logged(
            "au.csiro.pathling",
            events,
            () -> context.decode(encoded, "Patient", mimeType).collectAsList());

    assertEquals(1, written.size());
    assertFalse(written.get(0).contains(COLUMN), written.get(0));
    assertEquals(List.of(), events.stream().map(ILoggingEvent::getFormattedMessage).toList());
  }

  static Stream<Arguments> documentRoutes() {
    return Stream.of("json", "xml")
        .flatMap(
            format ->
                Stream.of(false, true)
                    .flatMap(
                        bundle ->
                            Stream.of(false, true)
                                .map(schema -> arguments(format, bundle, schema))));
  }

  /**
   * A key named as the layout column in a FHIR document is reported as content the definitions do
   * not describe, and does not supply the column, which is null: from JSON and XML, from resources
   * and bundles, and with the schema inferred or defined without the column.
   */
  @ParameterizedTest(name = "{0} bundle={1} defined={2}")
  @MethodSource("documentRoutes")
  void sourceKeyNamedAsTheColumnIsReported(
      @Nonnull final String format, final boolean bundle, final boolean definedSchema) {
    final String mimeType = "json".equals(format) ? FHIR_JSON : FHIR_XML;
    final String resource =
        "json".equals(format)
            ? "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"__pof_v1\":true}"
            : "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p1\"/>"
                + "<__pof_v1 value=\"true\"/></Patient>";
    final Dataset<Row> documents = documents(bundle ? bundle(format, resource) : resource);
    final StructType schema = definedSchema ? defined : null;

    final List<ILoggingEvent> events = new ArrayList<>();
    final Dataset<Row> encoded =
        logged(
            "au.csiro.pathling",
            events,
            () ->
                bundle
                    ? context.encodeBundleWithSchema(documents, "Patient", mimeType, schema)
                    : context.encodeWithSchema(documents, "Patient", mimeType, schema));

    assertEquals(
        List.of("Patient: dropped fields not defined by FHIR R4: __pof_v1"),
        events.stream().map(ILoggingEvent::getFormattedMessage).toList());
    assertEquals(1, encoded.count());
    assertEquals(0, encoded.filter(functions.col(COLUMN).isNotNull()).count());
  }

  /**
   * Canonicalising a schema set leaves the layout column out, as it leaves out every field the FHIR
   * definitions do not describe, and a read with the canonical schema adds the column back.
   */
  @Test
  void canonicalSchemaLeavesTheColumnOut() {
    final Dataset<Row> encoded = context.encode(documents(PATIENT_JSON), "Patient");

    final StructType canonical =
        context.canonicalSchemas(Map.of("Patient", encoded.schema())).get("Patient");

    assertEquals(List.of(encoded.drop(COLUMN).columns()), List.of(canonical.fieldNames()));
    final String[] reread =
        context
            .encodeWithSchema(documents(PATIENT_JSON), "Patient", FHIR_JSON, canonical)
            .columns();
    assertEquals(COLUMN, reread[reread.length - 1]);
  }

  /**
   * A numeric annotation at the type pre-release builds stored it at is accepted in a schema
   * without a layout column, through a dataset or a source with detection disabled, and refused by
   * the stored schema check in a schema with one (DEV-11).
   */
  @Test
  void legacyAnnotationTypeIsAcceptedOnlyWithoutALayoutColumn() {
    final Dataset<Row> unmarked = spark.sql(LEGACY_ANNOTATED_OBSERVATION);
    final Dataset<Row> marked =
        unmarked.withColumn(COLUMN, functions.lit(null).cast(DataTypes.BooleanType));
    final Path unmarkedFiles = directory.resolve("unmarked");
    final Path markedFiles = directory.resolve("marked");
    LayoutFixtures.writeParquet(unmarked, unmarkedFiles, "Observation.parquet");
    LayoutFixtures.writeParquet(marked, markedFiles, "Observation.parquet");

    assertDoesNotThrow(() -> context.read().datasets().dataset("Observation", unmarked));
    assertEquals(
        1,
        context
            .read()
            .withLayoutDetection(false)
            .parquet(unmarkedFiles.toString())
            .read("Observation")
            .count());

    final String expected =
        "Observation: valueQuantity._value.__numeric: expected decimal(38,8), found decimal(38,6)";
    final DatasetSource datasets = context.read().datasets();
    assertEquals(
        expected,
        assertThrows(
                NonConformantSchemaException.class, () -> datasets.dataset("Observation", marked))
            .getMessage());
    final QueryableDataSource markedSource = context.read().parquet(markedFiles.toString());
    assertEquals(
        expected,
        assertThrows(NonConformantSchemaException.class, () -> markedSource.read("Observation"))
            .getMessage());
  }

  /**
   * The upgrade recipe, which recomputes the annotations before it adds the layout column, upgrades
   * a table whose numeric annotation is at the type pre-release builds stored it at, so that the
   * table then reads with layout detection on.
   */
  @Test
  void upgradeRecipeRecomputesLegacyAnnotations() {
    final Path oldFiles = directory.resolve("legacy-old");
    final Path newFiles = directory.resolve("legacy-new");
    LayoutFixtures.writeParquet(
        spark.sql(LEGACY_ANNOTATED_OBSERVATION), oldFiles, "Observation.parquet");
    final PathlingContext pc =
        PathlingContext.builder(spark)
            .schemaConfiguration(SchemaConfiguration.builder().recomputeAnnotations(true).build())
            .build();

    final QueryableDataSource old =
        pc.read().withLayoutDetection(false).parquet(oldFiles.toString());
    final DatasetSource upgraded = pc.read().datasets();
    for (final String resourceType : old.getResourceTypes()) {
      upgraded.dataset(
          resourceType,
          pc.annotate(old.read(resourceType), resourceType)
              .withColumn(COLUMN, functions.lit(null).cast(DataTypes.BooleanType)));
    }
    upgraded.write().saveMode("overwrite").parquet(newFiles.toString());

    final Dataset<Row> read = context.read().parquet(newFiles.toString()).read("Observation");
    assertEquals(1, read.count());
    assertEquals(
        DataTypes.createDecimalType(38, 8),
        read.select("valueQuantity._value.__numeric").schema().fields()[0].dataType());
  }

  @Nonnull
  private static Dataset<Row> documents(@Nonnull final String document) {
    return spark.createDataset(List.of(document), Encoders.STRING()).toDF();
  }

  @Nonnull
  private static String bundle(@Nonnull final String format, @Nonnull final String resource) {
    return "json".equals(format)
        ? "{\"resourceType\":\"Bundle\",\"type\":\"collection\",\"entry\":[{\"resource\":"
            + resource
            + "}]}"
        : "<Bundle xmlns=\"http://hl7.org/fhir\"><type value=\"collection\"/><entry><resource>"
            + resource.replace(" xmlns=\"http://hl7.org/fhir\"", "")
            + "</resource></entry></Bundle>";
  }

  /** Runs an action, collecting the warnings a logger and its descendants log while it runs. */
  private static <T> T logged(
      @Nonnull final String loggerName,
      @Nonnull final List<ILoggingEvent> warnings,
      @Nonnull final Supplier<T> action) {
    final Logger logger = (Logger) LoggerFactory.getLogger(loggerName);
    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      return action.get();
    } finally {
      logger.detachAppender(appender);
      appender.list.stream()
          .filter(event -> event.getLevel().isGreaterOrEqual(Level.WARN))
          .forEach(warnings::add);
    }
  }
}
