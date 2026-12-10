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

import static au.csiro.pathling.library.io.source.SchemaSetSources.DATASETS;
import static au.csiro.pathling.library.io.source.SchemaSetSources.DELTA;
import static au.csiro.pathling.library.io.source.SchemaSetSources.PARQUET;
import static au.csiro.pathling.library.io.source.SchemaSetSources.PATIENT;
import static au.csiro.pathling.library.io.source.SchemaSetSources.TABLES;
import static org.apache.spark.sql.functions.lit;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import au.csiro.pathling.encoders.AnsiTestSupport;
import au.csiro.pathling.io.NonConformantParquetFixtures;
import au.csiro.pathling.io.NonConformantSchemaException;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.TestHelpers;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests that every stored source checks the stored schema of a resource type by the layout rule
 * when the type's dataset is built, with or without a schema set, and that the text sources and the
 * sinks add no such check (US1 scenarios 10 to 13, FR-003, FR-006, FR-007).
 */
class StoredSchemaCheckTest {

  @Nonnull private static final String OBSERVATION = "Observation";

  @TempDir static Path warehouse;

  private static SparkSession spark;
  private static PathlingContext context;

  @TempDir Path directory;

  private String database;

  /** Set up Spark, with a warehouse in a temporary directory, and the Pathling context. */
  @BeforeAll
  static void setUp() {
    spark =
        AnsiTestSupport.configureAnsiMode(
            TestHelpers.sparkBuilder()
                .config("spark.sql.warehouse.dir", warehouse.resolve("spark-warehouse").toString())
                .getOrCreate());
    context = PathlingContext.create(spark);
  }

  /** Stop Spark. */
  @AfterAll
  static void tearDown() {
    spark.stop();
  }

  /** Give each test a database of its own, so that tests do not share tables. */
  @BeforeEach
  void createDatabase() {
    database = "db_" + UUID.randomUUID().toString().replace("-", "");
    spark.sql("CREATE DATABASE " + database);
  }

  /**
   * A stored schema with a primitive at a type other than the one the layout stores, or with a
   * field the definitions do not describe, fails the read of its type, whatever a schema set says
   * (US1 scenario 10).
   */
  @ParameterizedTest(name = "{0} {1}, schema set: {2}")
  @MethodSource("failingSchemas")
  void aStoredSchemaThatDoesNotComplyFailsTheRead(
      @Nonnull final String kind,
      @Nonnull final String fixture,
      final boolean schemaSet,
      @Nonnull final Function<SparkSession, Dataset<Row>> stored,
      @Nonnull final String message) {
    final Dataset<Row> patients = stored.apply(spark);

    final NonConformantSchemaException error =
        assertThrows(
            NonConformantSchemaException.class, () -> read(kind, schemaSet, PATIENT, patients));

    assertEquals(message, error.getMessage());
  }

  @Nonnull
  static Stream<Arguments> failingSchemas() {
    final List<Arguments> fixtures =
        List.of(
            Arguments.of(
                "multipleBirthInteger as bigint",
                (Function<SparkSession, Dataset<Row>>)
                    NonConformantParquetFixtures::multipleBirthIntegerAsLong,
                "Patient: multipleBirthInteger: expected integer (stored as int), found bigint"),
            Arguments.of(
                "a Parquet decimal",
                (Function<SparkSession, Dataset<Row>>)
                    NonConformantParquetFixtures::decimalAsParquetDecimal,
                "Patient: extension.valueDecimal: expected decimal (stored as string), found"
                    + " decimal(10,2)"),
            Arguments.of(
                "_rescued_data",
                (Function<SparkSession, Dataset<Row>>)
                    NonConformantParquetFixtures::rescuedDataColumn,
                "Patient: _rescued_data: expected no field (not described by the definitions),"
                    + " found string"));
    return storedKinds()
        .flatMap(
            kind ->
                Stream.of(false, true)
                    .flatMap(
                        schemaSet ->
                            fixtures.stream()
                                .map(
                                    fixture -> {
                                      final Object[] values = fixture.get();
                                      return Arguments.of(
                                          kind, values[0], schemaSet, values[1], values[2]);
                                    })));
  }

  /**
   * A stored schema holding only some of the fields of the layout passes, and the elements it lacks
   * are absent (US1 scenario 11).
   */
  @ParameterizedTest(name = "{0}, schema set: {1}")
  @MethodSource("storedKindsWithAndWithoutASchemaSet")
  void aSubsetOfTheLayoutPasses(@Nonnull final String kind, final boolean schemaSet) {
    final Dataset<Row> patients =
        read(kind, schemaSet, PATIENT, NonConformantParquetFixtures.layoutSubset(spark));

    final List<Row> rows = patients.select("id", "gender").collectAsList();
    assertEquals(List.of("p1"), rows.stream().map(row -> row.getString(0)).toList());
    assertEquals(List.of("female"), rows.stream().map(row -> row.getString(1)).toList());
    if (!schemaSet) {
      assertFalse(Arrays.asList(patients.columns()).contains("birthDate"));
    }
  }

  /** A known annotation stored at the wrong type fails the read of its type (US1 scenario 12). */
  @ParameterizedTest(name = "{0}, schema set: {1}")
  @MethodSource("storedKindsWithAndWithoutASchemaSet")
  void aKnownAnnotationOfTheWrongTypeFails(@Nonnull final String kind, final boolean schemaSet) {
    final Dataset<Row> stored = NonConformantParquetFixtures.numericAnnotationAsString(spark);

    final NonConformantSchemaException error =
        assertThrows(
            NonConformantSchemaException.class, () -> read(kind, schemaSet, OBSERVATION, stored));

    assertEquals(
        "Observation: valueQuantity._value.__numeric: expected decimal(38,8) or decimal(38,6),"
            + " found string",
        error.getMessage());
  }

  /**
   * A field named as an annotation that no annotation defines is ignored, and the read passes (US1
   * scenario 12).
   */
  @ParameterizedTest(name = "{0}, schema set: {1}")
  @MethodSource("storedKindsWithAndWithoutASchemaSet")
  void anUnknownAnnotationIsIgnored(@Nonnull final String kind, final boolean schemaSet) {
    final Dataset<Row> observations =
        read(kind, schemaSet, OBSERVATION, NonConformantParquetFixtures.unknownAnnotation(spark));

    assertEquals(1, observations.count());
  }

  /**
   * Parquet that another producer wrote with {@code unsignedInt} and {@code positiveInt} at the
   * unsigned logical type {@code INT(32, false)}, which Spark reads as {@code bigint}, is read and
   * queried, as the Parquet on FHIR specification requires a consumer to accept it.
   */
  @Test
  void unsignedIntegersStoredAsUnsignedInt32AreRead() throws IOException {
    final Path files = directory.resolve("unsigned");
    final MessageType schema =
        MessageTypeParser.parseMessageType(
            "message spark_schema { optional binary resourceType (STRING);"
                + " optional binary id (STRING); optional int32 priority (INTEGER(32,false));"
                + " optional int32 minutesDuration (INTEGER(32,false)); }");
    final Configuration configuration = new Configuration();
    GroupWriteSupport.setSchema(schema, configuration);
    try (final ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(
                new org.apache.hadoop.fs.Path(
                    files.resolve("Appointment.parquet").resolve("part-00000.parquet").toUri()))
            .withConf(configuration)
            .withType(schema)
            .build()) {
      writer.write(
          new SimpleGroupFactory(schema)
              .newGroup()
              .append("resourceType", "Appointment")
              .append("id", "a1")
              .append("priority", 5)
              .append("minutesDuration", 30));
    }

    final List<Row> rows =
        context
            .read()
            .parquet(files.toString())
            .view("Appointment")
            .json(
                "{\"resource\": \"Appointment\", \"select\": [{\"column\": ["
                    + "{\"name\": \"priority\", \"path\": \"priority\"},"
                    + "{\"name\": \"minutes\", \"path\": \"minutesDuration + 1\"}]}]}")
            .execute()
            .collectAsList();

    assertEquals(1, rows.size());
    assertEquals(5L, ((Number) rows.get(0).getAs("priority")).longValue());
    assertEquals(31L, ((Number) rows.get(0).getAs("minutes")).longValue());
  }

  /**
   * A stored type that clashes with the definitions, inside the schema the set gives the type,
   * fails the check before the stored data is projected onto the set's schema (#2881's T019
   * stored-clash case, FR-006c).
   */
  @ParameterizedTest
  @MethodSource("storedKinds")
  void aStoredClashFailsBeforeProjection(@Nonnull final String kind) {
    final Dataset<Row> stored =
        spark
            .read()
            .schema(StructType.fromDDL("resourceType STRING, id STRING, birthDate INT"))
            .json(
                spark.createDataset(
                    List.of("{\"resourceType\": \"Patient\", \"id\": \"p1\", \"birthDate\": 1}"),
                    Encoders.STRING()));

    final NonConformantSchemaException error =
        assertThrows(NonConformantSchemaException.class, () -> read(kind, true, PATIENT, stored));

    assertEquals(
        "Patient: birthDate: expected date (stored as string), found int", error.getMessage());
  }

  /**
   * Every stored source refuses {@code Bundle}, which is never stored as a resource type, although
   * the stored schema complies with a bundle's definition (T055).
   */
  @ParameterizedTest
  @MethodSource("storedKinds")
  void aStoredBundleIsRefused(@Nonnull final String kind) {
    final Dataset<Row> bundles =
        spark
            .read()
            .schema(StructType.fromDDL("resourceType STRING, id STRING, type STRING"))
            .json(
                spark.createDataset(
                    List.of("{\"resourceType\": \"Bundle\", \"id\": \"b1\", \"type\": \"batch\"}"),
                    Encoders.STRING()));

    final IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> read(kind, false, "Bundle", bundles));

    // The file-based sources never serve a type that is not supported, Bundle included, so their
    // refusal comes before the check.
    final String expected =
        Set.of(PARQUET, DELTA).contains(kind)
            ? "No data found for resource type: Bundle"
            : "A bundle is never stored as a resource type";
    assertEquals(expected, error.getMessage());
  }

  /**
   * NDJSON and bundles are encoded, not read as stored data: a type whose inferred schema fails
   * fails, and another type of the same source stays readable (US1 scenario 13).
   */
  @ParameterizedTest
  @ValueSource(strings = {"ndjson", "bundles"})
  void anotherTypeOfATextSourceStaysReadable(@Nonnull final String kind) throws IOException {
    final List<String> lines =
        Arrays.stream(corpus("nonconformant/schema/mixed-patient-observation.ndjson").split("\n"))
            .filter(line -> !line.isBlank())
            .toList();
    final QueryableDataSource source;
    if ("ndjson".equals(kind)) {
      Files.writeString(directory.resolve("mixed.ndjson"), String.join("\n", lines));
      source =
          context
              .read()
              .ndjson(directory.toString(), "ndjson", ignored -> Set.of(PATIENT, OBSERVATION));
    } else {
      Files.writeString(
          directory.resolve("mixed.json"),
          "{\"resourceType\":\"Bundle\",\"type\":\"collection\",\"entry\":["
              + String.join(",", lines.stream().map(r -> "{\"resource\":" + r + "}").toList())
              + "]}");
      source =
          context
              .read()
              .bundles(
                  directory.toString(), Set.of(PATIENT, OBSERVATION), PathlingContext.FHIR_JSON);
    }

    assertEquals(1, source.read(OBSERVATION).count());
    final NonConformantSchemaException error =
        assertThrows(NonConformantSchemaException.class, () -> source.read(PATIENT));
    assertEquals(
        "Patient: multipleBirthInteger: expected integer (inferred as bigint), found string",
        error.getMessage());
  }

  /**
   * An append into an existing target whose stored schema fails the check is not refused: a sink
   * checks only the target's layout (FR-003).
   */
  @ParameterizedTest
  @ValueSource(strings = {PARQUET, DELTA, TABLES})
  void aSinkAddsNoCheckBeyondTheLayoutOfTheTarget(@Nonnull final String kind) {
    final Dataset<Row> patients = SchemaSetSources.encodedPatients(context);
    SchemaSetSources.write(
        kind,
        PATIENT,
        patients.withColumn("_rescued_data", lit(null).cast(DataTypes.StringType)),
        directory,
        database);
    final DatasetSource source = context.read().datasets().dataset(PATIENT, patients);

    switch (kind) {
      case PARQUET -> source.write().saveMode("append").parquet(directory.toString());
      case DELTA -> source.write().saveMode("append").delta(directory.toString());
      default -> source.write().saveMode("append").tables(database, "delta");
    }

    final Dataset<Row> target =
        switch (kind) {
          case PARQUET -> spark.read().parquet(directory.resolve("*.parquet").toString());
          case DELTA ->
              spark.read().format("delta").load(directory.resolve("Patient.parquet").toString());
          default -> spark.table(database + "." + PATIENT);
        };
    assertEquals(4, target.count());
  }

  /**
   * Every type passes the check, so a sink starts writing, and a read that fails while it runs
   * fails the write only as its own type is written: the type written before it stays written
   * (FR-003, R23).
   */
  @Test
  void aReadFailingWhileItRunsLeavesTheTypeWrittenBeforeItWritten() throws IOException {
    final Map<String, String> fields =
        Map.of(PATIENT, "multipleBirthInteger", OBSERVATION, "valueInteger");
    final Map<String, StructType> schemas =
        Map.of(
            PATIENT,
            StructType.fromDDL("resourceType STRING, id STRING, multipleBirthInteger INT"),
            OBSERVATION,
            StructType.fromDDL("resourceType STRING, id STRING, valueInteger INT"));
    final Path input = Files.createDirectories(directory.resolve("input"));
    for (final String type : fields.keySet()) {
      Files.writeString(input.resolve(type + ".ndjson"), resource(type, fields.get(type), "5"));
    }
    // The sink writes the types in the order the source gives them, so the last one is made to
    // fail: an empty string beside an integer passes the check, as the field is inferred as a
    // number, and then fails the parse while the read runs.
    final List<String> order =
        List.copyOf(
            context.read().withSchemas(schemas).ndjson(input.toString()).getResourceTypes());
    final String first = order.get(0);
    final String last = order.get(1);
    Files.writeString(
        input.resolve(last + ".ndjson"),
        resource(last, fields.get(last), "\"\"")
            + "\n"
            + resource(last, fields.get(last), "5").replace("r1", "r2"));
    final QueryableDataSource source = context.read().withSchemas(schemas).ndjson(input.toString());
    final Path output = directory.resolve("output");

    assertThrows(Exception.class, () -> source.write().parquet(output.toString()));

    assertEquals(1L, spark.read().parquet(output.resolve(first + ".*.parquet").toString()).count());
  }

  /** One resource of a type, with an integer element holding the given JSON value. */
  @Nonnull
  private static String resource(
      @Nonnull final String type, @Nonnull final String field, @Nonnull final String value) {
    return "{\"resourceType\":\"" + type + "\",\"id\":\"r1\",\"" + field + "\":" + value + "}";
  }

  /**
   * Writes stored data of a resource type where a kind of stored source reads it, opens the source,
   * with a schema set naming Patient or without one, and reads the type.
   */
  @Nonnull
  private Dataset<Row> read(
      @Nonnull final String kind,
      final boolean schemaSet,
      @Nonnull final String resourceType,
      @Nonnull final Dataset<Row> stored) {
    final DataSourceBuilder builder =
        schemaSet
            ? context
                .read()
                .withSchemas(Map.of(PATIENT, SchemaSetSources.definedPatientSchema(context)))
            : context.read();
    if (DATASETS.equals(kind)) {
      return builder.datasets().dataset(resourceType, stored).read(resourceType);
    }
    SchemaSetSources.write(kind, resourceType, stored, directory, database);
    return SchemaSetSources.open(kind, builder, directory, database).read(resourceType);
  }

  @Nonnull
  private static String corpus(@Nonnull final String resource) throws IOException {
    try (final InputStream stream =
        StoredSchemaCheckTest.class.getClassLoader().getResourceAsStream(resource)) {
      if (stream == null) {
        throw new IOException("Missing resource: " + resource);
      }
      return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  @Nonnull
  static Stream<String> storedKinds() {
    return Stream.of(PARQUET, DELTA, TABLES, DATASETS);
  }

  @Nonnull
  static Stream<Arguments> storedKindsWithAndWithoutASchemaSet() {
    return storedKinds()
        .flatMap(kind -> Stream.of(Arguments.of(kind, false), Arguments.of(kind, true)));
  }
}
