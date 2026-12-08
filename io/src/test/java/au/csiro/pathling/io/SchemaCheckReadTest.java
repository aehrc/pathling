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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.test.JobCountingListener;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

/**
 * Tests the schema check of reads without a defined schema, over the shared non-conformant corpus,
 * for JSON files, documents and bundles, and for XML documents and bundles (T007, US1 scenarios 1
 * to 8 and 14, FR-003 to FR-006, R33, R40).
 */
class SchemaCheckReadTest {

  @Nonnull private static final String JSON_FILES = "jsonFiles";

  @Nonnull private static final String JSON_DOCUMENTS = "jsonDocuments";

  @Nonnull private static final String JSON_BUNDLES = "jsonBundles";

  @Nonnull private static final String XML_DOCUMENTS = "xmlDocuments";

  @Nonnull private static final String XML_BUNDLES = "xmlBundles";

  @Nonnull
  private static final List<String> JSON_ROUTES = List.of(JSON_FILES, JSON_DOCUMENTS, JSON_BUNDLES);

  @Nonnull private static final List<String> XML_ROUTES = List.of(XML_DOCUMENTS, XML_BUNDLES);

  @TempDir Path directory;

  /** The failing cases: the corpus file, the resource type, and the exact error. */
  static Stream<Arguments> failing() {
    final Stream<Arguments> json =
        Stream.of(
            // US1 scenario 1.
            arguments(
                "schema/multiple-birth-integer-string.ndjson",
                "Patient",
                "Patient: multipleBirthInteger: expected integer (inferred as bigint), found"
                    + " string"),
            // US1 scenario 2.
            arguments(
                "schema/family-number.ndjson",
                "Patient",
                "Patient: name.family: expected string (inferred as string), found bigint"),
            // US1 scenario 3.
            arguments(
                "schema/integer-as-double.ndjson",
                "Patient",
                "Patient: multipleBirthInteger: expected integer (inferred as bigint), found"
                    + " double"),
            arguments(
                "schema/integer-beyond-long.ndjson",
                "Patient",
                "Patient: multipleBirthInteger: expected integer (inferred as bigint), found"
                    + " decimal(20,0)"),
            arguments(
                "schema/decimal-as-string.ndjson",
                "Observation",
                "Observation: valueQuantity.value: expected decimal (inferred as double, bigint or"
                    + " decimal), found string"),
            // A structure where the definitions give an array.
            arguments(
                "schema/name-as-object.ndjson",
                "Patient",
                "Patient: name: expected an array of HumanName, found a structure"),
            // A key that differs only in case from an element's name collides with it (R40): in
            // another resource, beside it in the same structure, or alone.
            arguments(
                "schema/case-differing-key.ndjson",
                "Patient",
                "Patient: Gender: expected no field (differs only in case from gender), found"
                    + " bigint"),
            arguments(
                "schema/case-differing-nested-key.ndjson",
                "Patient",
                "Patient: name.Family: expected no field (differs only in case from family), found"
                    + " string"),
            arguments(
                "schema/case-differing-nested-key-across.ndjson",
                "Patient",
                "Patient: name.Family: expected no field (differs only in case from family), found"
                    + " string"),
            // So does a key that differs only in case from an element the layout leaves out.
            arguments(
                "schema/case-differing-omitted-key.ndjson",
                "Patient",
                "Patient: Contained: expected no field (differs only in case from contained), found"
                    + " an array of structures"));
    final Stream<Arguments> xml =
        Stream.of(
            // US1 scenario 7: a singular element twice, and a complex element holding only text.
            arguments(
                "schema/singular-twice.xml",
                "Patient",
                "Patient: gender: expected code, found an array of structures"),
            arguments(
                "schema/complex-text.xml",
                "Patient",
                "Patient: maritalStatus: expected CodeableConcept, found text"),
            // R33: an empty complex element in every resource is inferred as text, so it fails.
            arguments(
                "schema/empty-complex.xml",
                "Patient",
                "Patient: maritalStatus: expected CodeableConcept, found text"),
            // An element whose name differs only in case from an element's collides with it
            // (R40), alone or in another document.
            arguments(
                "schema/case-differing-element.xml",
                "Patient",
                "Patient: Gender: expected no field (differs only in case from gender), found a"
                    + " structure"),
            arguments(
                "schema/case-differing-nested-element-across.xml",
                "Patient",
                "Patient: name.Family: expected no field (differs only in case from family), found"
                    + " a structure"));
    return Stream.concat(
        json.flatMap(c -> JSON_ROUTES.stream().map(route -> withRoute(route, c))),
        xml.flatMap(c -> XML_ROUTES.stream().map(route -> withRoute(route, c))));
  }

  /**
   * The passing cases: the corpus file, the resource type, whether primitive metadata is stored,
   * and the JSON of each resource read, in id order.
   */
  static Stream<Arguments> passing() {
    final Stream<Arguments> json =
        Stream.of(
            // US1 scenario 4: an element that is only null, [] or {} is absent.
            arguments(
                "empty/active-null.ndjson",
                "Patient",
                false,
                List.of(
                    "{\"resourceType\":\"Patient\",\"id\":\"p1\"}",
                    "{\"resourceType\":\"Patient\",\"id\":\"p2\"}")),
            arguments(
                "empty/given-empty.ndjson",
                "Patient",
                false,
                List.of(
                    "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{\"family\":\"Smith\"}]}",
                    "{\"resourceType\":\"Patient\",\"id\":\"p2\",\"name\":[{\"family\":\"Jones\"}]}")),
            arguments(
                "empty/marital-status-empty.ndjson",
                "Patient",
                false,
                List.of(
                    "{\"resourceType\":\"Patient\",\"id\":\"p1\"}",
                    "{\"resourceType\":\"Patient\",\"id\":\"p2\"}")),
            // US1 scenario 6, without primitive metadata: the score is absent.
            arguments(
                "empty/roc-score-null-with-extension.ndjson",
                "MolecularSequence",
                false,
                List.of(
                    "{\"resourceType\":\"MolecularSequence\",\"id\":\"m1\",\"coordinateSystem\":0,"
                        + "\"quality\":[{\"type\":\"snp\",\"roc\":{}}]}",
                    "{\"resourceType\":\"MolecularSequence\",\"id\":\"m2\",\"coordinateSystem\":0,"
                        + "\"quality\":[{\"type\":\"snp\",\"roc\":{}}]}")),
            // US1 scenario 8: an element the definitions do not describe is dropped (R40).
            arguments(
                "passing/undescribed-element.ndjson",
                "Patient",
                false,
                List.of(
                    "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"gender\":\"female\"}",
                    "{\"resourceType\":\"Patient\",\"id\":\"p2\",\"gender\":\"male\"}")));
    // Undescribed keys that differ only in case from each other, but from no element's name,
    // collide with nothing, and are dropped. Read from files they fail, as
    // undescribedKeysDifferingOnlyInCaseFailFileReadsWithSparksError shows.
    final Arguments casePair =
        arguments(
            "passing/undescribed-case-pair.ndjson",
            "Patient",
            false,
            List.of(
                "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"gender\":\"female\"}",
                "{\"resourceType\":\"Patient\",\"id\":\"p2\",\"gender\":\"male\"}"));
    final Stream<Arguments> xml =
        Stream.of(
            // US1 scenario 7: a repeating element that occurs once passes.
            arguments(
                "passing/repeating-once.xml",
                "Patient",
                false,
                List.of(
                    "{\"resourceType\":\"Patient\",\"id\":\"p1\","
                        + "\"name\":[{\"family\":\"Smith\",\"given\":[\"Ann\"]}]}")),
            // Namespace declarations, an attribute in another namespace, a comment and whitespace
            // are XML-level content, which is dropped (R40).
            arguments(
                "passing/xml-level-content.xml",
                "Patient",
                false,
                List.of("{\"resourceType\":\"Patient\",\"id\":\"p1\",\"gender\":\"female\"}")),
            // Elements and attributes the definitions do not describe are dropped, as are elements
            // in another namespace, whose content is never read as FHIR (R40).
            arguments(
                "passing/undescribed-fields.xml",
                "Patient",
                false,
                List.of(
                    "{\"resourceType\":\"Patient\",\"id\":\"p1\","
                        + "\"name\":[{\"family\":\"Smith\"}],\"gender\":\"female\"}")));
    return Stream.of(
            json.flatMap(c -> JSON_ROUTES.stream().map(route -> withRoute(route, c))),
            Stream.of(JSON_DOCUMENTS, JSON_BUNDLES).map(route -> withRoute(route, casePair)),
            xml.flatMap(c -> XML_ROUTES.stream().map(route -> withRoute(route, c))))
        .flatMap(cases -> cases);
  }

  /** The routes a JSON case is read by. */
  static Stream<String> jsonRoutes() {
    return JSON_ROUTES.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("failing")
  void schemaThatDoesNotComplyFailsWithNoJobBeyondInference(
      @Nonnull final String route,
      @Nonnull final String file,
      @Nonnull final String resourceType,
      @Nonnull final String message)
      throws IOException, URISyntaxException, TimeoutException {
    final List<String> documents = corpus(file);
    final int inference = jobsRunBy(() -> inferredSchema(route, resourceType, documents));
    final FhirReader reader = TransformFixtures.fhirReader();

    final NonConformantSchemaException[] error = new NonConformantSchemaException[1];
    final int jobs =
        jobsRunBy(
            () ->
                error[0] =
                    assertThrows(
                        NonConformantSchemaException.class,
                        () -> read(route, reader, resourceType, documents)));

    // The read fails in the call that infers the schema, before any row is stored.
    assertEquals(message, error[0].getMessage());
    assertEquals(inference, jobs);
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("passing")
  void schemaThatCompliesIsRead(
      @Nonnull final String route,
      @Nonnull final String file,
      @Nonnull final String resourceType,
      final boolean metadata,
      @Nonnull final List<String> expected)
      throws IOException, URISyntaxException {
    final FhirReader reader =
        metadata ? TransformFixtures.metadataReader() : TransformFixtures.fhirReader();

    final Dataset<Row> result = read(route, reader, resourceType, corpus(file));

    assertEquals(expected, result.orderBy("id").toJSON().collectAsList());
  }

  /**
   * Fields the definitions do not describe are dropped from an inferred read with one warning,
   * naming each path dropped, while {@code contained} and XML-level content are dropped without one
   * (FR-006, FR-018, R40).
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("undescribed")
  void undescribedFieldsAreDroppedWithOneWarning(
      @Nonnull final String route, @Nonnull final String file, @Nonnull final String warning)
      throws IOException, URISyntaxException {
    final List<String> documents = corpus(file);
    final FhirReader reader = TransformFixtures.fhirReader();
    final Logger logger = (Logger) LoggerFactory.getLogger(SchemaCheck.class);
    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      read(route, reader, "Patient", documents).collectAsList();
    } finally {
      logger.detachAppender(appender);
    }

    assertEquals(
        List.of("WARN " + warning),
        appender.list.stream()
            .map(event -> event.getLevel() + " " + event.getFormattedMessage())
            .toList());
  }

  static Stream<Arguments> undescribed() {
    return Stream.concat(
        JSON_ROUTES.stream()
            .map(
                route ->
                    arguments(
                        route,
                        "passing/undescribed-fields.ndjson",
                        "Patient: dropped fields not defined by FHIR R4: _birthDate.bogus,"
                            + " favouriteColour, name.nickname")),
        XML_ROUTES.stream()
            .map(
                route ->
                    arguments(
                        route,
                        "passing/undescribed-fields.xml",
                        "Patient: dropped fields not defined by FHIR R4: favouriteColour,"
                            + " name.family.colour, name.nickname, name.o:alias, ns:extra,"
                            + " o:favourite")));
  }

  /**
   * Read from files, undescribed keys that differ only in case from each other pass the check, but
   * the read then fails with Spark's own error: the files are read in the caller's session with the
   * schema inferred, and Spark's file source refuses a schema with such fields under its
   * case-insensitive default.
   */
  @Test
  void undescribedKeysDifferingOnlyInCaseFailFileReadsWithSparksError()
      throws IOException, URISyntaxException {
    final List<String> documents = corpus("passing/undescribed-case-pair.ndjson");
    final FhirReader reader = TransformFixtures.fhirReader();

    final AnalysisException error =
        assertThrows(
            AnalysisException.class,
            () -> read(JSON_FILES, reader, "Patient", documents).collectAsList());

    assertEquals("COLUMN_ALREADY_EXISTS", error.getCondition());
  }

  /** US1 scenario 5: a batch where name is [] in some rows passes, and those rows have no name. */
  @ParameterizedTest
  @MethodSource("jsonRoutes")
  void emptyNameInSomeRowsPasses(@Nonnull final String route)
      throws IOException, URISyntaxException {
    final List<Row> rows =
        read(
                route,
                TransformFixtures.fhirReader(),
                "Patient",
                corpus("empty/name-empty-some-rows.ndjson"))
            .orderBy("id")
            .collectAsList();

    assertEquals(2, rows.size());
    final List<Row> empty = rows.get(0).getList(rows.get(0).fieldIndex("name"));
    assertTrue(empty == null || empty.isEmpty(), String.valueOf(empty));
    final List<Row> names = rows.get(1).getList(rows.get(1).fieldIndex("name"));
    assertEquals("Smith", names.get(0).getAs("family"));
  }

  /** US1 scenario 6, with primitive metadata stored: the read passes. */
  @ParameterizedTest
  @MethodSource("jsonRoutes")
  void nullOnlyScoreBesideItsExtensionPassesWithMetadataStored(@Nonnull final String route)
      throws IOException, URISyntaxException {
    final Dataset<Row> result =
        read(
            route,
            TransformFixtures.metadataReader(),
            "MolecularSequence",
            corpus("empty/roc-score-null-with-extension.ndjson"));

    assertEquals(2, result.collectAsList().size());
  }

  @Nonnull
  private static Arguments withRoute(@Nonnull final String route, @Nonnull final Arguments c) {
    return arguments(Stream.concat(Stream.of(route), Stream.of(c.get())).toArray());
  }

  /** Returns the documents of a corpus file, one per line, without blank lines. */
  @Nonnull
  private static List<String> corpus(@Nonnull final String file)
      throws IOException, URISyntaxException {
    final Path path =
        Path.of(
            Objects.requireNonNull(
                    SchemaCheckReadTest.class.getResource("/nonconformant/" + file), file)
                .toURI());
    return Files.readAllLines(path).stream().filter(line -> !line.isBlank()).toList();
  }

  @Nonnull
  private static Dataset<String> strings(@Nonnull final List<String> values) {
    return TransformFixtures.spark().createDataset(values, Encoders.STRING());
  }

  /** Reads documents without a schema, by the way that a route names. */
  @Nonnull
  private Dataset<Row> read(
      @Nonnull final String route,
      @Nonnull final FhirReader reader,
      @Nonnull final String resourceType,
      @Nonnull final List<String> documents) {
    return switch (route) {
      case JSON_FILES -> reader.json().read(resourceType, file(documents));
      case JSON_DOCUMENTS -> reader.json().read(resourceType, strings(documents));
      case JSON_BUNDLES ->
          reader
              .json()
              .readBundles(
                  resourceType,
                  strings(
                      List.of(DefinedSchemaReadTest.jsonBundle(documents.toArray(String[]::new)))));
      case XML_DOCUMENTS -> reader.xml().read(resourceType, strings(documents));
      case XML_BUNDLES ->
          reader
              .xml()
              .readBundles(
                  resourceType,
                  strings(
                      List.of(DefinedSchemaReadTest.xmlBundle(documents.toArray(String[]::new)))));
      default -> throw new IllegalArgumentException(route);
    };
  }

  /**
   * Infers the schema of documents as Spark's readers alone infer it, with case-sensitive names as
   * the readers infer them, for the job count.
   */
  private void inferredSchema(
      @Nonnull final String route,
      @Nonnull final String resourceType,
      @Nonnull final List<String> documents) {
    CaseSensitiveInference.infer(
        TransformFixtures.spark(),
        isolated -> {
          final var json =
              isolated.read().option("mode", "FAILFAST").option("dropFieldIfAllNull", "true");
          return switch (route) {
            case JSON_FILES -> json.json(file(documents)).schema();
            case JSON_DOCUMENTS, JSON_BUNDLES ->
                json.json(CaseSensitiveInference.documentsIn(isolated, strings(documents)))
                    .schema();
            case XML_DOCUMENTS, XML_BUNDLES ->
                isolated
                    .read()
                    .option("inferSchema", "false")
                    .option("rowTag", resourceType)
                    .xml(CaseSensitiveInference.documentsIn(isolated, strings(documents)))
                    .schema();
            default -> throw new IllegalArgumentException(route);
          };
        });
  }

  @Nonnull
  private String file(@Nonnull final List<String> documents) {
    try {
      return TransformFixtures.corpus(
          Files.createTempDirectory(directory, "corpus"), documents.toArray(String[]::new));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static int jobsRunBy(@Nonnull final Runnable action) throws TimeoutException {
    return JobCountingListener.jobsRunBy(TransformFixtures.spark().sparkContext(), action);
  }
}
