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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.schema.SchemaConfiguration;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

/**
 * Tests what ingest stores for non-conformant values whose schema complies, over the shared
 * non-conformant corpus, and that what it stores is written back without failing (US3, FR-008 to
 * FR-010a, FR-016, FR-018, SC-005).
 */
class NonConformantIngestTest {

  /** The extension the decimal fixtures put on an invalid value, as JSON. */
  private static final String NOTE = "{\"url\":\"http://example.org/note\",\"valueString\":\"n\"}";

  /** The files of the corpus that a read without a defined schema stores, with their types. */
  static Stream<Arguments> stored() {
    return Stream.of(
        Arguments.of("values/complex-null-positions.ndjson", "Patient"),
        Arguments.of("values/date-array-invalid.ndjson", "Observation"),
        Arguments.of("values/decimal-not-number.xml", "Patient"),
        Arguments.of("values/empty-object-beside-content.ndjson", "Patient"),
        Arguments.of("values/empty-strings-only.ndjson", "Patient"),
        Arguments.of("values/empty-strings.ndjson", "Patient"),
        Arguments.of("values/family-string-and-array.ndjson", "Patient"),
        Arguments.of("values/given-more-groups.ndjson", "Patient"),
        Arguments.of("values/given-null-position.ndjson", "Patient"),
        Arguments.of("values/given-null-with-extension.ndjson", "Patient"),
        Arguments.of("values/integer-beyond-int.ndjson", "Observation"),
        Arguments.of("values/integer-not-number.xml", "Patient"),
        Arguments.of("values/invalid-birth-date.ndjson", "Patient"),
        Arguments.of("values/null-beside-content.ndjson", "Patient"),
        Arguments.of("values/timezone-less.ndjson", "Observation"),
        Arguments.of("values/two-choice-values.ndjson", "Observation"),
        Arguments.of("values/xml-number-forms.xml", "Patient"),
        Arguments.of("parity/observation.ndjson", "Observation"),
        Arguments.of("parity/observation.xml", "Observation"),
        Arguments.of("parity/patient.ndjson", "Patient"),
        Arguments.of("parity/patient.xml", "Patient"));
  }

  /**
   * US3 scenario 1: an integer inferred as a long beyond the range of its field is absent, and the
   * load succeeds.
   */
  @Test
  void anIntegerBeyondItsFieldIsAbsent() throws Exception {
    final Row observation =
        ingest("values/integer-beyond-int.ndjson", "Observation")
            .selectExpr("id", "valueInteger")
            .first();

    assertEquals("o1", observation.get(0));
    assertNull(observation.get(1));
  }

  /** US3 scenario 2: an XML integer that is not a number is absent, and the load succeeds. */
  @Test
  void anXmlIntegerThatIsNotANumberIsAbsent() throws Exception {
    final Row patient =
        ingest("values/integer-not-number.xml", "Patient")
            .selectExpr("id", "multipleBirthInteger")
            .first();

    assertEquals("p1", patient.get(0));
    assertNull(patient.get(1));
  }

  /**
   * An empty string is absent, whether the field has string content in other rows of the batch or
   * not (ADR-0012). A structure whose only content it was stays a structure.
   */
  @Test
  void anEmptyStringIsAbsentWhateverTheRestOfTheBatch() throws Exception {
    assertEquals(
        List.of(
            "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{}]}",
            "{\"resourceType\":\"Patient\",\"id\":\"p2\",\"name\":[{\"family\":\"Smith\"}],"
                + "\"birthDate\":\"1980-05-17\"}"),
        ingest("values/empty-strings.ndjson", "Patient").orderBy("id").toJSON().collectAsList());
    assertEquals(
        List.of(
            "{\"resourceType\":\"Patient\",\"id\":\"p1\"}",
            "{\"resourceType\":\"Patient\",\"id\":\"p2\"}"),
        ingest("values/empty-strings-only.ndjson", "Patient")
            .orderBy("id")
            .toJSON()
            .collectAsList());
  }

  /**
   * An empty value attribute in XML is absent, as an empty string in JSON is (ADR-0012). A
   * structure whose only content it was stays a structure.
   */
  @Test
  void anEmptyXmlValueIsAbsent() {
    assertEquals(
        List.of(
            "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{}]}",
            "{\"resourceType\":\"Patient\",\"id\":\"p2\",\"name\":[{\"family\":\"Smith\"}],"
                + "\"birthDate\":\"1980-05-17\"}"),
        TransformFixtures.fhirReader()
            .xml()
            .read(
                "Patient",
                TransformFixtures.spark()
                    .createDataset(
                        List.of(
                            "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p1\"/><name><family"
                                + " value=\"\"/></name><birthDate value=\"\"/></Patient>",
                            "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p2\"/><name><family"
                                + " value=\"Smith\"/></name><birthDate"
                                + " value=\"1980-05-17\"/></Patient>"),
                        Encoders.STRING()))
            .orderBy("id")
            .toJSON()
            .collectAsList());
  }

  /**
   * An empty string stored by another producer is left out of the JSON and the XML written, as both
   * forbid it. A structure whose only content it was is left out of the XML, but is still written
   * to JSON as an empty object (ADR-0011).
   */
  @Test
  void aStoredEmptyStringIsLeftOutOfTheJsonAndXmlWritten() {
    final Dataset<Row> stored =
        TransformFixtures.spark()
            .read()
            .schema(
                StructType.fromDDL(
                    "resourceType STRING, id STRING, name ARRAY<STRUCT<family: STRING>>,"
                        + " birthDate STRING"))
            .json(
                TransformFixtures.spark()
                    .createDataset(
                        List.of(
                            "{\"resourceType\":\"Patient\",\"id\":\"p1\","
                                + "\"name\":[{\"family\":\"\"}],\"birthDate\":\"\"}",
                            "{\"resourceType\":\"Patient\",\"id\":\"p2\","
                                + "\"name\":[{\"family\":\"Smith\"}],\"birthDate\":\"1980-05-17\"}"),
                        Encoders.STRING()))
            .orderBy("id");
    assertEquals(
        List.of(
            "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{}]}",
            "{\"resourceType\":\"Patient\",\"id\":\"p2\",\"name\":[{\"family\":\"Smith\"}],"
                + "\"birthDate\":\"1980-05-17\"}"),
        TransformFixtures.writer().write("Patient", stored).collectAsList());
    assertEquals(
        List.of(
            "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p1\"/></Patient>",
            "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p2\"/><name><family"
                + " value=\"Smith\"/></name><birthDate value=\"1980-05-17\"/></Patient>"),
        TransformFixtures.fhirWriter().xml().write("Patient", stored).collectAsList());
  }

  /**
   * An empty base64Binary is absent when read, as any empty string is (ADR-0012), and stored bytes
   * of no length, which encode as an empty string, are left out of the JSON and XML written
   * (ADR-0011).
   */
  @Test
  void anEmptyBase64BinaryIsAbsentAndIsNotWritten() {
    final Dataset<Row> read =
        TransformFixtures.reader()
            .read(
                "Binary",
                TransformFixtures.spark()
                    .createDataset(
                        List.of(
                            "{\"resourceType\":\"Binary\",\"id\":\"b1\","
                                + "\"contentType\":\"text/plain\",\"data\":\"\"}",
                            "{\"resourceType\":\"Binary\",\"id\":\"b2\","
                                + "\"contentType\":\"text/plain\",\"data\":\"aGk=\"}"),
                        Encoders.STRING()))
            .orderBy("id");
    assertTrue(read.first().isNullAt(read.first().fieldIndex("data")));

    final Dataset<Row> stored =
        read.withColumn(
            "data",
            functions
                .when(functions.col("id").equalTo("b1"), functions.lit(new byte[0]))
                .otherwise(functions.col("data")));
    assertEquals(
        List.of(
            "{\"resourceType\":\"Binary\",\"id\":\"b1\",\"contentType\":\"text/plain\"}",
            "{\"resourceType\":\"Binary\",\"id\":\"b2\",\"contentType\":\"text/plain\","
                + "\"data\":\"aGk=\"}"),
        TransformFixtures.writer().write("Binary", stored).collectAsList());
    assertEquals(
        List.of(
            "<Binary xmlns=\"http://hl7.org/fhir\"><id value=\"b1\"/><contentType"
                + " value=\"text/plain\"/></Binary>",
            "<Binary xmlns=\"http://hl7.org/fhir\"><id value=\"b2\"/><contentType"
                + " value=\"text/plain\"/><data value=\"aGk=\"/></Binary>"),
        TransformFixtures.fhirWriter().xml().write("Binary", stored).collectAsList());
  }

  /**
   * A stored empty string written as an attribute in XML, an element's id or an extension's url, or
   * as the text of a narrative, is left out of the XML written, as it is out of the JSON
   * (ADR-0011).
   */
  @Test
  void aStoredEmptyAttributeOrNarrativeIsLeftOutOfTheXmlWritten() {
    final Dataset<Row> stored =
        TransformFixtures.spark()
            .read()
            .schema(
                StructType.fromDDL(
                    "resourceType STRING, id STRING, text STRUCT<status: STRING, div: STRING>,"
                        + " extension ARRAY<STRUCT<id: STRING, url: STRING, valueString: STRING>>,"
                        + " name ARRAY<STRUCT<id: STRING, family: STRING>>"))
            .json(
                TransformFixtures.spark()
                    .createDataset(
                        List.of(
                            "{\"resourceType\":\"Patient\",\"id\":\"p1\","
                                + "\"text\":{\"status\":\"generated\",\"div\":\"\"},"
                                + "\"extension\":[{\"url\":\"\",\"valueString\":\"x\"}],"
                                + "\"name\":[{\"id\":\"\",\"family\":\"Smith\"}]}"),
                        Encoders.STRING()));

    assertEquals(
        List.of(
            "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"text\":{\"status\":\"generated\"},"
                + "\"extension\":[{\"valueString\":\"x\"}],\"name\":[{\"family\":\"Smith\"}]}"),
        TransformFixtures.writer().write("Patient", stored).collectAsList());
    assertEquals(
        List.of(
            "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p1\"/><text><status"
                + " value=\"generated\"/></text><extension><valueString value=\"x\"/></extension>"
                + "<name><family value=\"Smith\"/></name></Patient>"),
        TransformFixtures.fhirWriter().xml().write("Patient", stored).collectAsList());
  }

  /**
   * US3 scenario 4: an empty string beside numbers, for an element that accepts the inferred type,
   * passes the check and fails the read while it runs (R36).
   */
  @Test
  void anEmptyStringBesideNumbersFailsTheReadWhileItRuns() {
    final Exception error =
        assertThrows(
            Exception.class,
            () -> ingest("values/empty-string-beside-integer.ndjson", "Patient").collectAsList());

    // Spark reports the malformed record, with the empty value as its cause.
    assertTrue(
        Stream.iterate((Throwable) error, Objects::nonNull, Throwable::getCause)
            .anyMatch(
                cause -> String.valueOf(cause.getMessage()).contains("EMPTY_JSON_FIELD_VALUE")),
        error::toString);
  }

  /** US3 scenario 5: a resource that is not well-formed fails the read, in JSON and in XML. */
  @Test
  void aMalformedResourceFailsTheRead() {
    assertThrows(
        Exception.class, () -> ingest("values/malformed.ndjson", "Patient").collectAsList());
    assertThrows(Exception.class, () -> ingest("values/malformed.xml", "Patient").collectAsList());
  }

  /**
   * JSON that Spark's reader accepts only leniently, a single-quoted name or string and a {@code
   * NaN} number, is not well-formed JSON, and fails the read as malformed, with and without a
   * defined schema.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("leniencies")
  void jsonAcceptedOnlyLenientlyFailsTheRead(
      @Nonnull final String file, @Nonnull final String resourceType, @Nonnull final String ddl) {
    final Exception inferred =
        assertThrows(Exception.class, () -> ingest(file, resourceType).collectAsList());
    final Exception defined =
        assertThrows(
            Exception.class,
            () ->
                TransformFixtures.fhirReader()
                    .json()
                    .read(resourceType, corpus(file), StructType.fromDDL(ddl))
                    .collectAsList());

    for (final Exception error : List.of(inferred, defined)) {
      assertTrue(
          Stream.iterate((Throwable) error, Objects::nonNull, Throwable::getCause)
              .anyMatch(
                  cause -> String.valueOf(cause.getMessage()).toLowerCase().contains("malformed")),
          error::toString);
    }
  }

  @Nonnull
  static Stream<Arguments> leniencies() {
    return Stream.of(
        Arguments.of("values/single-quoted.ndjson", "Patient", "resourceType STRING, id STRING"),
        Arguments.of(
            "values/decimal-nan.ndjson",
            "Observation",
            "resourceType STRING, id STRING, valueQuantity STRUCT<value: STRING>"));
  }

  /**
   * US3 scenario 6: in a batch read with a defined schema, an integer given as a string or as a
   * decimal fails the check before any row is read, as it does without a schema (ADR-0010).
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "values/defined-schema-integer-string.ndjson",
        "values/defined-schema-integer-decimal.ndjson"
      })
  void aWrongIntegerFailsTheCheckOfABatchReadWithADefinedSchema(@Nonnull final String file)
      throws IOException, URISyntaxException {
    final StructType schema =
        StructType.fromDDL("resourceType STRING, id STRING, multipleBirthInteger INT");
    final FhirJsonReader reader = TransformFixtures.fhirReader().json();
    final Dataset<String> documents = corpus(file);
    assertThrows(
        NonConformantSchemaException.class, () -> reader.read("Patient", documents, schema));
  }

  /**
   * US3 scenario 6: in a batch read with a defined schema, an integer beyond its field is absent,
   * as it is without a schema (ADR-0012).
   */
  @Test
  void anIntegerBeyondItsFieldIsAbsentInABatchReadWithADefinedSchema()
      throws IOException, URISyntaxException {
    final StructType schema =
        StructType.fromDDL("resourceType STRING, id STRING, multipleBirthInteger INT");
    final List<Row> rows =
        TransformFixtures.fhirReader()
            .json()
            .read("Patient", corpus("values/defined-schema-integer-beyond-int.ndjson"), schema)
            .select("id", "multipleBirthInteger")
            .collectAsList();
    assertEquals(1, rows.size());
    assertEquals("p3", rows.get(0).getString(0));
    assertTrue(rows.get(0).isNullAt(1));
  }

  /**
   * US3 scenario 7: under a defined schema, an array where a singular string is declared is stored
   * as its JSON text.
   */
  @Test
  void anArrayInASingularStringIsStoredAsItsTextWithADefinedSchema() throws Exception {
    final List<Row> families =
        TransformFixtures.fhirReader()
            .json()
            .read(
                "Patient",
                corpus("values/family-string-and-array.ndjson"),
                StructType.fromDDL(
                    "resourceType STRING, id STRING, name ARRAY<STRUCT<family: STRING>>"))
            .orderBy("id")
            .selectExpr("name[0].family")
            .collectAsList();

    assertEquals("Smith", families.get(0).getString(0));
    assertEquals("[\"A\",\"B\"]", families.get(1).getString(0));
  }

  /**
   * US3 scenario 8: the same conformant content stores equal data from JSON and from XML, with
   * decimals equal in value rather than in text.
   */
  @Test
  void jsonAndXmlStoreEqualData() throws Exception {
    for (final String resourceType : List.of("Patient", "Observation")) {
      final String file = "parity/" + resourceType.toLowerCase();
      final Dataset<Row> fromJson = byValue(ingest(file + ".ndjson", resourceType));
      final Dataset<Row> fromXml = byValue(ingest(file + ".xml", resourceType));

      assertEquals(fromJson.schema(), fromXml.schema(), resourceType);
      assertEquals(fromJson.collectAsList(), fromXml.collectAsList(), resourceType);
    }
  }

  /**
   * XML integers with surrounding whitespace or a sign are read as integers, and XML decimals the
   * safe cast reads are stored as received with the number they read (FR-010, FR-022).
   */
  @Test
  void xmlNumberFormsTheSafeCastReadsAreNumbers() throws Exception {
    final List<Row> patients =
        annotated("Patient", ingest("values/xml-number-forms.xml", "Patient"))
            .orderBy("id")
            .selectExpr(
                "multipleBirthInteger",
                "extension[0].valueDecimal",
                "extension[0]._valueDecimal.__numeric")
            .collectAsList();

    assertEquals(2, patients.get(0).get(0));
    assertEquals(2, patients.get(1).get(0));
    assertEquals(" 1.5", patients.get(2).get(1));
    assertEquals(0, new BigDecimal("1.5").compareTo(patients.get(2).getDecimal(2)));
    assertEquals("+1", patients.get(3).get(1));
    assertEquals(0, BigDecimal.ONE.compareTo(patients.get(3).getDecimal(2)));
    assertEquals("1.", patients.get(4).get(1));
    assertEquals(0, BigDecimal.ONE.compareTo(patients.get(4).getDecimal(2)));
  }

  /** An empty object beside content in other rows is stored as a structure, so it exists. */
  @Test
  void anEmptyObjectBesideContentIsStoredAsAStructure() throws Exception {
    final List<Row> patients =
        ingest("values/empty-object-beside-content.ndjson", "Patient")
            .orderBy("id")
            .selectExpr("maritalStatus")
            .collectAsList();

    assertNotNull(patients.get(0).get(0));
    assertNotNull(patients.get(1).get(0));
  }

  /**
   * FR-013: ingest stores the null positions of primitive and complex arrays as received, for the
   * engine to drop.
   */
  @Test
  void nullPositionsAreStoredAsReceived() throws Exception {
    final Row complex =
        ingest("values/complex-null-positions.ndjson", "Patient")
            .selectExpr("name", "maritalStatus.coding", "contact[0].telecom")
            .first();
    final Row primitive =
        ingest("values/given-null-position.ndjson", "Patient").selectExpr("name[0].given").first();

    assertEquals(2, complex.getList(0).size());
    assertNull(complex.getList(0).get(1));
    assertEquals(2, complex.getList(1).size());
    assertNull(complex.getList(1).get(1));
    assertEquals(2, complex.getList(2).size());
    assertNull(complex.getList(2).get(1));
    assertEquals(Arrays.asList("Ann", null, "Peter"), primitive.getList(0));
  }

  /**
   * US4 scenario 5: with primitive metadata stored, every group holding an id or extensions is kept
   * at its position, where there are more groups than values and where there are no values.
   */
  @Test
  void everyGroupWithContentIsKeptBesideFewerValues() {
    final List<Row> names =
        annotatedWithMetadata("Patient", "values/given-more-groups.ndjson")
            .orderBy("id")
            .selectExpr(
                "name[0]._given.id",
                "transform(name[0]._given, group -> group.extension[0].valueString)")
            .collectAsList();

    assertEquals(Arrays.asList(null, "g1", null), names.get(0).getList(0));
    assertEquals(Arrays.asList(null, null, "withheld"), names.get(0).getList(1));
    assertEquals(List.of("g0"), names.get(1).getList(0));
  }

  /**
   * US1 scenario 6: a score that is only null beside its extension is kept as an item with no value
   * and its extension where primitive metadata is stored, and is absent where it is not.
   */
  @Test
  void aNullScoreBesideItsExtensionIsKeptOnlyWithMetadata() {
    final Row withMetadata =
        annotatedWithMetadata("MolecularSequence", "empty/roc-score-null-with-extension.ndjson")
            .orderBy("id")
            .selectExpr("quality[0].roc.score", "quality[0].roc._score[0].extension[0].valueString")
            .first();
    final Dataset<Row> without =
        annotated(
            "MolecularSequence",
            ingestUnchecked("empty/roc-score-null-with-extension.ndjson", "MolecularSequence"));

    assertEquals(Collections.singletonList(null), withMetadata.getList(0));
    assertEquals("withheld", withMetadata.getString(1));
    assertEquals(
        List.of(
            "{\"resourceType\":\"MolecularSequence\",\"id\":\"m1\",\"coordinateSystem\":0,"
                + "\"quality\":[{\"type\":\"snp\",\"roc\":{}}]}"),
        without.orderBy("id").limit(1).toJSON().collectAsList());
  }

  /** FR-018: ingesting the corpus logs nothing about its content. */
  @Test
  void ingestLogsNothingAboutTheContent() {
    final Logger logger = (Logger) LoggerFactory.getLogger("au.csiro.pathling");
    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    final Level previous = logger.getLevel();
    logger.setLevel(Level.TRACE);
    logger.addAppender(appender);
    try {
      stored()
          .forEach(
              arguments -> {
                final Object[] values = arguments.get();
                annotatedWithMetadata((String) values[1], (String) values[0]).collectAsList();
              });
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(previous);
    }

    assertEquals(
        List.of(), appender.list.stream().map(ILoggingEvent::getFormattedMessage).toList());
  }

  /**
   * FR-009, FR-010: what ingest stores from the corpus, with annotations and primitive metadata, is
   * written back to JSON and to XML without failing.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("stored")
  void theStoredCorpusIsWrittenBackWithoutFailing(
      @Nonnull final String file, @Nonnull final String resourceType) {
    final Dataset<Row> stored = annotatedWithMetadata(resourceType, file);

    assertEquals(
        stored.count(),
        TransformFixtures.fhirWriter().json().write(resourceType, stored).collectAsList().size());
    assertEquals(
        stored.count(),
        TransformFixtures.fhirWriter().xml().write(resourceType, stored).collectAsList().size());
  }

  /**
   * US3 scenario 9, FR-010a: a stored decimal is written to JSON by one rule, as a whole resource
   * and as an element. Text that is a JSON number is written as stored; other text the safe cast
   * reads is written as the number it reads, without trailing zeros; any other text is left out.
   */
  @Test
  void aStoredDecimalIsWrittenToJsonByOneRule() {
    // Each stored text, and the latitude written for it, where one is written. Each resource's id
    // is its position in the list, so that the written resources come out in the same order.
    final List<String> stored =
        List.of(
            "+-1",
            "+.5",
            "+1",
            "007",
            "007.123456789012345678",
            "1.",
            " 1.5",
            "1.5\n",
            "1.5\r\n",
            "1.50",
            "1d",
            "1e400",
            "abc");
    final List<String> written =
        List.of(
            "", "0.5", "1", "7", "7.12345679", "1", "1.5", "1.5", "1.5", "1.50", "", "1e400", "");
    final Dataset<Row> locations =
        TransformFixtures.spark()
            .read()
            .schema(
                StructType.fromDDL(
                    "resourceType STRING, id STRING, position STRUCT<longitude: STRING, latitude:"
                        + " STRING>"))
            .json(
                TransformFixtures.spark()
                    .createDataset(
                        IntStream.range(0, stored.size())
                            .mapToObj(
                                index ->
                                    "{\"resourceType\": \"Location\", \"id\": \""
                                        + id(index)
                                        + "\", \"position\": {\"longitude\": \"0\", \"latitude\":"
                                        + " \""
                                        + stored
                                            .get(index)
                                            .replace("\n", "\\n")
                                            .replace("\r", "\\r")
                                        + "\"}}")
                            .toList(),
                        Encoders.STRING()))
            .orderBy("id");
    final List<String> positions =
        written.stream()
            .map(
                latitude ->
                    "{\"longitude\":0"
                        + (latitude.isEmpty() ? "" : ",\"latitude\":" + latitude)
                        + "}")
            .toList();

    assertEquals(
        IntStream.range(0, stored.size())
            .mapToObj(
                index ->
                    "{\"resourceType\":\"Location\",\"id\":\""
                        + id(index)
                        + "\",\"position\":"
                        + positions.get(index)
                        + "}")
            .toList(),
        TransformFixtures.writer().write("Location", locations).collectAsList());
    final Column position = functions.col("position");
    assertEquals(
        positions,
        locations
            .select(
                TransformFixtures.writer()
                    .writeElement(
                        TransformFixtures.DEFINITIONS
                            .findResourceDefinition("Location")
                            .getChildElement("position")
                            .orElseThrow(),
                        position,
                        locations.select(position).schema().fields()[0].dataType()))
            .collectAsList()
            .stream()
            .map(row -> row.getString(0))
            .toList());
  }

  /**
   * FR-010a: a decimal the cast does not read is left out of JSON while its id and extensions are
   * written, and Pathling reads the written resource back with the extension and no value.
   */
  @Test
  void anInvalidDecimalIsLeftOutAndItsExtensionIsKept() throws Exception {
    final Dataset<Row> stored =
        TransformFixtures.metadataReader()
            .xml()
            .read("Location", corpus("values/decimal-invalid-with-extension.xml"));

    final String written = TransformFixtures.writer().write("Location", stored).first();
    assertTrue(written.contains("\"position\":{\"longitude\":0,"), written);
    assertTrue(written.contains("\"_latitude\":{\"extension\":[" + NOTE + "]}"), written);
    assertFalse(written.contains("\"latitude\""), written);
    final Row read =
        TransformFixtures.metadataReader()
            .json()
            .read(
                "Location",
                TransformFixtures.spark().createDataset(List.of(written), Encoders.STRING()))
            .selectExpr("position.latitude", "position._latitude.extension[0].valueString")
            .first();
    assertNull(read.get(0));
    assertEquals("n", read.get(1));
  }

  /**
   * FR-010a and FR-010b: in a repeating primitive, a value that is not written, a decimal the cast
   * does not read or an integer that ingest stored as null, is written as a null position only
   * where its id or extensions are written beside it, which keeps the values aligned with their
   * metadata. Elsewhere it is left out, its empty metadata position with it, because FHIR JSON
   * allows a null in the array only where the {@code _} array has content at that position.
   * Pathling reads the written resource back with the positions written.
   */
  @ParameterizedTest
  @MethodSource("invalidValuesInArrays")
  void anInvalidValueInAnArrayIsANullPositionOnlyBesideMetadata(
      @Nonnull final String file,
      final boolean metadata,
      @Nonnull final String element,
      @Nonnull final String values,
      @Nonnull final Optional<String> groups,
      @Nonnull final List<Double> readBack)
      throws Exception {
    final FhirReader reader =
        metadata ? TransformFixtures.metadataReader() : TransformFixtures.fhirReader();
    final FhirFormatReader format = file.endsWith(".xml") ? reader.xml() : reader.json();
    final Dataset<Row> stored = format.read("MolecularSequence", corpus(file));

    final String written = TransformFixtures.writer().write("MolecularSequence", stored).first();
    assertTrue(written.contains("\"" + element + "\":" + values), written);
    groups.ifPresentOrElse(
        group -> assertTrue(written.contains("\"_" + element + "\":" + group), written),
        () -> assertFalse(written.contains("\"_" + element + "\""), written));
    final Row read =
        reader
            .json()
            .read(
                "MolecularSequence",
                TransformFixtures.spark().createDataset(List.of(written), Encoders.STRING()))
            .selectExpr("transform(quality[0].roc." + element + ", value -> cast(value as double))")
            .first();
    assertEquals(readBack, read.getList(0));
  }

  @Nonnull
  static Stream<Arguments> invalidValuesInArrays() {
    final String note = "{\"extension\":[" + NOTE + "]}";
    final List<Double> decimals = List.of(0.5, 1.0);
    final List<Double> integers = List.of(1.0, 2.0);
    final Stream<Arguments> decimalCases =
        Stream.of(
            Arguments.of(
                "values/decimal-array-invalid.xml",
                true,
                "precision",
                "[0.5,null,1]",
                Optional.of("[null," + note + ",null]"),
                Arrays.asList(0.5, null, 1.0)),
            Arguments.of(
                "values/decimal-array-invalid.xml",
                false,
                "precision",
                "[0.5,1]",
                Optional.empty(),
                decimals),
            Arguments.of(
                "values/decimal-array-invalid-bare.xml",
                true,
                "precision",
                "[0.5,1]",
                Optional.of("[" + note + ",null]"),
                decimals),
            Arguments.of(
                "values/decimal-array-invalid-bare.xml",
                false,
                "precision",
                "[0.5,1]",
                Optional.empty(),
                decimals));
    return Stream.of(
            decimalCases,
            Stream.of(
                    "values/integer-array-out-of-range.ndjson", "values/integer-array-invalid.xml")
                .flatMap(
                    file ->
                        Stream.of(true, false)
                            .map(
                                metadata ->
                                    Arguments.of(
                                        file,
                                        metadata,
                                        "score",
                                        "[1,2]",
                                        Optional.empty(),
                                        integers))),
            Stream.of(
                    "values/integer-array-out-of-range-with-extension.ndjson",
                    "values/integer-array-invalid-with-extension.xml")
                .flatMap(
                    file ->
                        Stream.of(
                            Arguments.of(
                                file,
                                true,
                                "score",
                                "[1,null,2]",
                                Optional.of("[null," + note + ",null]"),
                                Arrays.asList(1.0, null, 2.0)),
                            Arguments.of(
                                file, false, "score", "[1,2]", Optional.empty(), integers))))
        .flatMap(cases -> cases);
  }

  /**
   * US3 scenario 3: an invalid date is stored as received, with null range annotations, and the
   * load succeeds.
   */
  @Test
  void anInvalidDateIsStoredAsReceivedWithNullAnnotations() throws Exception {
    final Row patient =
        annotated(
                "Patient",
                TransformFixtures.reader()
                    .read("Patient", corpus("values/invalid-birth-date.ndjson")))
            .selectExpr("birthDate", "_birthDate.__start", "_birthDate.__end")
            .first();

    assertEquals("2020-02-30", patient.get(0));
    assertNull(patient.get(1));
    assertNull(patient.get(2));
  }

  /**
   * US3 scenario 3: an invalid decimal is stored as received, with a null numeric annotation, and
   * the load succeeds.
   */
  @Test
  void anInvalidDecimalIsStoredAsReceivedWithANullAnnotation() throws Exception {
    final Row patient =
        annotated(
                "Patient",
                TransformFixtures.fhirReader()
                    .xml()
                    .read("Patient", corpus("values/decimal-not-number.xml")))
            .selectExpr("extension[0].valueDecimal", "extension[0]._valueDecimal.__numeric")
            .first();

    assertEquals("abc", patient.get(0));
    assertNull(patient.get(1));
  }

  /** The id of the resource at a position, which sorts in the order of the positions. */
  @Nonnull
  private static String id(final int index) {
    return "d%02d".formatted(index);
  }

  /** Reads a file of the corpus without a defined schema, as JSON or XML by its extension. */
  @Nonnull
  private static Dataset<Row> ingest(@Nonnull final String file, @Nonnull final String resourceType)
      throws IOException, URISyntaxException {
    return ingest(TransformFixtures.fhirReader(), file, resourceType);
  }

  @Nonnull
  private static Dataset<Row> ingest(
      @Nonnull final FhirReader reader,
      @Nonnull final String file,
      @Nonnull final String resourceType)
      throws IOException, URISyntaxException {
    return file.endsWith(".xml")
        ? reader.xml().read(resourceType, corpus(file))
        : reader.json().read(resourceType, corpus(file));
  }

  /** Reads a file of the corpus without a defined schema or primitive metadata. */
  @Nonnull
  private static Dataset<Row> ingestUnchecked(
      @Nonnull final String file, @Nonnull final String resourceType) {
    try {
      return ingest(file, resourceType);
    } catch (final IOException | URISyntaxException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A file of the corpus as ingest stores it with primitive metadata and every annotation. */
  @Nonnull
  private static Dataset<Row> annotatedWithMetadata(
      @Nonnull final String resourceType, @Nonnull final String file) {
    try {
      return annotated(
          resourceType, ingest(TransformFixtures.metadataReader(), file, resourceType));
    } catch (final IOException | URISyntaxException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The stored resources with each decimal of the parity corpus read as its value. */
  @Nonnull
  private static Dataset<Row> byValue(@Nonnull final Dataset<Row> stored) {
    final String decimal = "decimal(38,8)";
    return "Patient".equals(stored.first().getAs("resourceType"))
        ? stored.withColumn(
            "extension",
            functions.transform(
                functions.col("extension"),
                extension ->
                    extension.withField(
                        "valueDecimal", extension.getField("valueDecimal").cast(decimal))))
        : stored.withColumn(
            "valueQuantity",
            functions
                .col("valueQuantity")
                .withField("value", functions.col("valueQuantity.value").cast(decimal)));
  }

  /** Annotates resources with every annotation, as ingest does with annotations enabled. */
  @Nonnull
  private static Dataset<Row> annotated(
      @Nonnull final String resourceType, @Nonnull final Dataset<Row> resources) {
    return Annotator.of(TransformFixtures.DEFINITIONS, SchemaConfiguration.builder().build())
        .annotate(resourceType, resources);
  }

  /** The documents of a file of the corpus, one per line. */
  @Nonnull
  private static Dataset<String> corpus(@Nonnull final String file)
      throws IOException, URISyntaxException {
    final Path path =
        Path.of(
            Objects.requireNonNull(
                    NonConformantIngestTest.class.getResource("/nonconformant/" + file), file)
                .toURI());
    final List<String> documents =
        Files.readAllLines(path).stream().filter(line -> !line.isBlank()).toList();
    return TransformFixtures.spark().createDataset(documents, Encoders.STRING());
  }
}
