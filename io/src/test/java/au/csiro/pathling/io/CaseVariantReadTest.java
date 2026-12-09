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
import static org.junit.jupiter.params.provider.Arguments.arguments;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

/**
 * Tests that a name matching a defined name only when case is ignored is an undescribed field on
 * every route without a defined schema, whatever the caller's {@code spark.sql.caseSensitive}: it
 * is dropped and named in the warning, the defined name holds exactly its own value, and the read
 * does not fail (FR-006, R40).
 */
class CaseVariantReadTest {

  @Nonnull private static final String CASE_SENSITIVE = "spark.sql.caseSensitive";

  /**
   * Resources holding case variants of {@code gender}, {@code name.family} and, in XML, the {@code
   * value} attribute of {@code birthDate}: only the variant, the variant before the defined name,
   * and the defined name before the variant. Two undescribed names that differ only in case from
   * each other, {@code color} and {@code Color}, are beside them.
   */
  @Nonnull
  private static final List<String> JSON =
      List.of(
          "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"Gender\":\"female\","
              + "\"name\":[{\"Family\":\"Jones\",\"given\":[\"Ann\"]}],\"color\":\"blue\"}",
          "{\"resourceType\":\"Patient\",\"id\":\"p2\",\"Gender\":\"female\",\"gender\":\"male\","
              + "\"name\":[{\"Family\":\"Jones\",\"family\":\"Smith\",\"given\":[\"Ann\"]}],"
              + "\"birthDate\":\"2000-01-01\",\"Color\":\"green\"}",
          "{\"resourceType\":\"Patient\",\"id\":\"p3\",\"gender\":\"male\",\"Gender\":\"female\","
              + "\"name\":[{\"family\":\"Smith\",\"Family\":\"Jones\",\"given\":[\"Ann\"]}],"
              + "\"birthDate\":\"2000-01-01\",\"color\":\"blue\",\"Color\":\"green\"}");

  /** The same resources in XML. */
  @Nonnull
  private static final List<String> XML =
      List.of(
          "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p1\"/>"
              + "<name><Family value=\"Jones\"/><given value=\"Ann\"/></name>"
              + "<Gender value=\"female\"/><birthDate Value=\"1999-01-01\"/>"
              + "<color value=\"blue\"/></Patient>",
          "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p2\"/>"
              + "<name><Family value=\"Jones\"/><family value=\"Smith\"/><given value=\"Ann\"/>"
              + "</name><Gender value=\"female\"/><gender value=\"male\"/>"
              + "<birthDate Value=\"1999-01-01\" value=\"2000-01-01\"/>"
              + "<Color value=\"green\"/></Patient>",
          "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p3\"/>"
              + "<name><family value=\"Smith\"/><Family value=\"Jones\"/><given value=\"Ann\"/>"
              + "</name><gender value=\"male\"/><Gender value=\"female\"/>"
              + "<birthDate value=\"2000-01-01\" Value=\"1999-01-01\"/>"
              + "<color value=\"blue\"/><Color value=\"green\"/></Patient>");

  /** What each route stores, in id order: the defined names with their own values alone. */
  @Nonnull
  private static final List<String> EXPECTED =
      List.of(
          "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{\"given\":[\"Ann\"]}]}",
          "{\"resourceType\":\"Patient\",\"id\":\"p2\","
              + "\"name\":[{\"family\":\"Smith\",\"given\":[\"Ann\"]}],"
              + "\"gender\":\"male\",\"birthDate\":\"2000-01-01\"}",
          "{\"resourceType\":\"Patient\",\"id\":\"p3\","
              + "\"name\":[{\"family\":\"Smith\",\"given\":[\"Ann\"]}],"
              + "\"gender\":\"male\",\"birthDate\":\"2000-01-01\"}");

  @TempDir Path directory;

  static Stream<Arguments> routes() {
    return Stream.of("jsonFiles", "jsonDocuments", "jsonBundles", "xmlDocuments", "xmlBundles")
        .flatMap(route -> Stream.of(arguments(route, false), arguments(route, true)));
  }

  @ParameterizedTest(name = "{0} caseSensitive={1}")
  @MethodSource("routes")
  void caseVariantsAreDroppedWithTheWarningAndDefinedNamesKeepTheirValues(
      @Nonnull final String route, final boolean caseSensitive) {
    final Logger logger = (Logger) LoggerFactory.getLogger(SchemaCheck.class);
    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    final List<String> read;
    try {
      read = inSession(caseSensitive, () -> read(route).orderBy("id").toJSON().collectAsList());
    } finally {
      logger.detachAppender(appender);
    }

    assertEquals(EXPECTED, read);
    assertEquals(
        List.of(
            "WARN Patient: dropped fields not defined by FHIR R4: "
                + (route.startsWith("xml")
                    ? "Color, Gender, birthDate.Value, color, name.Family"
                    : "Color, Gender, color, name.Family")),
        appender.list.stream()
            .map(event -> event.getLevel() + " " + event.getFormattedMessage())
            .toList());
  }

  static Stream<Arguments> xmlRoutes() {
    return Stream.of("xmlDocuments", "xmlBundles")
        .flatMap(route -> Stream.of(arguments(route, false), arguments(route, true)));
  }

  /**
   * FHIR R4 defines {@code ClaimResponse.addItem.subdetailSequence} beside {@code
   * ClaimResponse.error.subDetailSequence}, so each spelling is a case variant where the other is
   * defined. Each element holds only the spelling defined at its own level, even where the batch
   * holds both spellings correctly placed.
   */
  @ParameterizedTest(name = "{0} caseSensitive={1}")
  @MethodSource("xmlRoutes")
  void spellingDefinedElsewhereInTheResourceIsACaseVariantWhereItIsNot(
      @Nonnull final String route, final boolean caseSensitive) {
    final List<String> claims =
        List.of(
            "<ClaimResponse xmlns=\"http://hl7.org/fhir\"><id value=\"c1\"/>"
                + "<addItem><subdetailSequence value=\"1\"/></addItem>"
                + "<error><subDetailSequence value=\"5\"/><code><text value=\"e\"/></code></error>"
                + "</ClaimResponse>",
            "<ClaimResponse xmlns=\"http://hl7.org/fhir\"><id value=\"c2\"/>"
                + "<addItem><itemSequence value=\"2\"/><subDetailSequence value=\"7\"/></addItem>"
                + "<error><subdetailSequence value=\"9\"/><code><text value=\"e\"/></code></error>"
                + "</ClaimResponse>");

    final List<String> read =
        inSession(caseSensitive, () -> readXml(route, "ClaimResponse", claims));

    assertEquals(
        List.of(
            "{\"resourceType\":\"ClaimResponse\",\"id\":\"c1\","
                + "\"addItem\":[{\"subdetailSequence\":[1]}],"
                + "\"error\":[{\"subDetailSequence\":5,\"code\":{\"text\":\"e\"}}]}",
            "{\"resourceType\":\"ClaimResponse\",\"id\":\"c2\","
                + "\"addItem\":[{\"itemSequence\":[2]}],"
                + "\"error\":[{\"code\":{\"text\":\"e\"}}]}"),
        read);
  }

  /**
   * FHIR R4 defines {@code Contract.subType} and {@code Contract.term.subType} beside {@code
   * Contract.term.asset.subtype}. Each element holds only the spelling defined at its own level.
   */
  @ParameterizedTest(name = "{0} caseSensitive={1}")
  @MethodSource("xmlRoutes")
  void contractSubtypesHoldOnlyTheSpellingDefinedAtTheirLevel(
      @Nonnull final String route, final boolean caseSensitive) {
    final List<String> contracts =
        List.of(
            "<Contract xmlns=\"http://hl7.org/fhir\"><id value=\"k1\"/>"
                + "<subType><text value=\"A\"/></subType>"
                + "<term><text value=\"t\"/><subType><text value=\"B\"/></subType>"
                + "<asset><subtype><text value=\"C\"/></subtype><text value=\"a\"/></asset>"
                + "</term></Contract>",
            "<Contract xmlns=\"http://hl7.org/fhir\"><id value=\"k2\"/>"
                + "<subtype><text value=\"W\"/></subtype>"
                + "<term><text value=\"t\"/><subtype><text value=\"X\"/></subtype>"
                + "<asset><subType><text value=\"Y\"/></subType><text value=\"a\"/></asset>"
                + "</term></Contract>");

    final List<String> read = inSession(caseSensitive, () -> readXml(route, "Contract", contracts));

    assertEquals(
        List.of(
            "{\"resourceType\":\"Contract\",\"id\":\"k1\","
                + "\"subType\":[{\"text\":\"A\"}],"
                + "\"term\":[{\"subType\":{\"text\":\"B\"},\"text\":\"t\","
                + "\"asset\":[{\"subtype\":[{\"text\":\"C\"}],\"text\":\"a\"}]}]}",
            "{\"resourceType\":\"Contract\",\"id\":\"k2\","
                + "\"term\":[{\"text\":\"t\",\"asset\":[{\"text\":\"a\"}]}]}"),
        read);
  }

  @Nonnull
  private static List<String> readXml(
      @Nonnull final String route,
      @Nonnull final String resourceType,
      @Nonnull final List<String> documents) {
    final FhirReader reader = TransformFixtures.fhirReader();
    final Dataset<Row> read =
        "xmlDocuments".equals(route)
            ? reader.xml().read(resourceType, strings(documents))
            : reader
                .xml()
                .readBundles(
                    resourceType,
                    strings(
                        List.of(
                            DefinedSchemaReadTest.xmlBundle(documents.toArray(String[]::new)))));
    return read.orderBy("id").toJSON().collectAsList();
  }

  /**
   * A contained resource is written within a wrapper named by its type, which can match a defined
   * name only when case is ignored, as {@code Patient} matches {@code patient}. It is within
   * content the layout does not store (FR-002), so the read is as it would be without it.
   */
  @Test
  void containedResourceNamedLikeAnElementLeavesTheReadAsItIs() {
    final String allergy =
        "<AllergyIntolerance xmlns=\"http://hl7.org/fhir\"><id value=\"a1\"/>"
            + "<contained><Patient><id value=\"p\"/><gender value=\"male\"/></Patient></contained>"
            + "<patient><reference value=\"#p\"/><display value=\"Ann\"/></patient>"
            + "</AllergyIntolerance>";
    final List<String> read =
        inSession(
            false,
            () ->
                TransformFixtures.fhirReader()
                    .xml()
                    .read("AllergyIntolerance", strings(List.of(allergy)))
                    .toJSON()
                    .collectAsList());

    assertEquals(
        List.of(
            "{\"resourceType\":\"AllergyIntolerance\",\"id\":\"a1\","
                + "\"patient\":{\"reference\":\"#p\",\"display\":\"Ann\"}}"),
        read);
  }

  @Nonnull
  private Dataset<Row> read(@Nonnull final String route) {
    final FhirReader reader = TransformFixtures.fhirReader();
    return switch (route) {
      case "jsonFiles" ->
          reader
              .json()
              .read("Patient", TransformFixtures.corpus(directory, JSON.toArray(String[]::new)));
      case "jsonDocuments" -> reader.json().read("Patient", strings(JSON));
      case "jsonBundles" ->
          reader
              .json()
              .readBundles(
                  "Patient",
                  strings(List.of(DefinedSchemaReadTest.jsonBundle(JSON.toArray(String[]::new)))));
      case "xmlDocuments" -> reader.xml().read("Patient", strings(XML));
      case "xmlBundles" ->
          reader
              .xml()
              .readBundles(
                  "Patient",
                  strings(List.of(DefinedSchemaReadTest.xmlBundle(XML.toArray(String[]::new)))));
      default -> throw new IllegalArgumentException(route);
    };
  }

  /** Runs an action with the caller's session resolving names case-sensitively or not. */
  @Nonnull
  private static <T> T inSession(final boolean caseSensitive, @Nonnull final Supplier<T> action) {
    final SparkSession spark = TransformFixtures.spark();
    spark.conf().set(CASE_SENSITIVE, String.valueOf(caseSensitive));
    try {
      return action.get();
    } finally {
      spark.conf().unset(CASE_SENSITIVE);
    }
  }

  @Nonnull
  private static Dataset<String> strings(@Nonnull final List<String> values) {
    return TransformFixtures.spark().createDataset(values, Encoders.STRING());
  }
}
