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

import au.csiro.pathling.schema.LayoutFields;
import jakarta.annotation.Nonnull;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import scala.jdk.javaapi.CollectionConverters;

/**
 * Tests that a read with a schema defined up front of a streaming dataset returns a streaming
 * dataset with the layout schema, since it needs no pass over the data (T010, FR-012, research R4,
 * R5).
 */
class DefinedSchemaStreamingReadTest {

  @Nonnull
  private static final StructType SCHEMA =
      StructType.fromDDL("resourceType STRING, id STRING, gender STRING, birthDate STRING");

  /** A schema with a repeating and a single structure, in which an error can sit. */
  @Nonnull
  private static final StructType NESTED_SCHEMA =
      StructType.fromDDL(
          "resourceType STRING, id STRING, name ARRAY<STRUCT<family STRING>>,"
              + " maritalStatus STRUCT<text STRING>");

  @Nonnull
  private static final String PATIENT_JSON =
      "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"gender\":\"female\",\"active\":true}";

  @Nonnull
  private static final String PATIENT_XML =
      "<Patient xmlns=\"http://hl7.org/fhir\"><id value=\"p1\"/><active value=\"true\"/>"
          + "<gender value=\"female\"/></Patient>";

  /** Reads a stream holding one document, by the way that a route names. */
  @Nonnull
  private static Dataset<Row> read(
      @Nonnull final String route, @Nonnull final Dataset<String> documents) {
    final FhirReader reader = TransformFixtures.fhirReader();
    return switch (route) {
      case "jsonDocuments" -> reader.json().read("Patient", documents, SCHEMA);
      case "jsonBundles" -> reader.json().readBundles("Patient", documents, SCHEMA);
      case "xmlDocuments" -> reader.xml().read("Patient", documents, SCHEMA);
      case "xmlBundles" -> reader.xml().readBundles("Patient", documents, SCHEMA);
      default -> throw new IllegalArgumentException(route);
    };
  }

  @Nonnull
  private static String document(@Nonnull final String route) {
    return switch (route) {
      case "jsonDocuments" -> PATIENT_JSON;
      case "jsonBundles" -> DefinedSchemaReadTest.jsonBundle(PATIENT_JSON);
      case "xmlDocuments" -> PATIENT_XML;
      case "xmlBundles" -> DefinedSchemaReadTest.xmlBundle(PATIENT_XML);
      default -> throw new IllegalArgumentException(route);
    };
  }

  @ParameterizedTest
  @ValueSource(strings = {"jsonDocuments", "jsonBundles", "xmlDocuments", "xmlBundles"})
  void returnsStreamingDatasetWithLayoutSchema(@Nonnull final String route)
      throws TimeoutException {
    final MemoryStream<String> stream =
        MemoryStream.apply(Encoders.STRING(), TransformFixtures.spark());
    stream.addData(CollectionConverters.asScala(List.of(document(route))));

    final Dataset<Row> result = read(route, stream.toDS());

    assertTrue(result.isStreaming());
    assertEquals(SCHEMA.add(LayoutFields.LAYOUT_COLUMN), result.schema());
    final String table = "defined_" + route;
    final StreamingQuery query =
        result.writeStream().format("memory").queryName(table).outputMode("append").start();
    try {
      query.processAllAvailable();
    } finally {
      query.stop();
    }
    final List<Row> rows = TransformFixtures.spark().table(table).collectAsList();
    assertEquals(List.of(RowFactory.create("Patient", "p1", "female", null, null)), rows);
  }

  /**
   * A stream is parsed as it arrives, so a value that does not fit its field is absent and the rest
   * of its resource is kept, as in a batch, rather than failing the stream (ADR-0010, ADR-0012).
   */
  @Test
  void aValueThatDoesNotFitItsFieldIsAbsentFromAStream() throws TimeoutException {
    final StructType schema =
        StructType.fromDDL(
            "resourceType STRING, id STRING, multipleBirthInteger INT, active BOOLEAN");
    final List<String> documents =
        List.of(
            patient("p1", "\"5\""),
            patient("p2", "1.5"),
            patient("p3", "99999999999"),
            patient("p4", "\"\""),
            patient("p5", "{\"x\":1}"),
            patient("p6", "3"));
    final MemoryStream<String> stream =
        MemoryStream.apply(Encoders.STRING(), TransformFixtures.spark());
    stream.addData(CollectionConverters.asScala(documents));

    final Dataset<Row> result =
        TransformFixtures.fhirReader().json().read("Patient", stream.toDS(), schema);

    assertEquals(
        List.of(
            "[p1,null,true]",
            "[p2,null,true]",
            "[p3,null,true]",
            "[p4,null,true]",
            "[p5,null,true]",
            "[p6,3,true]"),
        collected(result.select("id", "multipleBirthInteger", "active"), "defined_values"));
  }

  /** A document that is not JSON still fails a stream, as it fails a batch (ADR-0010). */
  @Test
  void aDocumentThatIsNotJsonFailsAStream() {
    final MemoryStream<String> stream =
        MemoryStream.apply(Encoders.STRING(), TransformFixtures.spark());
    stream.addData(CollectionConverters.asScala(List.of(patient("p1", "1"), "{not json")));

    final Dataset<Row> result =
        TransformFixtures.fhirReader().json().read("Patient", stream.toDS(), SCHEMA);

    assertThrows(Exception.class, () -> collected(result, "defined_not_json"));
  }

  /**
   * A document that is not JSON fails a stream even where the query needs no element of the
   * resources, such as a count (ADR-0010).
   */
  @Test
  void aDocumentThatIsNotJsonFailsACountOfAStream() throws TimeoutException {
    final MemoryStream<String> stream =
        MemoryStream.apply(Encoders.STRING(), TransformFixtures.spark());
    stream.addData(CollectionConverters.asScala(List.of(patient("p1", "1"), "{not json")));
    final Dataset<Row> counted =
        TransformFixtures.fhirReader()
            .json()
            .read("Patient", stream.toDS(), SCHEMA)
            .groupBy()
            .count();
    final StreamingQuery query =
        counted
            .writeStream()
            .format("memory")
            .queryName("defined_not_json_count")
            .outputMode("complete")
            .start();

    try {
      final Exception error = assertThrows(Exception.class, query::processAllAvailable);
      assertTrue(error.getMessage().contains("not well-formed JSON"), error.getMessage());
    } finally {
      query.stop();
    }
  }

  /**
   * A document that is not JSON fails a stream wherever the error sits, including within a
   * structure, beside which Spark keeps the fields it has read (ADR-0010).
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{\"family\":\"a\"},{\"family\":"
            + " tru}]}",
        "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"maritalStatus\":{\"text\":'x'}}",
        "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{\"family\":NaN}]}",
        "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{\"family\":\"a\"}]"
      })
  void aDocumentThatIsNotJsonWithinAStructureFailsAStream(@Nonnull final String document) {
    final MemoryStream<String> stream =
        MemoryStream.apply(Encoders.STRING(), TransformFixtures.spark());
    stream.addData(CollectionConverters.asScala(List.of(document)));

    final Dataset<Row> result =
        TransformFixtures.fhirReader().json().read("Patient", stream.toDS(), NESTED_SCHEMA);

    assertThrows(Exception.class, () -> collected(result.select("id"), "defined_nested_not_json"));
  }

  /**
   * A value within a structure that does not fit its field does not fail a stream: the resource is
   * kept, with the structure's other values (ADR-0012).
   */
  @Test
  void aValueWithinAStructureThatDoesNotFitDoesNotFailAStream() throws TimeoutException {
    final MemoryStream<String> stream =
        MemoryStream.apply(Encoders.STRING(), TransformFixtures.spark());
    stream.addData(
        CollectionConverters.asScala(
            List.of(
                "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{\"family\":\"a\"},5],"
                    + "\"maritalStatus\":\"single\"}")));

    final Dataset<Row> result =
        TransformFixtures.fhirReader().json().read("Patient", stream.toDS(), NESTED_SCHEMA);

    assertEquals(
        List.of("[p1,null]"),
        collected(result.select("id", "maritalStatus"), "defined_nested_value"));
  }

  /**
   * A batch read without the input check finds a document that is not JSON within a structure as a
   * stream finds it.
   */
  @Test
  void aDocumentThatIsNotJsonWithinAStructureFailsABatchWithoutTheInputCheck() {
    final Dataset<String> documents =
        TransformFixtures.spark()
            .createDataset(
                List.of(
                    "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{\"family\": tru}]}"),
                Encoders.STRING());

    final Dataset<Row> result =
        TransformFixtures.fhirReader()
            .json()
            .withoutInputCheck()
            .read("Patient", documents, NESTED_SCHEMA);

    assertThrows(Exception.class, result::collectAsList);
  }

  /** One Patient whose multiple birth holds the given JSON value. */
  @Nonnull
  private static String patient(@Nonnull final String id, @Nonnull final String multipleBirth) {
    return "{\"resourceType\":\"Patient\",\"id\":\""
        + id
        + "\",\"multipleBirthInteger\":"
        + multipleBirth
        + ",\"active\":true}";
  }

  /** Runs a stream to completion into a table, and returns its rows as text, sorted. */
  @Nonnull
  private static List<String> collected(
      @Nonnull final Dataset<Row> result, @Nonnull final String table) throws TimeoutException {
    final StreamingQuery query =
        result.writeStream().format("memory").queryName(table).outputMode("append").start();
    try {
      query.processAllAvailable();
    } finally {
      query.stop();
    }
    return TransformFixtures.spark().table(table).collectAsList().stream()
        .map(Row::toString)
        .sorted()
        .toList();
  }
}
