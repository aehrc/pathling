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

import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests that the reader gives the same result from a dataset of documents as from a file of the
 * same documents, and that text which is not JSON fails the read from either (decision 70).
 */
class FhirJsonReaderTest {

  /** Text unique to the failure of a read with a schema on a null document. */
  @Nonnull private static final String NULL_DOCUMENT = "a FHIR JSON document is null";

  @Nonnull
  private static final List<String> DOCUMENTS =
      List.of(
          "{\"resourceType\":\"Patient\",\"id\":\"1\",\"gender\":\"female\","
              + "\"name\":[{\"family\":\"Smith\",\"given\":[\"Jane\"]}]}",
          "{\"resourceType\":\"Patient\",\"id\":\"2\",\"multipleBirthInteger\":2,"
              + "\"birthDate\":\"1980-01-01\"}");

  @Test
  void readsADatasetOfDocumentsAsItReadsAFileOfThem(@TempDir @Nonnull final Path directory) {
    final String path = TransformFixtures.corpus(directory, DOCUMENTS.toArray(String[]::new));

    final Dataset<Row> fromFile = TransformFixtures.reader().read("Patient", path);
    final Dataset<Row> fromDataset =
        TransformFixtures.reader().read("Patient", documents(DOCUMENTS));

    assertEquals(fromFile.schema(), fromDataset.schema());
    assertEquals(sorted(fromFile), sorted(fromDataset));
  }

  @Test
  void failsOnADocumentThatIsNotJson() {
    final Dataset<String> documents =
        documents(List.of(DOCUMENTS.get(0), "{\"resourceType\":\"Patient\",\"id\":"));

    assertThrows(
        Exception.class,
        () -> TransformFixtures.reader().read("Patient", documents).collectAsList());
  }

  /**
   * A schema that leaves nothing to parse, such as an empty one, still fails the read on text that
   * is not JSON, by every route, and keeps a row for each document that is.
   */
  @ParameterizedTest
  @ValueSource(strings = {"files", "documents", "bundles"})
  void failsOnTextThatIsNotJsonWithASchemaThatLeavesNothingToParse(
      @Nonnull final String route, @TempDir @Nonnull final Path directory) throws IOException {
    final StructType empty = new StructType();

    assertEquals(DOCUMENTS.size(), readWithSchema(route, directory, DOCUMENTS, empty).count());
    final List<String> malformed = List.of(DOCUMENTS.get(0), "{not json");
    assertThrows(Exception.class, () -> readWithSchema(route, directory, malformed, empty).count());
  }

  /**
   * A blank or whitespace-only document holds no resource, so a read with a schema gives no row for
   * it, as a read without one does.
   */
  @Test
  void readWithSchemaGivesNoRowForABlankDocument() {
    final List<String> withBlanks =
        List.of(DOCUMENTS.get(0), "", "   ", DOCUMENTS.get(1), "\t \t", " \r\n ");
    final Dataset<Row> withoutSchema =
        TransformFixtures.reader().read("Patient", documents(withBlanks));
    final StructType schema = withoutSchema.schema();

    final Dataset<Row> withSchema =
        TransformFixtures.reader().read("Patient", documents(withBlanks), schema);

    assertEquals(DOCUMENTS.size(), withoutSchema.count());
    assertEquals(sorted(withoutSchema), sorted(withSchema));
  }

  /**
   * A null document fails a read with a schema, as it fails a read without one, which follows
   * Spark's JSON reader in fail-fast mode.
   */
  @Test
  void readWithSchemaFailsOnANullDocument() {
    final StructType schema =
        TransformFixtures.reader().read("Patient", documents(DOCUMENTS)).schema();
    final List<String> withNull = new ArrayList<>(DOCUMENTS);
    withNull.add(null);

    assertThrows(
        Exception.class,
        () -> TransformFixtures.reader().read("Patient", documents(withNull)).collectAsList());
    final Exception failure =
        assertThrows(
            Exception.class,
            () ->
                TransformFixtures.reader()
                    .read("Patient", documents(withNull), schema)
                    .collectAsList());
    assertTrue(String.valueOf(failure.getMessage()).contains(NULL_DOCUMENT), failure::getMessage);
  }

  /**
   * A null document fails a read with a schema that leaves nothing to parse too, so that it is not
   * kept as a resource with every element absent.
   */
  @Test
  void readWithASchemaThatLeavesNothingToParseFailsOnANullDocument() {
    final List<String> withNull = new ArrayList<>(DOCUMENTS);
    withNull.add(null);

    final Exception failure =
        assertThrows(
            Exception.class,
            () ->
                TransformFixtures.reader()
                    .read("Patient", documents(withNull), new StructType())
                    .collectAsList());
    assertTrue(String.valueOf(failure.getMessage()).contains(NULL_DOCUMENT), failure::getMessage);
  }

  /**
   * Only the whitespace JSON allows makes a document blank: a document of a form feed or a vertical
   * tab alone is not JSON, so it fails a read with a schema, as it fails a read without one.
   */
  @ParameterizedTest
  @ValueSource(strings = {"\f", "\u000B", " \f "})
  void readWithSchemaFailsOnADocumentOfWhitespaceThatJsonDoesNotAllow(
      @Nonnull final String document) {
    final StructType schema =
        TransformFixtures.reader().read("Patient", documents(DOCUMENTS)).schema();
    final List<String> withDocument = List.of(DOCUMENTS.get(0), document);

    assertThrows(
        Exception.class,
        () -> TransformFixtures.reader().read("Patient", documents(withDocument)).collectAsList());
    assertThrows(
        Exception.class,
        () ->
            TransformFixtures.reader()
                .read("Patient", documents(withDocument), schema)
                .collectAsList());
  }

  /**
   * A document without a resource type is JSON, so a value in it that does not fit its field is
   * absent and the rest of the document kept, by every route that reads documents, as it is in a
   * document with one (ADR-0010, ADR-0012).
   */
  @ParameterizedTest
  @ValueSource(strings = {"files", "documents"})
  void aValueThatDoesNotFitIsAbsentFromADocumentWithoutAResourceType(
      @Nonnull final String route, @TempDir @Nonnull final Path directory) throws IOException {
    final List<String> documents =
        List.of(
            "{\"id\":\"1\",\"multipleBirthInteger\":\"\"}",
            "{\"resourceType\":\"Patient\",\"id\":\"2\",\"multipleBirthInteger\":5}");
    final List<String> beyondInt = List.of("{\"id\":\"1\",\"multipleBirthInteger\":99999999999}");
    final StructType schema =
        StructType.fromDDL("resourceType STRING, id STRING, multipleBirthInteger INT");

    final Dataset<Row> inferred =
        "files".equals(route)
            ? TransformFixtures.reader()
                .read(
                    "Patient",
                    TransformFixtures.corpus(
                        Files.createTempDirectory(directory, "corpus"),
                        documents.toArray(String[]::new)))
            : TransformFixtures.reader().read("Patient", documents(documents));

    assertEquals(
        List.of("[1,null]", "[2,5]"),
        sorted(inferred.select("id", "multipleBirthInteger")).stream().map(Row::toString).toList());
    assertEquals(
        List.of("[1,null]"),
        readWithSchema(route, directory, beyondInt, schema)
            .select("id", "multipleBirthInteger")
            .collectAsList()
            .stream()
            .map(Row::toString)
            .toList());
  }

  /**
   * With partial results off, a value that does not fit can leave the fields beside it unread, the
   * resource type among them, and the document is still read rather than failing as though it were
   * not JSON.
   */
  @Test
  void aValueThatDoesNotFitDoesNotFailTheReadWithPartialResultsOff() {
    final StructType schema =
        StructType.fromDDL(
            "resourceType STRING, id STRING, communication ARRAY<STRUCT<preferred: BOOLEAN>>");
    final List<String> documents =
        List.of(
            "{\"communication\":[{\"preferred\":\"yes\"}],\"resourceType\":\"Patient\","
                + "\"id\":\"1\"}");
    final String setting = "spark.sql.json.enablePartialResults";
    TransformFixtures.spark().conf().set(setting, "false");
    try {
      assertEquals(
          1,
          TransformFixtures.reader()
              .withoutInputCheck()
              .read("Patient", documents(documents), schema)
              .collectAsList()
              .size());
    } finally {
      TransformFixtures.spark().conf().unset(setting);
    }
  }

  /**
   * Each resource is parsed with its shape once, by the routes that parse documents in a
   * projection, so that the check that each is JSON costs no second parse of every document.
   */
  @ParameterizedTest
  @ValueSource(strings = {"documents", "bundles", "bundlesWithoutSchema"})
  void eachResourceIsParsedWithItsShapeOnce(
      @Nonnull final String route, @TempDir @Nonnull final Path directory) {
    final StructType schema =
        StructType.fromDDL("resourceType STRING, id STRING, multipleBirthInteger INT");
    final String[] lines =
        "documents".equals(route)
            ? DOCUMENTS.toArray(String[]::new)
            : new String[] {DefinedSchemaReadTest.jsonBundle(DOCUMENTS.toArray(String[]::new))};
    // Text read from files, so that the plan is not folded into a local relation.
    final Dataset<String> text =
        TransformFixtures.spark().read().textFile(TransformFixtures.corpus(directory, lines));
    final FhirJsonReader reader = TransformFixtures.reader();

    final Dataset<Row> read =
        switch (route) {
          case "documents" -> reader.read("Patient", text, schema);
          case "bundles" -> reader.readBundles("Patient", text, schema);
          default -> reader.readBundles("Patient", text);
        };

    final String plan = read.queryExecution().optimizedPlan().toString();
    assertEquals(
        1,
        Pattern.compile("from_json\\((?!StructField\\(__corrupt_record,)")
            .matcher(plan)
            .results()
            .count(),
        plan);
    assertEquals(DOCUMENTS.size(), read.collectAsList().size());
  }

  /**
   * A document that is not JSON fails a read without the input check even where the query needs no
   * element of the resources, such as a count, from text that Spark does not fold into a local
   * relation (ADR-0010).
   */
  @Test
  void aDocumentThatIsNotJsonFailsACountWithoutTheInputCheck(
      @TempDir @Nonnull final Path directory) {
    final StructType schema = StructType.fromDDL("resourceType STRING, id STRING");
    final Dataset<String> text =
        TransformFixtures.spark()
            .read()
            .textFile(TransformFixtures.corpus(directory, DOCUMENTS.get(0), "{not json"));

    final Dataset<Row> read =
        TransformFixtures.reader().withoutInputCheck().read("Patient", text, schema);

    final Exception error = assertThrows(Exception.class, read::count);
    assertTrue(error.getMessage().contains("not well-formed JSON"), error.getMessage());
  }

  /** A valid non-object is not a resource, but is not malformed JSON either. */
  @ParameterizedTest
  @ValueSource(strings = {"null", "1", "\"x\"", "[]", "[1, true]", "  true  "})
  void aWellFormedNonObjectFailsAReadWithoutTheInputCheck(
      @Nonnull final String document, @TempDir @Nonnull final Path directory) {
    final StructType schema = StructType.fromDDL("resourceType STRING, id STRING");
    final Dataset<String> text =
        TransformFixtures.spark()
            .read()
            .textFile(TransformFixtures.corpus(directory, DOCUMENTS.get(0), document));

    final Dataset<Row> read =
        TransformFixtures.reader().withoutInputCheck().read("Patient", text, schema);

    final Exception error = assertThrows(Exception.class, read::count);
    assertTrue(error.getMessage().contains("not a JSON object"), error.getMessage());
  }

  /** Reads documents with a schema by a route: files, a dataset of them, or a bundle of them. */
  @Nonnull
  private static Dataset<Row> readWithSchema(
      @Nonnull final String route,
      @Nonnull final Path directory,
      @Nonnull final List<String> documents,
      @Nonnull final StructType schema)
      throws IOException {
    final FhirJsonReader reader = TransformFixtures.reader();
    return switch (route) {
      case "files" ->
          reader.read(
              "Patient",
              TransformFixtures.corpus(
                  Files.createTempDirectory(directory, "corpus"), documents.toArray(String[]::new)),
              schema);
      case "documents" -> reader.read("Patient", documents(documents), schema);
      case "bundles" ->
          reader.readBundles(
              "Patient",
              documents(
                  List.of(DefinedSchemaReadTest.jsonBundle(documents.toArray(String[]::new)))),
              schema);
      default -> throw new IllegalArgumentException(route);
    };
  }

  @Nonnull
  private static Dataset<String> documents(@Nonnull final List<String> documents) {
    return TransformFixtures.spark().createDataset(documents, Encoders.STRING());
  }

  @Nonnull
  private static List<Row> sorted(@Nonnull final Dataset<Row> dataset) {
    return dataset.collectAsList().stream()
        .sorted(
            Comparator.comparing(
                row -> row.<String>getAs("id"), Comparator.nullsFirst(Comparator.naturalOrder())))
        .toList();
  }
}
