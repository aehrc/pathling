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

package au.csiro.pathling.projection;

import static org.assertj.core.api.Assertions.assertThat;

import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.io.NonConformantParquetFixtures;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.datasource.DatasetDataSource;
import au.csiro.pathling.test.datasource.PrunedSchemaReader;
import au.csiro.pathling.test.layout.PofDatasets;
import au.csiro.pathling.views.FhirView;
import au.csiro.pathling.views.FhirViewExecutor;
import com.google.gson.Gson;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.ArrayType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests the rows and columns a view gives over arrays holding null positions (US4 scenario 7,
 * FR-013, FR-017a): a dropped null position gives no row, and a null value backed by stored
 * metadata gives a row with a null value column and its id, while a column leaves it out. The data
 * is written directly and ingested, with the primitive metadata stored and not.
 */
@SpringBootUnitTest
class NullPositionViewTest {

  /** Given names with an id and an extension at a null value, and an id at {@code "Bob"}. */
  private static final String WITH_IDS =
      "{\"resourceType\":\"Patient\",\"id\":\"a3\",\"name\":[{\"given\":[null,\"Bob\"],"
          + "\"_given\":[{\"id\":\"g0\",\"extension\":[{\"url\":\"http://example.org/note\","
          + "\"valueString\":\"x\"}]},{\"id\":\"g1\"}]}]}";

  /** Given names with a null position that no metadata backs, and ids at the values. */
  private static final String WITH_NULL =
      "{\"resourceType\":\"Patient\",\"id\":\"a1\",\"name\":[{\"given\":[\"Ann\",null,\"Peter\"],"
          + "\"_given\":[{\"id\":\"g0\"},null,{\"id\":\"g2\"}]}]}";

  @Autowired SparkSession spark;

  @Autowired FhirEncoders fhirEncoders;

  @Autowired Gson gson;

  @TempDir Path tempDir;

  /**
   * A null value backed by stored metadata gives a row of its own, with its id and a null value,
   * from {@code forEach}, {@code forEachOrNull} and {@code repeat}; a collection column leaves it
   * out, and it is counted.
   */
  @Test
  void aNullValueBackedByMetadataGivesARowWithItsId() {
    for (final Dataset<Row> patients : patients(true)) {
      for (final String unnesting : List.of("forEach", "forEachOrNull")) {
        assertThat(rows(patients, "a3", unnesting(unnesting)))
            .as(unnesting)
            .containsExactly("g0|null|0", "g1|Bob|1");
      }
      assertThat(rows(patients, "a3", REPEAT)).containsExactly("g0|null", "g1|Bob");
      assertThat(rows(patients, "a3", COLUMNS)).containsExactly("[Bob]|2");
    }
  }

  /** Without the metadata stored, the null value is dropped, so it gives no row. */
  @Test
  void aNullValueWithoutMetadataGivesNoRow() {
    for (final Dataset<Row> patients : patients(false)) {
      for (final String unnesting : List.of("forEach", "forEachOrNull")) {
        assertThat(rows(patients, "a3", unnesting(unnesting)))
            .as(unnesting)
            .containsExactly("null|Bob|0");
      }
      assertThat(rows(patients, "a3", REPEAT)).containsExactly("null|Bob");
      assertThat(rows(patients, "a3", COLUMNS)).containsExactly("[Bob]|1");
    }
  }

  /**
   * A null position that no metadata backs gives no row, with the metadata stored and not; the ids
   * of the values are read only where the metadata is stored.
   */
  @Test
  void aNullPositionGivesNoRow() {
    for (final boolean metadata : List.of(true, false)) {
      final String first = metadata ? "g0" : "null";
      final String second = metadata ? "g2" : "null";
      for (final Dataset<Row> patients : patients(metadata)) {
        for (final String unnesting : List.of("forEach", "forEachOrNull")) {
          assertThat(rows(patients, "a1", unnesting(unnesting)))
              .as(unnesting + " metadata=" + metadata)
              .containsExactly(first + "|Ann|0", second + "|Peter|1");
        }
        assertThat(rows(patients, "a1", REPEAT)).containsExactly(first + "|Ann", second + "|Peter");
        assertThat(rows(patients, "a1", COLUMNS)).containsExactly("[Ann, Peter]|2");
      }
    }
  }

  /** A select over the given names that unnests them, with their id, value and row index. */
  @Nonnull
  private static String unnesting(@Nonnull final String kind) {
    return "{\""
        + kind
        + "\": \"name.given\", \"column\": [{\"name\": \"id\", \"path\": \"id\"},"
        + " {\"name\": \"value\", \"path\": \"$this\"},"
        + " {\"name\": \"index\", \"path\": \"%rowIndex\"}]}";
  }

  /** A select that repeats over the given names, with their id and value. */
  private static final String REPEAT =
      "{\"repeat\": [\"name.given\"], \"column\": [{\"name\": \"id\", \"path\": \"id\"},"
          + " {\"name\": \"value\", \"path\": \"$this\"}]}";

  /** A select with a collection column over the given names, and their count. */
  private static final String COLUMNS =
      "{\"column\": [{\"name\": \"given\", \"path\": \"name.given\", \"collection\": true},"
          + " {\"name\": \"count\", \"path\": \"name.given.count()\"}]}";

  /** The patients, written directly and ingested, with the primitive metadata stored or not. */
  @Nonnull
  private List<Dataset<Row>> patients(final boolean metadata) {
    return List.of(
        store("written" + metadata, NonConformantParquetFixtures.nullPositions(spark, metadata)),
        store(
            "ingested" + metadata,
            PofDatasets.fromJson(
                spark,
                fhirEncoders.getContext(),
                "Patient",
                List.of(WITH_IDS, WITH_NULL),
                metadata)));
  }

  @Nonnull
  private Dataset<Row> store(@Nonnull final String name, @Nonnull final Dataset<Row> table) {
    return PrunedSchemaReader.write(table, tempDir.resolve(name).toString()).read();
  }

  /**
   * The rows of a view with one select over the patient with the given id, each as its values
   * joined with {@code |}, an array as a list.
   */
  @Nonnull
  private List<String> rows(
      @Nonnull final Dataset<Row> patients,
      @Nonnull final String id,
      @Nonnull final String select) {
    final FhirView view =
        gson.fromJson(
            "{\"resourceType\": \"ViewDefinition\", \"status\": \"active\", \"resource\":"
                + " \"Patient\", \"select\": ["
                + select
                + "], \"where\": [{\"path\": \"id = '"
                + id
                + "'\"}]}",
            FhirView.class);
    return new FhirViewExecutor(
            fhirEncoders.getContext(), new DatasetDataSource(Map.of("Patient", patients)))
        .buildQuery(view).collectAsList().stream()
            .map(
                row ->
                    String.join(
                        "|",
                        IntStream.range(0, row.size())
                            .mapToObj(
                                i ->
                                    row.isNullAt(i)
                                        ? "null"
                                        : row.schema().fields()[i].dataType() instanceof ArrayType
                                            ? String.valueOf(row.getList(i))
                                            : String.valueOf(row.get(i)))
                            .toList()))
            .toList();
  }
}
