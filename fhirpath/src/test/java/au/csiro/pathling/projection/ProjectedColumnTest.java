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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.errors.InvalidUserInputError;
import au.csiro.pathling.io.NonConformantParquetFixtures;
import au.csiro.pathling.io.source.DataSource;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.datasource.DatasetDataSource;
import au.csiro.pathling.test.datasource.ObjectDataSource;
import au.csiro.pathling.test.datasource.PrunedSchemaReader;
import au.csiro.pathling.views.FhirView;
import au.csiro.pathling.views.FhirViewExecutor;
import com.google.gson.Gson;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Patient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests the check of a column's declared FHIR type against the type of its path, and the values a
 * column gives for invalid values and stored decimals (US5 scenario 6, FR-017, FR-017a).
 *
 * @author John Grimes
 */
@SpringBootUnitTest
class ProjectedColumnTest {

  @Autowired SparkSession spark;

  @Autowired FhirEncoders fhirEncoders;

  @Autowired Gson gson;

  @TempDir Path tempDir;

  @Test
  void declaredTypeMismatchThrowsInvalidUserInputError() {
    // The view from #2870: meta.profile is a canonical, but the column declares string. The error
    // must be typed, so that callers such as the server can report it as a user error, and must
    // name the column, its path and both types.
    final Patient patient = new Patient();
    patient.setId("p1");
    patient.getMeta().addProfile("http://example.org/StructureDefinition/patient");
    final FhirViewExecutor executor =
        new FhirViewExecutor(
            fhirEncoders.getContext(), new ObjectDataSource(spark, fhirEncoders, List.of(patient)));
    final FhirView view =
        gson.fromJson(
            """
            {
              "resourceType": "ViewDefinition",
              "status": "active",
              "resource": "Patient",
              "select": [
                {
                  "forEachOrNull": "meta.profile",
                  "column": [ { "name": "profile", "path": "$this", "type": "string" } ]
                }
              ]
            }
            """,
            FhirView.class);

    assertThatThrownBy(() -> executor.buildQuery(view))
        .isInstanceOf(InvalidUserInputError.class)
        .hasMessage(
            "Column 'profile' with path '$this' has type canonical, but the column declares type "
                + "string");
  }

  /**
   * An invalid date has no System value, so a column over it is NULL, with no {@code sqlType}, with
   * a {@code DATE} one, and over {@code toString()}. A valid date gives the same text from the
   * column and from {@code toString()} (US5 scenario 6, FR-017).
   */
  @Test
  void anInvalidDateGivesNull() {
    for (final boolean annotated : List.of(false, true)) {
      assertThat(
              rows(
                  "Patient",
                  NonConformantParquetFixtures.invalidPatients(spark, annotated),
                  """
                  {"column": [
                    {"name": "id", "path": "id"},
                    {"name": "born", "path": "birthDate"},
                    {"name": "bornDate", "path": "birthDate",
                     "tag": [{"name": "ansi/type", "value": "DATE"}]},
                    {"name": "bornText", "path": "birthDate.toString()"}
                  ]}
                  """))
          .containsExactly("p1|null|null|null", "p2|2000-01-01|2000-01-01|2000-01-01");
    }
  }

  /**
   * An invalid time has no System value, so a column over it, or over its {@code toString()}, is
   * NULL (US5 scenario 6).
   */
  @Test
  void anInvalidTimeGivesNull() {
    for (final boolean annotated : List.of(false, true)) {
      assertThat(
              rows(
                  "Observation",
                  NonConformantParquetFixtures.invalidObservations(spark, annotated),
                  """
                  {"column": [
                    {"name": "id", "path": "id"},
                    {"name": "time", "path": "value.ofType(time)"},
                    {"name": "timeText", "path": "value.ofType(time).toString()"}
                  ]}
                  """))
          .contains("o1|null|null");
    }
  }

  /**
   * A column over a stored decimal the System decimal holds gives its stored text, so a directly
   * written {@code 1.50} gives {@code 1.50} while {@code toString()} gives {@code 1.5}. An invalid
   * decimal, and a valid one beyond {@code DECIMAL(38,8)}, are NULL with no {@code sqlType}, with a
   * numeric one, and over {@code toString()} (US5 scenarios 6 and 8, FR-017, R28, R29).
   */
  @Test
  void aStoredDecimalGivesItsStoredTextAndAnInvalidOneNull() {
    for (final boolean annotated : List.of(false, true)) {
      assertThat(
              rows(
                  "Observation",
                  NonConformantParquetFixtures.invalidObservations(spark, annotated),
                  """
                  {"column": [
                    {"name": "id", "path": "id"},
                    {"name": "value", "path": "value.ofType(Quantity).value"},
                    {"name": "valueNumber", "path": "value.ofType(Quantity).value",
                     "tag": [{"name": "ansi/type", "value": "DECIMAL(10,2)"}]},
                    {"name": "valueText", "path": "value.ofType(Quantity).value.toString()"}
                  ]}
                  """))
          .contains("o2|null|null|null", "o3|1.50|1.50|1.5", "o4|null|null|null");
    }
  }

  /**
   * A {@code collection: true} column leaves out the items with no System value: the decimals
   * {@code 1.5} and {@code abc} give {@code ["1.5"]}, and the dates {@code 2020-01-01} and {@code
   * 2020-02-30} give {@code ["2020-01-01"]} (US5 scenario 6, FR-017a).
   */
  @Test
  void aCollectionColumnLeavesOutInvalidValues() {
    for (final boolean annotated : List.of(false, true)) {
      assertThat(
              rows(
                  "Observation",
                  NonConformantParquetFixtures.invalidObservations(spark, annotated),
                  """
                  {"column": [
                    {"name": "id", "path": "id"},
                    {"name": "values", "path": "component.value.ofType(Quantity).value",
                     "collection": true}
                  ]}
                  """))
          .contains("o5|[1.5]");
    }
    assertThat(
            rows(
                "Observation",
                NonConformantParquetFixtures.dateArrays(spark, false),
                """
                {"column": [
                  {"name": "id", "path": "id"},
                  {"name": "events", "path": "effective.ofType(Timing).event", "collection": true}
                ]}
                """))
        .contains("d2|[2020-01-01]");
  }

  /**
   * A valid decimal beyond {@code DECIMAL(38,8)} has no System value, so a {@code collection: true}
   * column leaves it out, as it does an invalid one (R29).
   */
  @Test
  void aCollectionColumnLeavesOutADecimalBeyondTheSystemDecimal() {
    final Dataset<Row> observations =
        spark
            .read()
            .schema(
                StructType.fromDDL(
                    "resourceType STRING, id STRING,"
                        + " component ARRAY<STRUCT<valueQuantity: STRUCT<value: STRING>>>"))
            .json(
                spark.createDataset(
                    List.of(
                        "{\"resourceType\": \"Observation\", \"id\": \"o1\", \"component\":"
                            + " [{\"valueQuantity\": {\"value\": \"1.5\"}}, {\"valueQuantity\":"
                            + " {\"value\": \"123456789012345678901234567890123.5\"}}]}"),
                    Encoders.STRING()));
    assertThat(
            rows(
                "Observation",
                observations,
                """
                {"column": [
                  {"name": "id", "path": "id"},
                  {"name": "values", "path": "component.value.ofType(Quantity).value",
                   "collection": true}
                ]}
                """))
        .containsExactly("o1|[1.5]");
  }

  /**
   * Stored decimals combined with a computed one leave out the items with no System value: the
   * decimals {@code 1.5} and {@code abc} with {@code 2.0} give {@code [1.5, 2]}, and a decimal
   * beyond {@code DECIMAL(38,8)} with {@code 2.0} gives {@code [2]} (FR-017a, R29).
   */
  @Test
  void aStoredDecimalArrayCombinedWithALiteralLeavesOutInvalidValues() {
    for (final boolean annotated : List.of(false, true)) {
      assertThat(
              rows(
                  "Observation",
                  NonConformantParquetFixtures.invalidObservations(spark, annotated),
                  """
                  {"column": [
                    {"name": "id", "path": "id"},
                    {"name": "union", "path": "component.value.ofType(Quantity).value | 2.0",
                     "collection": true},
                    {"name": "combined",
                     "path": "component.value.ofType(Quantity).value.combine(2.0)",
                     "collection": true},
                    {"name": "beyond", "path": "value.ofType(Quantity).value | 2.0",
                     "collection": true}
                  ]}
                  """))
          .contains("o4|[2]|[2]|[2]", "o5|[1.5, 2]|[1.5, 2]|[2]");
    }
  }

  /**
   * A stored decimal with more than eight fractional digits is output as its stored text by a
   * column, while {@code toString()} renders the engine's System.Decimal number, which holds eight
   * (FR-015.1, FR-017, R25, R28). This holds singular and in a {@code collection: true} column.
   */
  @Test
  void toStringOfAStoredDecimalRendersTheSystemNumberWhileTheColumnKeepsItsText() {
    final Dataset<Row> observations =
        spark
            .read()
            .schema(
                StructType.fromDDL(
                    "resourceType STRING, id STRING, valueQuantity STRUCT<value: STRING>,"
                        + " component ARRAY<STRUCT<valueQuantity: STRUCT<value: STRING>>>"))
            .json(
                spark.createDataset(
                    List.of(
                        "{\"resourceType\": \"Observation\", \"id\": \"o1\", \"valueQuantity\":"
                            + " {\"value\": \"1.000000001\"}, \"component\": [{\"valueQuantity\":"
                            + " {\"value\": \"1.000000001\"}}, {\"valueQuantity\": {\"value\":"
                            + " \"0.123456789\"}}]}",
                        "{\"resourceType\": \"Observation\", \"id\": \"o2\", \"valueQuantity\":"
                            + " {\"value\": \"0.123456789\"}}"),
                    Encoders.STRING()));
    assertThat(
            rows(
                "Observation",
                observations,
                """
                {"column": [
                  {"name": "id", "path": "id"},
                  {"name": "value", "path": "value.ofType(Quantity).value"},
                  {"name": "valueText", "path": "value.ofType(Quantity).value.toString()"},
                  {"name": "values", "path": "component.value.ofType(Quantity).value",
                   "collection": true},
                  {"name": "valuesText",
                   "path": "component.value.ofType(Quantity).value.select($this.toString())",
                   "collection": true}
                ]}
                """))
        .containsExactly(
            "o1|1.000000001|1|[1.000000001, 0.123456789]|[1, 0.12345679]",
            "o2|0.123456789|0.12345679|[]|[]");
  }

  /**
   * A stored decimal is still stored after {@code select($this)} and {@code repeat()}, so a column
   * over it outputs its stored text, {@code 1.50}, singular and in a {@code collection: true}
   * column, where a computed one outputs its number (FR-017, R28).
   */
  @Test
  void aStoredDecimalKeepsItsTextThroughSelectAndRepeat() {
    final Dataset<Row> observations =
        spark
            .read()
            .schema(
                StructType.fromDDL(
                    "resourceType STRING, id STRING, valueQuantity STRUCT<value: STRING>,"
                        + " component ARRAY<STRUCT<valueQuantity: STRUCT<value: STRING>>>"))
            .json(
                spark.createDataset(
                    List.of(
                        "{\"resourceType\": \"Observation\", \"id\": \"o1\", \"valueQuantity\":"
                            + " {\"value\": \"1.50\"}, \"component\": [{\"valueQuantity\":"
                            + " {\"value\": \"1.50\"}}, {\"valueQuantity\": {\"value\":"
                            + " \"2.0\"}}]}"),
                    Encoders.STRING()));
    assertThat(
            rows(
                "Observation",
                observations,
                """
                {"column": [
                  {"name": "id", "path": "id"},
                  {"name": "selected", "path": "value.ofType(Quantity).value.select($this)"},
                  {"name": "repeated", "path": "value.ofType(Quantity).value.repeat($this)"},
                  {"name": "computed", "path": "value.ofType(Quantity).value.select($this + 0)"},
                  {"name": "selectedAll",
                   "path": "component.value.ofType(Quantity).value.select($this)",
                   "collection": true},
                  {"name": "repeatedAll",
                   "path": "component.value.ofType(Quantity).value.repeat($this)",
                   "collection": true}
                ]}
                """))
        .containsExactly("o1|1.50|1.50|1.5|[1.50, 2.0]|[1.50, 2.0]");
  }

  /**
   * A null position of a repeating primitive under a repeating parent, read without primitive
   * metadata, is no item, so it is neither counted nor output, whether the primitive is a dateTime,
   * a time or a code (FR-013, FR-017a).
   */
  @Test
  void aNullPositionUnderARepeatingParentIsNoItemForAnyPrimitive() {
    final Dataset<Row> requests =
        spark
            .read()
            .schema(
                StructType.fromDDL(
                    "resourceType STRING, id STRING, dosageInstruction ARRAY<STRUCT<timing:"
                        + " STRUCT<event: ARRAY<STRING>, repeat: STRUCT<timeOfDay: ARRAY<STRING>,"
                        + " when: ARRAY<STRING>>>>>"))
            .json(
                spark.createDataset(
                    List.of(
                        "{\"resourceType\": \"MedicationRequest\", \"id\": \"m1\","
                            + " \"dosageInstruction\": [{\"timing\": {\"event\": [null,"
                            + " \"2020-01-01\"], \"repeat\": {\"timeOfDay\": [null, \"10:00:00\"],"
                            + " \"when\": [null, \"MORN\"]}}}]}"),
                    Encoders.STRING()));
    assertThat(
            rows(
                "MedicationRequest",
                requests,
                """
                {"column": [
                  {"name": "id", "path": "id"},
                  {"name": "events", "path": "dosageInstruction.timing.event",
                   "collection": true},
                  {"name": "eventCount", "path": "dosageInstruction.timing.event.count()"},
                  {"name": "times", "path": "dosageInstruction.timing.repeat.timeOfDay",
                   "collection": true},
                  {"name": "timeCount",
                   "path": "dosageInstruction.timing.repeat.timeOfDay.count()"},
                  {"name": "whens", "path": "dosageInstruction.timing.repeat.when",
                   "collection": true},
                  {"name": "whenCount", "path": "dosageInstruction.timing.repeat.when.count()"}
                ]}
                """))
        .containsExactly("m1|[2020-01-01]|1|[10:00:00]|1|[MORN]|1");
  }

  /**
   * The rows of a view with one select over a stored table, each as its values joined with {@code
   * |}, an array as a list.
   */
  @Nonnull
  private List<String> rows(
      @Nonnull final String resourceType,
      @Nonnull final Dataset<Row> table,
      @Nonnull final String select) {
    final Dataset<Row> stored =
        PrunedSchemaReader.write(table, tempDir.resolve(resourceType + table.hashCode()).toString())
            .read();
    final DataSource source = new DatasetDataSource(Map.of(resourceType, stored));
    final FhirView view =
        gson.fromJson(
            "{\"resourceType\": \"ViewDefinition\", \"status\": \"active\", \"resource\": \""
                + resourceType
                + "\", \"select\": ["
                + select
                + "]}",
            FhirView.class);
    return new FhirViewExecutor(fhirEncoders.getContext(), source)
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
            .sorted()
            .toList();
  }
}
