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

package au.csiro.pathling.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import au.csiro.pathling.definition.fhir.FhirDefinitionContext;
import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluatorBuilder;
import au.csiro.pathling.fhirpath.parser.Parser;
import au.csiro.pathling.io.FhirReader;
import au.csiro.pathling.io.NonConformantParquetFixtures;
import au.csiro.pathling.schema.SchemaConfiguration;
import au.csiro.pathling.search.SearchColumnBuilder;
import au.csiro.pathling.test.datasource.DatasetDataSource;
import au.csiro.pathling.test.datasource.PrunedSchemaReader;
import au.csiro.pathling.test.layout.PofDatasets;
import au.csiro.pathling.views.FhirView;
import au.csiro.pathling.views.FhirViewExecutor;
import com.google.gson.Gson;
import jakarta.annotation.Nonnull;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Queries over stored data holding invalid values (US5): an invalid value of a parsed-text type is
 * an element, and is empty wherever it is converted to its System type. Each table is written
 * directly, by the shared non-conformant fixtures, and every expression over invalid values is
 * evaluated over the table with Pathling's annotations and without them, which give the same
 * answers (SC-004).
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class NonConformantQueryTest {

  private static final Parser PARSER = new Parser();

  /** The times of each observation's components. */
  private static final String REPEATING_TIMES = "component.value.ofType(time)";

  @Autowired SparkSession spark;

  @Autowired FhirEncoders fhirEncoders;

  @Autowired Gson gson;

  @TempDir static Path tempDir;

  /** The invalid patients, without annotations and with them. */
  private List<Dataset<Row>> patients;

  /** The invalid observations, without annotations and with them. */
  private List<Dataset<Row>> observations;

  /** The patients whose valid dates carry annotations that are null or disagree with them. */
  private Dataset<Row> annotationsAtOdds;

  /**
   * The patients with null positions, written directly and ingested, by whether their primitive
   * metadata is stored. The ingested ones lack {@code a3} and {@code a4}.
   */
  private Map<Boolean, List<Dataset<Row>>> nullPositions;

  /** The repeating dates, without their metadata groups and with them. */
  private Map<Boolean, Dataset<Row>> dateArrays;

  /**
   * Observations with repeating times: {@code 23:59:59} and the leap second {@code 23:59:60}
   * ({@code r1}), and {@code abc} and {@code 10:00:00} ({@code r2}).
   */
  private Dataset<Row> repeatingTimes;

  @BeforeAll
  void setUp() {
    patients = variants("patients", NonConformantParquetFixtures::invalidPatients);
    observations = variants("observations", NonConformantParquetFixtures::invalidObservations);
    annotationsAtOdds = store("atOdds", NonConformantParquetFixtures.annotationsAtOdds(spark));
    dateArrays =
        Map.of(
            false, store("dates", NonConformantParquetFixtures.dateArrays(spark, false)),
            true, store("datesWithMetadata", NonConformantParquetFixtures.dateArrays(spark, true)));
    nullPositions =
        Map.of(
            false,
            List.of(
                store("nullPositions", NonConformantParquetFixtures.nullPositions(spark, false)),
                store("nullPositionsIngested", ingestedNullPositions(false))),
            true,
            List.of(
                store(
                    "nullPositionsWithMetadata",
                    NonConformantParquetFixtures.nullPositions(spark, true)),
                store("nullPositionsIngestedWithMetadata", ingestedNullPositions(true))));
    repeatingTimes =
        table(
            "repeatingTimes",
            "component ARRAY<STRUCT<valueTime: STRING>>",
            "{\"resourceType\": \"Observation\", \"id\": \"r1\", \"component\":"
                + " [{\"valueTime\": \"23:59:59\"}, {\"valueTime\": \"23:59:60\"}]}",
            "{\"resourceType\": \"Observation\", \"id\": \"r2\", \"component\":"
                + " [{\"valueTime\": \"abc\"}, {\"valueTime\": \"10:00:00\"}]}");
  }

  /**
   * FR-009, SC-003: a fixed set of expressions, a search and a view succeed over every stored table
   * of the corpus: the tables written directly, with and without annotations and metadata, and the
   * corpus files as ingest stores them, with primitive metadata stored and not stored.
   */
  @Test
  @SuppressWarnings("unchecked")
  void queriesSucceedOverEveryStoredCorpusTable() {
    final List<Object[]> tables = new ArrayList<>();
    for (final boolean option : List.of(false, true)) {
      tables.add(
          new Object[] {
            "invalidPatients",
            "Patient",
            NonConformantParquetFixtures.invalidPatients(spark, option)
          });
      tables.add(
          new Object[] {
            "invalidObservations",
            "Observation",
            NonConformantParquetFixtures.invalidObservations(spark, option)
          });
      tables.add(
          new Object[] {
            "nullPositions", "Patient", NonConformantParquetFixtures.nullPositions(spark, option)
          });
      tables.add(
          new Object[] {
            "dateArrays", "Observation", NonConformantParquetFixtures.dateArrays(spark, option)
          });
      for (final String[] file : INGESTED) {
        tables.add(new Object[] {file[0], file[1], ingested(file[0], file[1], option)});
      }
    }
    tables.add(
        new Object[] {
          "annotationsAtOdds", "Patient", NonConformantParquetFixtures.annotationsAtOdds(spark)
        });

    final List<String> failures = new ArrayList<>();
    for (int i = 0; i < tables.size(); i++) {
      final String name = (String) tables.get(i)[0];
      final String resourceType = (String) tables.get(i)[1];
      final Dataset<Row> stored = store("corpus" + i, (Dataset<Row>) tables.get(i)[2]);
      final ResourceType type = ResourceType.fromCode(resourceType);
      for (final String expression : CORPUS_EXPRESSIONS.get(resourceType)) {
        attempt(failures, name + ": " + expression, () -> rows(stored, type, expression));
      }
      attempt(
          failures,
          name + ": search",
          () ->
              stored
                  .filter(
                      SearchColumnBuilder.withDefaultRegistry(fhirEncoders.getContext())
                          .fromQueryString(type, CORPUS_SEARCHES.get(resourceType)))
                  .collectAsList());
      attempt(
          failures,
          name + ": view",
          () ->
              new FhirViewExecutor(
                      fhirEncoders.getContext(),
                      new DatasetDataSource(Map.of(resourceType, stored)))
                  .buildQuery(gson.fromJson(CORPUS_VIEWS.get(resourceType), FhirView.class))
                  .collectAsList());
    }

    assertThat(failures).isEmpty();
  }

  /**
   * US4 scenarios 1 to 4 and 6, FR-013: a null position is dropped at every level, primitive or
   * complex, and a null value is an item exactly where stored metadata backs it with an id or
   * extensions, over data written directly and ingested, with the metadata stored and not.
   */
  @Test
  void nullPositionsAreDroppedUnlessMetadataBacksThem() {
    final String given = "name.given";
    // Scenario 1: a null position of a primitive array is dropped, whatever the metadata.
    assertNullPositions(given + ".count()", "a1=2", "a1=2");
    assertNullPositions(given + "[1]", "a1=Peter", "a1=Peter");
    assertNullPositions(given + "[2].exists()", "a1=false", "a1=false");
    // Scenarios 3 and 4: a null value backed by an extension is an item only with the metadata.
    assertNullPositions(given + ".count()", "a2=2", "a2=1");
    assertNullPositions(given + "[1]", "a2=Bob", "a2=null");
    assertNullPositions(given + "[0]", "a2=null", "a2=Bob");
    assertNullPositions(given + "[0].exists()", "a2=true", "a2=true");
    assertNullPositions(given + "[0].extension.count()", "a2=1", "a2=0");
    assertNullPositions(given + "[0] = 'x'", "a2=null", "a2=false");
    // Scenario 2: a complex null position is dropped at the top level and under a singular and a
    // repeating parent, and so is a primitive null position under a singular parent.
    assertNullPositions("name.count()", "a5=1", "a5=1");
    assertNullPositions("maritalStatus.coding.count()", "a5=1", "a5=1");
    assertNullPositions("contact.telecom.count()", "a5=1", "a5=1");
    assertNullPositions("meta.profile.count()", "a5=1", "a5=1");
    // An extension with a null item, and a choice over a repeating parent where one parent holds
    // none of the selected types.
    assertNullPositions("extension.count()", "a6=1", "a6=1");
    assertNullPositions("extension.value.ofType(System.String).count()", "a7=1", "a7=1");
    // Scenario 6: invalid items are items.
    for (final Dataset<Row> dates : dateArrays.values()) {
      assertThat(rows(dates, ResourceType.OBSERVATION, events("count()"))).contains("d2=2");
    }
  }

  /**
   * FR-013: an empty metadata group backs nothing, so a null value beside it is dropped, as it is
   * with no metadata.
   */
  @Test
  void anEmptyMetadataGroupBacksNothing() {
    // Only the table written directly holds an empty extension array.
    final Dataset<Row> written = nullPositions.get(true).get(0);
    assertThat(rows(written, ResourceType.PATIENT, "name.given.count()")).contains("a4=1");
    assertThat(rows(written, ResourceType.PATIENT, "name.given[0]")).contains("a4=Bob");
  }

  /**
   * FR-013: an extension backs a null value wherever it stands in the extension array, a null
   * extension before it included.
   */
  @Test
  void anExtensionAfterANullExtensionBacksANullValue() {
    final String extensions = "[null,{\"url\":\"http://example.org/note\",\"valueString\":\"x\"}]";
    for (final boolean metadata : List.of(true, false)) {
      final Dataset<Row> backedPatients =
          PofDatasets.fromJson(
              spark,
              fhirEncoders.getContext(),
              "Patient",
              List.of(
                  "{\"resourceType\":\"Patient\",\"id\":\"a8\",\"_birthDate\":{\"extension\":"
                      + extensions
                      + "},\"name\":[{\"given\":[null,\"Bob\"],\"_given\":[{\"extension\":"
                      + extensions
                      + "},null]}]}"),
              metadata);
      assertThat(rows(backedPatients, ResourceType.PATIENT, "name.given.count()"))
          .isEqualTo(metadata ? "a8=2" : "a8=1");
      assertThat(rows(backedPatients, ResourceType.PATIENT, "birthDate.exists()"))
          .isEqualTo("a8=" + metadata);
    }
  }

  /** FR-013: a null position of a repeating primitive at the top level of a resource is no item. */
  @Test
  void aNullPositionOfATopLevelPrimitiveIsDropped() {
    for (final boolean metadata : List.of(true, false)) {
      final Dataset<Row> questionnaires =
          PofDatasets.fromJson(
              spark,
              fhirEncoders.getContext(),
              "Questionnaire",
              List.of(
                  "{\"resourceType\":\"Questionnaire\",\"id\":\"q1\",\"status\":\"draft\","
                      + "\"subjectType\":[\"Patient\",null,\"Group\"]}"),
              metadata);
      assertThat(rows(questionnaires, ResourceType.QUESTIONNAIRE, "subjectType.count()"))
          .as("metadata=" + metadata)
          .isEqualTo("q1=2");
    }
  }

  /** FR-013: a null item in the extensions of an element is no item. */
  @Test
  void aNullExtensionOfAnElementIsDropped() {
    for (final boolean metadata : List.of(true, false)) {
      final Dataset<Row> withNullExtension =
          PofDatasets.fromJson(
              spark,
              fhirEncoders.getContext(),
              "Patient",
              List.of(
                  "{\"resourceType\":\"Patient\",\"id\":\"a9\",\"name\":[{\"family\":\"A\","
                      + "\"extension\":[{\"url\":\"u\",\"valueString\":\"s\"},null]}]}"),
              metadata);
      assertThat(rows(withNullExtension, ResourceType.PATIENT, "name.extension.count()"))
          .as("metadata=" + metadata)
          .isEqualTo("a9=1");
    }
  }

  /**
   * #3087: a stored quantity whose value is invalid compares as empty, so it is never a duplicate,
   * even of a quantity stored with the same fields.
   */
  @Test
  void aQuantityWithAnInvalidValueIsNeverADuplicate() {
    final String quantity =
        "{\"value\": \"%s\", \"system\": \"http://unitsofmeasure.org\", \"code\": \"g\"}";
    final Dataset<Row> quantityObservations =
        table(
            "invalidQuantities",
            "component ARRAY<STRUCT<valueQuantity: STRUCT<value: STRING, system: STRING, code:"
                + " STRING>>>",
            "{\"resourceType\": \"Observation\", \"id\": \"q1\", \"component\":"
                + " [{\"valueQuantity\": "
                + quantity.formatted("abc")
                + "}, {\"valueQuantity\": "
                + quantity.formatted("abc")
                + "}, {\"valueQuantity\": "
                + quantity.formatted("xyz")
                + "}]}");
    final String quantities = "component.value.ofType(Quantity)";
    assertThat(
            rows(
                quantityObservations, ResourceType.OBSERVATION, quantities + ".distinct().count()"))
        .isEqualTo("q1=3");
    assertThat(rows(quantityObservations, ResourceType.OBSERVATION, quantities + ".isDistinct()"))
        .isEqualTo("q1=true");
  }

  /** US5 scenario 1: an invalid date exists, is counted, and is a date. */
  @Test
  void anInvalidDateIsAnElement() {
    assertPatients("birthDate.exists()", "p1=true p2=true");
    assertPatients("birthDate.count()", "p1=1 p2=1");
    assertPatients("birthDate.is(date)", "p1=true p2=true");
  }

  /**
   * US5 scenario 2: an invalid date is empty wherever it is converted, and the query succeeds,
   * including every conversion from it to another type.
   */
  @Test
  void anInvalidDateIsEmptyOnConversion() {
    assertPatients("birthDate > @2000-01-01", "p1=null p2=false");
    assertPatients("birthDate = birthDate", "p1=null p2=true");
    assertPatients("birthDate.toString()", "p1=null p2=2000-01-01");
    assertPatients("birthDate.toDate()", "p1=null p2=2000-01-01");
    assertPatients("birthDate.convertsToDate()", "p1=false p2=true");
    assertPatients("birthDate.toDateTime()", "p1=null p2=2000-01-01");
    assertPatients("birthDate.convertsToDateTime()", "p1=false p2=true");
    assertPatients("birthDate.convertsToString()", "p1=false p2=true");
  }

  /** An invalid dateTime and instant are elements, empty wherever they are converted. */
  @Test
  void anInvalidDateTimeOrInstantIsEmptyOnConversion() {
    assertObservations("effective.ofType(dateTime).exists()", "o1=true");
    assertObservations("effective.ofType(dateTime) > @2000", "o1=null");
    assertObservations("effective.ofType(dateTime).toString()", "o1=null");
    assertObservations("effective.ofType(dateTime).toDate()", "o1=null");
    assertObservations("effective.ofType(dateTime).convertsToDate()", "o1=false");
    assertObservations("issued.exists()", "o1=true");
    assertObservations("issued > @2000-01-01T00:00:00Z", "o1=null");
    assertObservations("issued.toString()", "o1=null");
  }

  /** US5 scenario 3: an invalid decimal exists, and comparison and arithmetic over it are empty. */
  @Test
  void anInvalidDecimalIsAnElementThatIsEmptyOnConversion() {
    assertObservations("value.ofType(Quantity).value.exists()", "o2=true");
    assertObservations("value.ofType(Quantity).value.count()", "o2=1");
    assertObservations("value.ofType(Quantity).value > 1", "o2=null");
    assertObservations("value.ofType(Quantity).value = value.ofType(Quantity).value", "o2=null");
    assertObservations("value.ofType(Quantity).value + 1", "o2=null");
    assertObservations("value.ofType(Quantity).value.toString()", "o2=null");
    assertObservations("value.ofType(Quantity).value.toDecimal()", "o2=null");
    assertObservations("value.ofType(Quantity).value.convertsToDecimal()", "o2=false");
    assertObservations("value.ofType(Quantity).value.toInteger()", "o2=null");
    assertObservations("value.ofType(Quantity).value.convertsToInteger()", "o2=false");
    assertObservations("value.ofType(Quantity).value.toQuantity().exists()", "o2=false");
    assertObservations("value.ofType(Quantity).value.convertsToQuantity()", "o2=false");
    assertObservations("value.ofType(Quantity).value.toBoolean()", "o2=null");
    assertObservations("value.ofType(Quantity).value.convertsToBoolean()", "o2=false");
    assertObservations("value.ofType(Quantity).value.convertsToString()", "o2=false");
  }

  /** US5 scenario 4: an invalid time is empty when compared, and wherever it is converted. */
  @Test
  void anInvalidTimeIsEmptyOnConversion() {
    assertObservations("value.ofType(time).exists()", "o1=true");
    assertObservations("value.ofType(time) > @T10:00", "o1=null");
    assertObservations("value.ofType(time).toString()", "o1=null");
    assertObservations("value.ofType(time).toTime()", "o1=null");
    assertObservations("value.ofType(time).convertsToTime()", "o1=false");
  }

  /**
   * US5 scenario 8: a valid stored decimal's string is the representation of its number, so a
   * stored {@code 1.50} gives {@code 1.5}, as a computed one does.
   */
  @Test
  void aValidStoredDecimalConvertsToTheStringOfItsNumber() {
    assertObservations("value.ofType(Quantity).value.toString()", "o3=1.5");
    assertObservations("(value.ofType(Quantity).value + 0).toString()", "o3=1.5");
  }

  /**
   * An invalid decimal, or a quantity whose value is invalid, combined with a computed one is
   * converted to its System value, which it does not have, so it is left out of the result whether
   * it is singular or repeats.
   */
  @Test
  void anInvalidValueCombinedWithAComputedOneIsLeftOut() {
    assertObservations("(value.ofType(Quantity).value | 2.0).count()", "o2=1");
    assertObservations("value.ofType(Quantity).value.combine(2.0).count()", "o2=1");
    assertObservations("(value.ofType(Quantity) | 1 'g').count()", "o2=1");
    assertObservations("(component.value.ofType(Quantity).value | 2.0).count()", "o5=2");
    assertObservations("(2.0 | component.value.ofType(Quantity).value).count()", "o5=2");
    assertObservations("component.value.ofType(Quantity).value.combine(2.0).count()", "o5=2");
    assertObservations("(component.value.ofType(Quantity) | 1 'g').count()", "o5=2");
  }

  /**
   * An invalid date, dateTime, instant or time combined with a computed one has no System value, so
   * it is left out of the result whether it is singular or repeats, as an invalid decimal is.
   */
  @Test
  void anInvalidDateOrTimeCombinedWithAComputedOneIsLeftOut() {
    assertPatients("(birthDate | @2020-01-01).count()", "p1=1 p2=2");
    assertPatients("birthDate.combine(@2020-01-01).count()", "p1=1 p2=2");
    assertObservations("(effective.ofType(dateTime) | @2020-01-01T10:00:00Z).count()", "o1=1");
    assertObservations("(issued | @2020-01-01T10:00:00Z).count()", "o1=1");
    assertObservations("(value.ofType(time) | @T11:00:00).count()", "o1=1");
    // Only 2020-01-01 of each table's events is valid, and the items with no value that metadata
    // backs have no System value either.
    for (final Dataset<Row> dates : dateArrays.values()) {
      assertThat(
              rows(
                  dates,
                  ResourceType.OBSERVATION,
                  "(effective.ofType(Timing).event | @2021-01-01).count()"))
          .isEqualTo("d1=2 d2=2 d3=2");
      assertThat(rows(dates, ResourceType.OBSERVATION, events("combine(@2021-01-01).count()")))
          .isEqualTo("d1=2 d2=2 d3=2");
    }
    assertThat(
            rows(
                repeatingTimes,
                ResourceType.OBSERVATION,
                "(" + REPEATING_TIMES + " | @T11:00:00).count()"))
        .isEqualTo("r1=2 r2=2");
    assertThat(
            rows(
                repeatingTimes,
                ResourceType.OBSERVATION,
                REPEATING_TIMES + ".combine(@T11:00:00).count()"))
        .isEqualTo("r1=3 r2=2");
  }

  /**
   * An invalid decimal is an element, so it counts towards the cardinality of its collection before
   * the collection is converted to System values: a repeating decimal of {@code abc} and {@code
   * 1.5} is two items to every operation that needs one, and is not equal to {@code 1.5}.
   */
  @Test
  void anInvalidValueCountsTowardsTheCardinalityBeforeConversion() {
    final String values = "component.value.ofType(Quantity).value";
    assertObservations(values + " = 1.5", "o5=false");
    for (final String operation :
        List.of(".toString()", ".toDecimal()", ".toInteger()", " + 1", " > 1")) {
      for (final Dataset<Row> data : observations) {
        assertThatThrownBy(() -> rows(data, ResourceType.OBSERVATION, values + operation))
            .as(values + operation)
            .satisfies(
                error ->
                    assertThat(error.getMessage()).containsAnyOf("single element", "singular"));
      }
    }
  }

  /**
   * A quantity with a comparator records a bound, which has no System form, so where it is combined
   * with a computed quantity it is left out, whether it is singular or repeats. It is still an
   * element while it is stored, and counts towards the cardinality of its collection.
   */
  @Test
  void aQuantityWithAComparatorCombinedWithAComputedOneIsLeftOut() {
    for (final boolean annotated : List.of(false, true)) {
      final String quantity =
          "STRUCT<value: STRING,"
              + (annotated ? " _value: STRUCT<__numeric: DECIMAL(38,8)>," : "")
              + " comparator: STRING, unit: STRING, system: STRING, code: STRING"
              + (annotated
                  ? ", __canonical_code: STRING, __canonical_value_exact: STRUCT<value:"
                      + " DECIMAL(38,0), scale: INT>"
                  : "")
              + ">";
      final String bound =
          "{\"value\": \"5\", \"_value\": {\"__numeric\": 5}, \"comparator\": \"<\", \"unit\":"
              + " \"mg\", \"system\": \"http://unitsofmeasure.org\", \"code\": \"mg\","
              + " \"__canonical_code\": \"g\", \"__canonical_value_exact\": {\"value\": 5,"
              + " \"scale\": 3}}";
      final Dataset<Row> bounds =
          table(
              "bounds" + annotated,
              "valueQuantity "
                  + quantity
                  + ", component ARRAY<STRUCT<valueQuantity: "
                  + quantity
                  + ">>",
              "{\"resourceType\": \"Observation\", \"id\": \"b1\", \"valueQuantity\": "
                  + bound
                  + ", \"component\": [{\"valueQuantity\": {\"value\": \"1.5\", \"_value\":"
                  + " {\"__numeric\": 1.5}, \"unit\": \"g\", \"system\":"
                  + " \"http://unitsofmeasure.org\", \"code\": \"g\", \"__canonical_code\": \"g\","
                  + " \"__canonical_value_exact\": {\"value\": 15, \"scale\": 1}}},"
                  + " {\"valueQuantity\": "
                  + bound
                  + "}]}");
      final String variant = "annotated=" + annotated;
      assertThat(rows(bounds, ResourceType.OBSERVATION, "value.ofType(Quantity).count()"))
          .as(variant)
          .isEqualTo("b1=1");
      assertThat(rows(bounds, ResourceType.OBSERVATION, "component.value.ofType(Quantity).count()"))
          .as(variant)
          .isEqualTo("b1=2");
      assertThat(rows(bounds, ResourceType.OBSERVATION, "(value.ofType(Quantity) | 1 'g').count()"))
          .as(variant)
          .isEqualTo("b1=1");
      assertThat(
              rows(
                  bounds,
                  ResourceType.OBSERVATION,
                  "(component.value.ofType(Quantity) | 1 'g').count()"))
          .as(variant)
          .isEqualTo("b1=2");
      // Converted on its own, the bound still counts towards the cardinality of the repeating
      // quantities, so they are two items to a conversion that needs one.
      assertThatThrownBy(
              () ->
                  rows(
                      bounds,
                      ResourceType.OBSERVATION,
                      "component.value.ofType(Quantity).toQuantity().exists()"))
          .as(variant)
          .satisfies(
              error -> assertThat(error.getMessage()).containsAnyOf("single element", "singular"));
    }
  }

  /**
   * R29: a valid decimal beyond {@code DECIMAL(38,8)} exists and is counted, and is empty wherever
   * it is converted.
   */
  @Test
  void aDecimalBeyondTheSystemDecimalIsAnElementThatIsEmptyOnConversion() {
    assertObservations("value.ofType(Quantity).value.exists()", "o4=true");
    assertObservations("value.ofType(Quantity).value.count()", "o4=1");
    assertObservations("value.ofType(Quantity).value > 1", "o4=null");
    assertObservations("value.ofType(Quantity).value.toString()", "o4=null");
    assertObservations("value.ofType(Quantity).value.convertsToDecimal()", "o4=false");
  }

  /**
   * FR-016: a stored annotation is trusted as given, so one that is null beside a valid date gives
   * the empty answer it implies, and one that disagrees with it gives the answer of its range.
   */
  @Test
  void aStoredAnnotationIsTrustedAsGiven() {
    assertThat(rows(annotationsAtOdds, ResourceType.PATIENT, "birthDate.exists()"))
        .isEqualTo("n1=true n2=true");
    assertThat(rows(annotationsAtOdds, ResourceType.PATIENT, "birthDate > @1980-01-01"))
        .isEqualTo("n1=null n2=true");
    assertThat(rows(annotationsAtOdds, ResourceType.PATIENT, "birthDate < @1995-01-01"))
        .isEqualTo("n1=null n2=true");
  }

  /**
   * FR-015.3: deduplication is by equality, so an item that compares as empty, an invalid value or
   * a null value backed by metadata, is never a duplicate, not even of an identical one. Without
   * the metadata the nulls are dropped.
   */
  @Test
  void deduplicationIsByEqualitySoAnInvalidValueIsNeverADuplicate() {
    assertThat(rows(dateArrays.get(true), ResourceType.OBSERVATION, events("distinct().count()")))
        .startsWith("d1=6 ");
    assertThat(rows(dateArrays.get(false), ResourceType.OBSERVATION, events("distinct().count()")))
        .startsWith("d1=4 ");
    for (final Dataset<Row> dates : dateArrays.values()) {
      assertThat(rows(dates, ResourceType.OBSERVATION, events("isDistinct()")))
          .isEqualTo("d1=true d2=true d3=true");
      assertThat(rows(dates, ResourceType.OBSERVATION, events("distinct().count()")))
          .endsWith(" d2=2 d3=3");
    }
    assertThat(
            rows(
                dateArrays.get(true),
                ResourceType.OBSERVATION,
                "(effective.ofType(Timing).event | effective.ofType(Timing).event).count()"))
        .isEqualTo("d1=11 d2=3 d3=5");
    assertObservations("component.value.ofType(Quantity).value.distinct().count()", "o5=2");
    assertObservations("component.value.ofType(Quantity).value.isDistinct()", "o5=true");
    assertObservations(
        "(component.value.ofType(Quantity).value | component.value.ofType(Quantity).value).count()",
        "o5=3");
    final Dataset<Row> times =
        table(
            "times",
            "component ARRAY<STRUCT<valueTime: STRING>>",
            "{\"resourceType\": \"Observation\", \"id\": \"t1\", \"component\":"
                + " [{\"valueTime\": \"25:61:00\"}, {\"valueTime\": \"abc\"},"
                + " {\"valueTime\": \"abc\"}, {\"valueTime\": \"10:00:00\"}]}");
    assertThat(
            rows(
                times, ResourceType.OBSERVATION, "component.value.ofType(time).distinct().count()"))
        .isEqualTo("t1=4");
    assertThat(rows(times, ResourceType.OBSERVATION, "component.value.ofType(time).isDistinct()"))
        .isEqualTo("t1=true");
    assertThat(
            rows(
                times,
                ResourceType.OBSERVATION,
                "(component.value.ofType(time) | component.value.ofType(time)).count()"))
        .isEqualTo("t1=7");
  }

  /**
   * FR-015.3: invalid decimals are never duplicates, whatever their texts, in an array and where a
   * singular one is combined with another, with annotations and without them.
   */
  @Test
  void anInvalidDecimalIsNeverADuplicate() {
    for (final boolean annotated : List.of(false, true)) {
      final String value =
          annotated
              ? "STRUCT<value: STRING, _value: STRUCT<__numeric: DECIMAL(38,8)>>"
              : "STRUCT<value: STRING>";
      final Dataset<Row> decimals =
          table(
              "decimalTexts" + annotated,
              "valueQuantity " + value + ", component ARRAY<STRUCT<valueQuantity: " + value + ">>",
              "{\"resourceType\": \"Observation\", \"id\": \"x1\", \"valueQuantity\": {\"value\":"
                  + " \"abc\"}, \"component\": [{\"valueQuantity\": {\"value\": \"abc\"}},"
                  + " {\"valueQuantity\": {\"value\": \"abc\"}}, {\"valueQuantity\": {\"value\":"
                  + " \"xyz\"}}, {\"valueQuantity\": {\"value\": \"1.5\", \"_value\":"
                  + " {\"__numeric\": 1.5}}}]}",
              "{\"resourceType\": \"Observation\", \"id\": \"x2\", \"component\":"
                  + " [{\"valueQuantity\": {\"value\": \"abc\"}}, {\"valueQuantity\":"
                  + " {\"value\": \"abc\"}}]}");
      final String components = "component.value.ofType(Quantity).value";
      final String variant = "annotated=" + annotated;
      assertThat(rows(decimals, ResourceType.OBSERVATION, components + ".distinct().count()"))
          .as(variant)
          .isEqualTo("x1=4 x2=2");
      assertThat(rows(decimals, ResourceType.OBSERVATION, components + ".isDistinct()"))
          .as(variant)
          .isEqualTo("x1=true x2=true");
      assertThat(
              rows(
                  decimals,
                  ResourceType.OBSERVATION,
                  "(" + components + " | " + components + ").count()"))
          .as(variant)
          .isEqualTo("x1=7 x2=4");
      assertThat(
              rows(
                  decimals,
                  ResourceType.OBSERVATION,
                  "(value.ofType(Quantity).value |"
                      + " component[2].value.ofType(Quantity).value).count()"))
          .as(variant)
          .isEqualTo("x1=2 x2=0");
      assertThat(
              rows(
                  decimals,
                  ResourceType.OBSERVATION,
                  "(value.ofType(Quantity).value |"
                      + " component[0].value.ofType(Quantity).value).count()"))
          .as(variant)
          .isEqualTo("x1=2 x2=1");
    }
  }

  /**
   * FR-015.3: invalid timed dates are never duplicates, whatever their texts, in an array and where
   * a singular one is combined with another, and a valid timed date is kept once.
   */
  @Test
  void anInvalidTimedDateIsNeverADuplicate() {
    final Dataset<Row> dates =
        table(
            "timedDateTexts",
            "effectiveDateTime STRING, component ARRAY<STRUCT<valueDateTime: STRING>>",
            "{\"resourceType\": \"Observation\", \"id\": \"x1\", \"effectiveDateTime\":"
                + " \"2020-01-01T25:00\", \"component\": [{\"valueDateTime\":"
                + " \"2020-01-01T25:00\"}, {\"valueDateTime\": \"2020-01-01T26:00\"},"
                + " {\"valueDateTime\": \"2020-01-01T10:00:00Z\"}]}");
    final String components = "component.value.ofType(dateTime)";
    assertThat(rows(dates, ResourceType.OBSERVATION, components + ".distinct().count()"))
        .isEqualTo("x1=3");
    assertThat(rows(dates, ResourceType.OBSERVATION, components + ".isDistinct()"))
        .isEqualTo("x1=true");
    assertThat(
            rows(
                dates,
                ResourceType.OBSERVATION,
                "(" + components + " | " + components + ").count()"))
        .isEqualTo("x1=5");
    assertThat(
            rows(
                dates,
                ResourceType.OBSERVATION,
                "(effective.ofType(dateTime) | component[1].value.ofType(dateTime)).count()"))
        .isEqualTo("x1=2");
    assertThat(
            rows(
                dates,
                ResourceType.OBSERVATION,
                "(effective.ofType(dateTime) | component[0].value.ofType(dateTime)).count()"))
        .isEqualTo("x1=2");
  }

  /**
   * FR-015.3: membership follows FHIRPath by side. An invalid value on the item side makes the
   * result empty; on the collection side it matches nothing, so the result is false.
   */
  @Test
  void membershipOverAnInvalidValueFollowsItsSide() {
    assertPatients("birthDate.toString() in ('a' | 'b')", "p1=null p2=false");
    assertPatients("'2020-02-30' in birthDate.toString()", "p1=false p2=false");
    assertPatients("('a' | 'b') contains birthDate.toString()", "p1=null p2=false");
    assertPatients("birthDate.toString() contains '2020-02-30'", "p1=false p2=false");
    assertPatients("birthDate in (@2020-01-01 | @2000-01-01)", "p1=null p2=true");
    assertPatients("@2000-01-01 in birthDate", "p1=false p2=true");
    assertObservations("value.ofType(Quantity) in (1.5 'g' | 2 'g')", "o2=null o3=false o4=null");
    assertObservations(
        "(1.5 'g' | 2 'g') contains value.ofType(Quantity)", "o2=null o3=false o4=null");
  }

  /**
   * FR-015.3: an invalid time on the item side of membership makes the result empty, singular or
   * taken from a repeating element.
   */
  @Test
  void membershipOverAnInvalidTimeOnTheItemSideIsEmpty() {
    assertObservations("value.ofType(time) in (@T10:00 | @T11:00)", "o1=null");
    assertObservations("(@T10:00 | @T11:00) contains value.ofType(time)", "o1=null");
    assertThat(
            rows(
                repeatingTimes,
                ResourceType.OBSERVATION,
                "component[0].value.ofType(time) in (@T10:00 | @T23:59:59)"))
        .isEqualTo("r1=true r2=null");
    assertThat(
            rows(
                repeatingTimes,
                ResourceType.OBSERVATION,
                "(@T10:00 | @T23:59:59) contains component[0].value.ofType(time)"))
        .isEqualTo("r1=true r2=null");
  }

  /**
   * A time with a leap second is valid, as FHIR's time grammar allows second 60: it exists, gives
   * its text, converts to a time and is output.
   */
  @Test
  void aLeapSecondTimeIsValid() {
    final Dataset<Row> times =
        table(
            "leapSecond",
            "valueTime STRING",
            "{\"resourceType\": \"Observation\", \"id\": \"l1\", \"valueTime\": \"23:59:60\"}");
    assertThat(rows(times, ResourceType.OBSERVATION, "value.ofType(time).exists()"))
        .isEqualTo("l1=true");
    assertThat(rows(times, ResourceType.OBSERVATION, "value.ofType(time).toString()"))
        .isEqualTo("l1=23:59:60");
    assertThat(rows(times, ResourceType.OBSERVATION, "value.ofType(time).convertsToTime()"))
        .isEqualTo("l1=true");
    assertThat(rows(times, ResourceType.OBSERVATION, "value.ofType(time)"))
        .isEqualTo("l1=23:59:60");
  }

  /**
   * FR-015.3: membership over a repeating element follows its side as a singular one does. On the
   * collection side an invalid item matches nothing, so the valid items still match.
   */
  @Test
  void membershipOverARepeatingInvalidValueFollowsItsSide() {
    assertThat(
            rows(
                dateArrays.get(false),
                ResourceType.OBSERVATION,
                "@2020-01-01 in effective.ofType(Timing).event"))
        .contains("d2=true");
    assertThat(
            rows(
                dateArrays.get(false),
                ResourceType.OBSERVATION,
                "@2020-02-01 in effective.ofType(Timing).event"))
        .contains("d2=false");
    assertThat(rows(repeatingTimes, ResourceType.OBSERVATION, "@T11:00:00 in " + REPEATING_TIMES))
        .isEqualTo("r1=false r2=false");
    assertThat(rows(repeatingTimes, ResourceType.OBSERVATION, "@T10:00:00 in " + REPEATING_TIMES))
        .isEqualTo("r1=false r2=true");
    assertObservations("2.5 in component.value.ofType(Quantity).value", "o5=false");
    assertObservations("1.5 in component.value.ofType(Quantity).value", "o5=true");
  }

  /**
   * An invalid item of a repeating element is empty on conversion, so only its valid items convert,
   * and a repeating time with a leap second is valid.
   */
  @Test
  void aRepeatingInvalidValueIsEmptyOnConversion() {
    assertThat(
            rows(
                dateArrays.get(false),
                ResourceType.OBSERVATION,
                events("select($this.toString()).count()")))
        .contains("d2=1");
    assertThat(
            rows(
                repeatingTimes,
                ResourceType.OBSERVATION,
                REPEATING_TIMES + ".select($this.toString()).count()"))
        .isEqualTo("r1=2 r2=1");
    assertThat(
            rows(
                repeatingTimes,
                ResourceType.OBSERVATION,
                REPEATING_TIMES + ".select($this.toString()) contains '23:59:60'"))
        .isEqualTo("r1=true r2=false");
    assertThat(
            rows(
                repeatingTimes,
                ResourceType.OBSERVATION,
                REPEATING_TIMES + ".select($this.convertsToTime()).allTrue()"))
        .isEqualTo("r1=true r2=false");
    assertObservations(
        "component.value.ofType(Quantity).value.select($this.toString()).count()", "o5=1");
  }

  /** FR-015.2: type tests use the FHIR type, and treat an invalid value as a value of its type. */
  @Test
  void typeTestsTreatAnInvalidValueAsAValueOfItsType() {
    assertPatients("(birthDate as date).exists()", "p1=true p2=true");
    assertPatients("birthDate.ofType(date).count()", "p1=1 p2=1");
    assertObservations("value.ofType(Quantity).value.is(decimal)", "o2=true");
    assertObservations("(value.ofType(Quantity).value as decimal).exists()", "o2=true");
    assertObservations("value.ofType(time).is(time)", "o1=true");
  }

  /**
   * US2 scenario 1, FR-001: a dateTime and an instant with a time but no timezone are valid. Ingest
   * stores them unchanged, and the engine compares them as it does today, taking the missing
   * timezone as UTC.
   */
  @Test
  void aDateTimeOrInstantWithoutATimezoneIsStoredUnchangedAndCompared() {
    final String text = "2020-01-01T10:00:00";
    for (final boolean metadata : List.of(false, true)) {
      final Dataset<Row> stored =
          store(
              "timezoneLess" + metadata,
              ingested("values/timezone-less.ndjson", "Observation", metadata));
      final Row values = stored.select("effectiveDateTime", "issued").first();
      assertThat(values.getString(0)).isEqualTo(text);
      assertThat(values.getString(1)).isEqualTo(text);
      for (final String[] check :
          new String[][] {
            {"effective.ofType(dateTime).toString()", text},
            {"issued.toString()", text},
            {"effective.ofType(dateTime).convertsToDateTime()", "true"},
            {"effective.ofType(dateTime) = @2020-01-01T10:00:00", "true"},
            {"effective.ofType(dateTime) = @2020-01-01T10:00:00Z", "true"},
            {"effective.ofType(dateTime) > @2020-01-01T09:59:59Z", "true"},
            {"effective.ofType(dateTime) < @2020-01-01T10:00:00+01:00", "false"},
            {"issued = @2020-01-01T10:00:00Z", "true"},
            {"issued > @2020-01-01T10:00:00+01:00", "true"},
            {"issued < @2020-01-01T10:00:01Z", "true"}
          }) {
        assertThat(rows(stored, ResourceType.OBSERVATION, check[0]))
            .as(check[0] + " metadata=" + metadata)
            .isEqualTo("o1=" + check[1]);
      }
    }
  }

  /** The corpus files that a read without a defined schema stores, with their types. */
  private static final List<String[]> INGESTED =
      List.of(
          new String[] {"values/complex-null-positions.ndjson", "Patient"},
          new String[] {"values/date-array-invalid.ndjson", "Observation"},
          new String[] {"values/decimal-not-number.xml", "Patient"},
          new String[] {"values/empty-object-beside-content.ndjson", "Patient"},
          new String[] {"values/empty-strings-only.ndjson", "Patient"},
          new String[] {"values/empty-strings.ndjson", "Patient"},
          new String[] {"values/family-string-and-array.ndjson", "Patient"},
          new String[] {"values/given-more-groups.ndjson", "Patient"},
          new String[] {"values/given-null-position.ndjson", "Patient"},
          new String[] {"values/given-null-with-extension.ndjson", "Patient"},
          new String[] {"values/integer-beyond-int.ndjson", "Observation"},
          new String[] {"values/integer-not-number.xml", "Patient"},
          new String[] {"values/invalid-birth-date.ndjson", "Patient"},
          new String[] {"values/null-beside-content.ndjson", "Patient"},
          new String[] {"values/timezone-less.ndjson", "Observation"},
          new String[] {"values/two-choice-values.ndjson", "Observation"},
          new String[] {"values/xml-number-forms.xml", "Patient"},
          new String[] {"parity/observation.ndjson", "Observation"},
          new String[] {"parity/observation.xml", "Observation"},
          new String[] {"parity/patient.ndjson", "Patient"},
          new String[] {"parity/patient.xml", "Patient"},
          new String[] {"empty/roc-score-null-with-extension.ndjson", "MolecularSequence"});

  /**
   * The expressions evaluated over every corpus table of each type: existence, counting,
   * comparison, arithmetic and conversion.
   */
  private static final Map<String, List<String>> CORPUS_EXPRESSIONS =
      Map.of(
          "Patient",
          List.of(
              "birthDate.exists()",
              "name.given.count()",
              "name.given.where($this = 'Bob').exists()",
              "birthDate > @2000-01-01",
              "multipleBirth.ofType(integer) + 1",
              "extension.value.ofType(decimal).select($this * 2)",
              "birthDate.toString()",
              "extension.value.ofType(decimal).select($this.toString())",
              "active.toString()"),
          "Observation",
          List.of(
              "value.ofType(Quantity).exists()",
              "effective.ofType(Timing).event.count()",
              "effective.ofType(dateTime) > @2000",
              "issued < @2030-01-01T00:00:00Z",
              "value.ofType(Quantity).value + 1",
              "value.ofType(integer) * 2",
              "effective.ofType(Timing).event.select($this.toString())",
              "value.ofType(Quantity).toString()",
              "value.ofType(time).toString()"),
          "MolecularSequence",
          List.of(
              "quality.roc.score.exists()",
              "quality.roc.score.count()",
              "quality.roc.score.select($this > 1)",
              "quality.roc.score.select($this + 1)",
              "quality.roc.score.select($this.toString())"));

  /** The search run over every corpus table of each type. */
  private static final Map<String, String> CORPUS_SEARCHES =
      Map.of(
          "Patient", "birthdate=ge2000",
          "Observation", "date=ge2000",
          "MolecularSequence", "type=dna");

  /** The view run over every corpus table of each type. */
  private static final Map<String, String> CORPUS_VIEWS =
      Map.of(
          "Patient",
          view(
              "Patient",
              "{\"column\": [{\"name\": \"id\", \"path\": \"id\"}, {\"name\": \"born\","
                  + " \"path\": \"birthDate\"}, {\"name\": \"weight\", \"path\":"
                  + " \"extension.value.ofType(decimal)\", \"collection\": true}]},"
                  + " {\"forEachOrNull\": \"name.given\", \"column\": [{\"name\": \"given\","
                  + " \"path\": \"$this\"}]}"),
          "Observation",
          view(
              "Observation",
              "{\"column\": [{\"name\": \"id\", \"path\": \"id\"}, {\"name\": \"value\","
                  + " \"path\": \"value.ofType(Quantity).value\"}, {\"name\": \"issued\","
                  + " \"path\": \"issued\"}]}, {\"forEachOrNull\":"
                  + " \"effective.ofType(Timing).event\", \"column\": [{\"name\": \"event\","
                  + " \"path\": \"$this\"}]}"),
          "MolecularSequence",
          view(
              "MolecularSequence",
              "{\"column\": [{\"name\": \"id\", \"path\": \"id\"}, {\"name\":"
                  + " \"scores\", \"path\": \"quality.roc.score\", \"collection\": true}]}"));

  /** A view of a type with the given selects. */
  @Nonnull
  private static String view(@Nonnull final String resourceType, @Nonnull final String selects) {
    return "{\"resourceType\": \"ViewDefinition\", \"status\": \"active\", \"resource\": \""
        + resourceType
        + "\", \"select\": ["
        + selects
        + "]}";
  }

  /** Runs an action, recording its failure under a name. */
  private static void attempt(
      @Nonnull final List<String> failures,
      @Nonnull final String name,
      @Nonnull final Runnable action) {
    try {
      action.run();
    } catch (final RuntimeException e) {
      failures.add(name + ": " + e.getMessage());
    }
  }

  /**
   * A file of the shared corpus as ingest stores it, read as JSON or XML by its extension, with
   * every annotation and with primitive metadata stored or not.
   */
  @Nonnull
  private Dataset<Row> ingested(
      @Nonnull final String file, @Nonnull final String resourceType, final boolean metadata) {
    final List<String> documents;
    try (final InputStream stream =
            Objects.requireNonNull(
                NonConformantQueryTest.class.getResourceAsStream("/nonconformant/" + file), file);
        final BufferedReader reader =
            new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
      documents = reader.lines().filter(line -> !line.isBlank()).toList();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    final FhirReader reader =
        FhirReader.of(
            spark,
            FhirDefinitionContext.of(fhirEncoders.getContext()),
            SchemaConfiguration.builder().storePrimitiveMetadata(metadata).build());
    final Dataset<String> text = spark.createDataset(documents, Encoders.STRING());
    return file.endsWith(".xml")
        ? reader.xml().read(resourceType, text)
        : reader.json().read(resourceType, text);
  }

  /**
   * The patients of {@link NonConformantParquetFixtures#nullPositions} that FHIR JSON can carry,
   * ingested with primitive metadata stored or not.
   */
  @Nonnull
  private Dataset<Row> ingestedNullPositions(final boolean metadata) {
    final String extension = "{\"url\":\"http://example.org/note\",\"valueString\":\"x\"}";
    return PofDatasets.fromJson(
        spark,
        fhirEncoders.getContext(),
        "Patient",
        List.of(
            "{\"resourceType\":\"Patient\",\"id\":\"a1\",\"name\":[{\"given\":[\"Ann\",null,"
                + "\"Peter\"],\"_given\":[{\"id\":\"g0\"},null,{\"id\":\"g2\"}]}]}",
            "{\"resourceType\":\"Patient\",\"id\":\"a2\",\"name\":[{\"given\":[null,\"Bob\"],"
                + "\"_given\":[{\"extension\":["
                + extension
                + "]},null]}]}",
            "{\"resourceType\":\"Patient\",\"id\":\"a5\",\"meta\":{\"profile\":[\"http://a\","
                + "null]},\"name\":[{\"family\":\"A\"},null],\"maritalStatus\":{\"coding\":"
                + "[{\"code\":\"M\"},null]},\"contact\":[{\"telecom\":[{\"value\":\"555\"},"
                + "null]}]}",
            "{\"resourceType\":\"Patient\",\"id\":\"a6\",\"extension\":[{\"url\":\"u\","
                + "\"valueString\":\"s\"},null]}",
            "{\"resourceType\":\"Patient\",\"id\":\"a7\",\"extension\":[{\"url\":\"s\","
                + "\"valueString\":\"s\"},{\"url\":\"b\",\"valueBoolean\":true}]}"),
        metadata);
  }

  /**
   * Asserts the rows of an expression over the patients with null positions, written directly and
   * ingested, for the patients the expected rows name, with the metadata stored and not.
   */
  private void assertNullPositions(
      @Nonnull final String expression,
      @Nonnull final String withMetadata,
      @Nonnull final String withoutMetadata) {
    for (final boolean metadata : List.of(true, false)) {
      final String expected = metadata ? withMetadata : withoutMetadata;
      final List<String> ids =
          List.of(expected.split(" ")).stream().map(row -> row.split("=")[0]).toList();
      for (final Dataset<Row> data : nullPositions.get(metadata)) {
        final String actual =
            String.join(
                " ",
                List.of(rows(data, ResourceType.PATIENT, expression).split(" ")).stream()
                    .filter(row -> ids.contains(row.split("=")[0]))
                    .toList());
        assertThat(actual).as(expression + " metadata=" + metadata).isEqualTo(expected);
      }
    }
  }

  /** The expression over the events of each observation's timing. */
  @Nonnull
  private static String events(@Nonnull final String function) {
    return "effective.ofType(Timing).event." + function;
  }

  /** Asserts the rows of an expression over the patients, with annotations and without them. */
  private void assertPatients(@Nonnull final String expression, @Nonnull final String expected) {
    for (final Dataset<Row> data : patients) {
      assertThat(rows(data, ResourceType.PATIENT, expression)).as(expression).isEqualTo(expected);
    }
  }

  /**
   * Asserts the rows of an expression over the observations, with annotations and without them, for
   * the observations the expected rows name.
   */
  private void assertObservations(
      @Nonnull final String expression, @Nonnull final String expected) {
    final List<String> ids =
        List.of(expected.split(" ")).stream().map(row -> row.split("=")[0]).toList();
    for (final Dataset<Row> data : observations) {
      final String actual =
          String.join(
              " ",
              List.of(rows(data, ResourceType.OBSERVATION, expression).split(" ")).stream()
                  .filter(row -> ids.contains(row.split("=")[0]))
                  .toList());
      assertThat(actual).as(expression).isEqualTo(expected);
    }
  }

  /** The rows of an expression's output, as {@code id=value}, sorted by id. */
  @Nonnull
  private String rows(
      @Nonnull final Dataset<Row> data,
      @Nonnull final ResourceType resourceType,
      @Nonnull final String expression) {
    return String.join(
        " ",
        DatasetEvaluatorBuilder.create(resourceType, fhirEncoders.getContext())
            .withDataset(data)
            .build()
            .evaluate(PARSER.parse(expression))
            .toIdExternalValueDataset()
            .collectAsList()
            .stream()
            .map(row -> row.getString(0) + "=" + row.get(1))
            .sorted()
            .toList());
  }

  /** A table written without its annotations and with them, and read back. */
  @Nonnull
  private List<Dataset<Row>> variants(
      @Nonnull final String name,
      @Nonnull final BiFunction<SparkSession, Boolean, Dataset<Row>> table) {
    return List.of(
        store(name, table.apply(spark, false)),
        store(name + "Annotated", table.apply(spark, true)));
  }

  /** An Observation table with the given columns besides its type and id, stored and read back. */
  @Nonnull
  private Dataset<Row> table(
      @Nonnull final String name, @Nonnull final String columns, @Nonnull final String... rows) {
    return store(
        name,
        spark
            .read()
            .schema(StructType.fromDDL("resourceType STRING, id STRING, " + columns))
            .json(spark.createDataset(List.of(rows), Encoders.STRING())));
  }

  @Nonnull
  private static Dataset<Row> store(@Nonnull final String name, @Nonnull final Dataset<Row> data) {
    return PrunedSchemaReader.write(data, tempDir.resolve(name).toString()).read();
  }
}
