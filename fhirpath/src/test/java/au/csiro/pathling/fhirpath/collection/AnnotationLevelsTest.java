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

package au.csiro.pathling.fhirpath.collection;

import static au.csiro.pathling.views.FhirView.columns;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.negate;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.transform;
import static org.apache.spark.sql.functions.when;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.io.source.DataSource;
import au.csiro.pathling.schema.LayoutFields;
import au.csiro.pathling.schema.SchemaConfiguration;
import au.csiro.pathling.schema.annotation.kinds.QuantityCanonicalKind;
import au.csiro.pathling.search.SearchColumnBuilder;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.layout.AnnotatedDatasets;
import au.csiro.pathling.test.layout.PofDatasets;
import au.csiro.pathling.views.Column;
import au.csiro.pathling.views.FhirView;
import au.csiro.pathling.views.FhirViewExecutor;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests each annotated type at each level the engine reaches it, over annotated and unannotated
 * data (ticket 51; design §8): a date and a quantity at the root, under a repeating parent and
 * inside an extension, a decimal at the root and under a repeating parent, and a repeating
 * primitive under a repeating parent.
 *
 * <p>The annotated data is made to disagree with its text (see {@link #disagreeing}), so that each
 * operation that reads an annotation gives one result over unannotated data, where the annotation
 * is computed from the text, and another over annotated data, where the stored one is read. A date
 * that is only output computes its range over unannotated data, to leave out an invalid value
 * (FR-017a), and reads the stored one over annotated data. Where only a quantity's code is output,
 * the output is the stored value on both, and no annotation is computed.
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class AnnotationLevelsTest {

  private static final String DATE_URL = "http://example.org/date";

  private static final String QUANTITY_URL = "http://example.org/quantity";

  /** The functions that compute a date's bounds or a quantity's canonical form. */
  private static final List<String> COMPUTATIONS =
      List.of("date_start", "date_end", "quantity_canonical_");

  private static final List<String> OBSERVATIONS =
      List.of(
          "{\"resourceType\":\"Observation\",\"id\":\"o1\",\"status\":\"final\","
              + "\"code\":{\"text\":\"x\"},"
              + "\"extension\":[{\"url\":\""
              + DATE_URL
              + "\",\"valueDate\":\"2020-05-06\"},{\"url\":\""
              + QUANTITY_URL
              + "\",\"valueQuantity\":"
              + quantity("3", "kg")
              + "}],"
              + "\"effectiveDateTime\":\"2020-03\",\"valueQuantity\":"
              + quantity("10", "g")
              + ",\"component\":[{\"code\":{\"text\":\"a\"},\"valueQuantity\":"
              + quantity("9", "g")
              + "},{\"code\":{\"text\":\"b\"},\"valueDateTime\":\"2018-01-01T10:00:00Z\"},"
              + "{\"code\":{\"text\":\"c\"},\"valueQuantity\":"
              + quantity("2000", "mg")
              + "}]}",
          "{\"resourceType\":\"Observation\",\"id\":\"o2\",\"status\":\"final\","
              + "\"code\":{\"text\":\"x\"},"
              + "\"extension\":[{\"url\":\""
              + DATE_URL
              + "\",\"valueDate\":\"2019\"},{\"url\":\""
              + QUANTITY_URL
              + "\",\"valueQuantity\":"
              + quantity("500", "g")
              + "}],"
              + "\"effectiveDateTime\":\"2018-01-01\",\"valueQuantity\":"
              + quantity("1", "g")
              + ",\"component\":[{\"code\":{\"text\":\"b\"},"
              + "\"valueDateTime\":\"2021-02-03\"}]}");

  private static final List<String> MEDICATION_REQUESTS =
      List.of(
          "{\"resourceType\":\"MedicationRequest\",\"id\":\"m1\",\"status\":\"active\","
              + "\"intent\":\"order\",\"subject\":{\"reference\":\"Patient/p1\"},"
              + "\"dosageInstruction\":[{\"timing\":{\"event\":[\"2020-01-01\",\"2020-02\"]}},"
              + "{\"timing\":{\"event\":[\"2017\"]}}]}",
          "{\"resourceType\":\"MedicationRequest\",\"id\":\"m2\",\"status\":\"active\","
              + "\"intent\":\"order\",\"subject\":{\"reference\":\"Patient/p1\"},"
              + "\"dosageInstruction\":[{\"timing\":{\"event\":[\"2016-05-05T10:00:00Z\"]}}]}");

  private static final Map<String, List<String>> FIXTURES =
      Map.of("Observation", OBSERVATIONS, "MedicationRequest", MEDICATION_REQUESTS);

  @Autowired SparkSession spark;

  @Autowired FhirEncoders fhirEncoders;

  @TempDir static Path tempDir;

  private Map<String, Dataset<Row>> read;

  private Map<String, Dataset<Row>> annotated;

  @BeforeAll
  void setUp() {
    read = stored("read", null);
    final Map<String, Dataset<Row>> stored =
        stored("annotated", SchemaConfiguration.builder().build());
    annotated =
        Map.of(
            "Observation", disagreeing("Observation", stored.get("Observation")),
            "MedicationRequest", disagreeing("MedicationRequest", stored.get("MedicationRequest")));
  }

  @Test
  void theAnnotatedDataCarriesAnAnnotationAtEachLevel() {
    final String observations = annotated.get("Observation").schema().simpleString();
    assertThat(observations)
        .contains("_effectiveDateTime:struct<__start:timestamp,__end:timestamp>")
        .contains("_valueDate:struct<__start:timestamp,__end:timestamp>")
        .contains("_valueDateTime:struct<__start:timestamp,__end:timestamp>")
        .contains("__canonical_code")
        .contains("__numeric");
    assertThat(annotated.get("MedicationRequest").schema().simpleString())
        .contains("_event:array<struct<__start:timestamp,__end:timestamp>>");
    // The layout column is not an annotation, although its name begins as one does.
    final String column = LayoutFields.LAYOUT_COLUMN.name();
    assertThat(read.get("Observation").drop(column).schema().simpleString()).doesNotContain("__");
    assertThat(read.get("MedicationRequest").drop(column).schema().simpleString())
        .doesNotContain("__");
  }

  /**
   * Each expression with its results over unannotated data, which follow the text, and over the
   * annotated data, which follow the disagreeing annotations: dates ten years later, decimals
   * negated, and quantities ten times their value and in metres.
   */
  @Nonnull
  Stream<Arguments> comparisons() {
    return Stream.of(
        // A date and a quantity at the root. A quantity in grams cannot be compared with one in
        // metres, so the comparisons in metres are empty over the text, and over the annotations
        // give the results that the comparisons with a tenth of the value in grams give over the
        // text.
        arguments(
            "Observation",
            "effectiveDateTime > @2019",
            List.of("o1=true", "o2=false"),
            List.of("o1=true", "o2=true")),
        arguments(
            "Observation",
            "valueQuantity > 50 'm'",
            List.of("o1=null", "o2=null"),
            List.of("o1=true", "o2=false")),
        // A decimal at the root.
        arguments(
            "Observation",
            "valueQuantity.value > 5",
            List.of("o1=true", "o2=false"),
            List.of("o1=false", "o2=false")),
        // A date and a quantity under a repeating parent.
        arguments(
            "Observation",
            "component.value.ofType(dateTime).where($this > @2020).count()",
            List.of("o1=0", "o2=1"),
            List.of("o1=1", "o2=1")),
        arguments(
            "Observation",
            "component.value.ofType(Quantity).where($this > 50 'm').count()",
            List.of("o1=0", "o2=0"),
            List.of("o1=1", "o2=0")),
        // A decimal under a repeating parent.
        arguments(
            "Observation",
            "component.value.ofType(Quantity).value.where($this > 1000).count()",
            List.of("o1=1", "o2=0"),
            List.of("o1=0", "o2=0")),
        // A date and a quantity inside an extension.
        arguments(
            "Observation",
            "extension('" + DATE_URL + "').value.ofType(date).where($this > @2020-01-01).exists()",
            List.of("o1=true", "o2=false"),
            List.of("o1=true", "o2=true")),
        arguments(
            "Observation",
            "extension('"
                + QUANTITY_URL
                + "').value.ofType(Quantity).where($this > 10000 'm').exists()",
            List.of("o1=false", "o2=false"),
            List.of("o1=true", "o2=false")),
        // A repeating primitive under a repeating parent.
        arguments(
            "MedicationRequest",
            "dosageInstruction.timing.event.where($this > @2018).count()",
            List.of("m1=2", "m2=0"),
            List.of("m1=3", "m2=1")));
  }

  /**
   * An operation that reads an annotation computes it from the text over unannotated data and reads
   * the stored one over annotated data, so the results differ as the annotations do.
   */
  @ParameterizedTest(name = "{1}")
  @MethodSource("comparisons")
  void aComparisonReadsTheStoredAnnotation(
      @Nonnull final String resourceType,
      @Nonnull final String expression,
      @Nonnull final List<String> overText,
      @Nonnull final List<String> overAnnotations) {
    assertThat(rows(evaluate(read, resourceType, expression)))
        .containsExactlyInAnyOrderElementsOf(overText);
    assertThat(rows(evaluate(annotated, resourceType, expression)))
        .containsExactlyInAnyOrderElementsOf(overAnnotations);
  }

  @Nonnull
  Stream<Arguments> dateOutputs() {
    return Stream.of(
        arguments("Observation", "effectiveDateTime", List.of("o1=[2020-03]", "o2=[2018-01-01]")),
        arguments(
            "Observation",
            "component.value.ofType(dateTime)",
            List.of("o1=[2018-01-01T10:00:00Z]", "o2=[2021-02-03]")),
        arguments(
            "Observation",
            "extension('" + DATE_URL + "').value.ofType(date)",
            List.of("o1=[2020-05-06]", "o2=[2019]")),
        arguments(
            "MedicationRequest",
            "dosageInstruction.timing.event",
            List.of("m1=[2020-01-01, 2020-02, 2017]", "m2=[2016-05-05T10:00:00Z]")));
  }

  @ParameterizedTest(name = "{1}")
  @MethodSource("dateOutputs")
  void anOutputDateComputesItsRangeOnlyOverUnannotatedData(
      @Nonnull final String resourceType,
      @Nonnull final String expression,
      @Nonnull final List<String> expected) {
    final Dataset<Row> overRead = view(read, resourceType, expression);
    final Dataset<Row> overAnnotated = view(annotated, resourceType, expression);
    assertThat(viewRows(overRead)).containsExactlyInAnyOrderElementsOf(expected);
    assertThat(viewRows(overAnnotated)).containsExactlyInAnyOrderElementsOf(expected);
    // The range decides whether the date is valid, so it is computed where it is not stored.
    assertThat(plan(overRead)).containsAnyOf("date_start", "date_end");
    assertThat(plan(overAnnotated)).doesNotContain(COMPUTATIONS).doesNotContain("try_cast(");
  }

  @Nonnull
  Stream<Arguments> quantityCodeOutputs() {
    return Stream.of(
        arguments("Observation", "valueQuantity.code", List.of("o1=[g]", "o2=[g]")),
        arguments(
            "Observation", "component.value.ofType(Quantity).code", List.of("o1=[g, mg]", "o2=[]")),
        arguments(
            "Observation",
            "extension('" + QUANTITY_URL + "').value.ofType(Quantity).code",
            List.of("o1=[kg]", "o2=[g]")));
  }

  @ParameterizedTest(name = "{1}")
  @MethodSource("quantityCodeOutputs")
  void aValueThatIsOnlyOutputComputesNothing(
      @Nonnull final String resourceType,
      @Nonnull final String expression,
      @Nonnull final List<String> expected) {
    final Dataset<Row> overRead = view(read, resourceType, expression);
    final Dataset<Row> overAnnotated = view(annotated, resourceType, expression);
    // The output is the stored text on both, which the disagreeing annotations do not change.
    assertThat(viewRows(overRead)).containsExactlyInAnyOrderElementsOf(expected);
    assertThat(viewRows(overAnnotated)).containsExactlyInAnyOrderElementsOf(expected);
    assertThat(plan(overRead)).doesNotContain(COMPUTATIONS);
    assertThat(plan(overAnnotated)).doesNotContain(COMPUTATIONS).doesNotContain("try_cast(");
  }

  @Nonnull
  Stream<Arguments> decimalOutputs() {
    return Stream.of(
        arguments(
            "Observation",
            "valueQuantity.value",
            List.of("o1=[10]", "o2=[1]"),
            List.of("o1=[10]", "o2=[1]")),
        arguments(
            "Observation",
            "component.value.ofType(Quantity).value",
            List.of("o1=[9, 2000]", "o2=[]"),
            List.of("o1=[9, 2000]", "o2=[]")));
  }

  /**
   * A view outputs a decimal as its stored text (R28), and leaves it out where it has no System
   * value (FR-017a, R29), so its number is still needed: decoded from the text over unannotated
   * data, and read from the stored annotation over annotated data. The disagreeing annotations are
   * not null, so the output is the stored text on both.
   */
  @ParameterizedTest(name = "{1}")
  @MethodSource("decimalOutputs")
  void aDecimalThatIsOnlyOutputIsDecodedOnlyOverUnannotatedData(
      @Nonnull final String resourceType,
      @Nonnull final String expression,
      @Nonnull final List<String> overText,
      @Nonnull final List<String> overAnnotations) {
    assertThat(viewRows(view(read, resourceType, expression)))
        .containsExactlyInAnyOrderElementsOf(overText);
    assertThat(viewRows(view(annotated, resourceType, expression)))
        .containsExactlyInAnyOrderElementsOf(overAnnotations);
  }

  @Nonnull
  Stream<Arguments> quantityOutputs() {
    return Stream.of(
        arguments(
            "valueQuantity",
            "[10.00000000,g,g,http://unitsofmeasure.org]",
            "[-10.00000000,g,g,http://unitsofmeasure.org]"),
        arguments(
            "component.value.ofType(Quantity)",
            "ArraySeq([9.00000000,g,g,http://unitsofmeasure.org], [2000.00000000,mg,mg,"
                + "http://unitsofmeasure.org])",
            "ArraySeq([-9.00000000,g,g,http://unitsofmeasure.org], [-2000.00000000,mg,mg,"
                + "http://unitsofmeasure.org])"),
        arguments(
            "extension('" + QUANTITY_URL + "').value.ofType(Quantity)",
            "ArraySeq([3.00000000,kg,kg,http://unitsofmeasure.org])",
            "ArraySeq([-3.00000000,kg,kg,http://unitsofmeasure.org])"));
  }

  /**
   * A quantity that is only output, as a caller is given it, computes no canonical form at the
   * root, under a repeating parent or in an extension. Its value is the System.Decimal, so it is
   * decoded from the text over unannotated data, and is the stored number over annotated data, as
   * an output decimal is. Over annotated data, the plan holds a canonicalisation for a stored
   * number that loses digits when narrowed to the System.Decimal (owner, 2026-12-01), so it is the
   * run that shows none is made for these numbers, which lose none.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("quantityOutputs")
  void aQuantityThatIsOnlyOutputComputesNoCanonicalForm(
      @Nonnull final String expression,
      @Nonnull final String overText,
      @Nonnull final String overAnnotations) {
    final Dataset<Row> overRead = quantityOf(read, expression);
    final Dataset<Row> overAnnotated = quantityOf(annotated, expression);
    assertThat(String.valueOf(overRead.first().get(0))).isEqualTo(overText);
    final long canonicalisations = QuantityCanonicalKind.getCanonicalisationCount();
    assertThat(String.valueOf(overAnnotated.first().get(0))).isEqualTo(overAnnotations);
    assertThat(QuantityCanonicalKind.getCanonicalisationCount()).isEqualTo(canonicalisations);
    assertThat(plan(overRead)).doesNotContain(COMPUTATIONS);
    assertThat(plan(overAnnotated)).doesNotContain("date_start", "date_end");
  }

  /** The quantity an expression gives for the first observation, as a caller is given it. */
  @Nonnull
  private Dataset<Row> quantityOf(
      @Nonnull final Map<String, Dataset<Row>> data, @Nonnull final String expression) {
    return data.get("Observation")
        .filter(col("id").equalTo("o1"))
        .select(
            SearchColumnBuilder.withDefaultRegistry(fhirEncoders.getContext())
                .fromExpression(ResourceType.OBSERVATION, expression)
                .alias("x"));
  }

  @Nonnull
  private static String plan(@Nonnull final Dataset<Row> query) {
    return query.queryExecution().optimizedPlan().toString();
  }

  /**
   * Stores the annotated data with every annotation overwritten by a value its text would not give:
   * a date's bounds ten years later, a decimal's number negated, and a quantity's canonical form
   * ten times its value and in metres. A result over this data that differs from the one over the
   * text shows that the stored annotation was read, and that the text was not decoded or the
   * annotation computed from it.
   */
  @Nonnull
  private Dataset<Row> disagreeing(
      @Nonnull final String resourceType, @Nonnull final Dataset<Row> data) {
    final String directory = tempDir.resolve("disagreeing-" + resourceType).toString();
    data.select(
            Stream.of(data.schema().fields())
                .map(field -> disagreeing(col(field.name()), field).alias(field.name()))
                .toArray(org.apache.spark.sql.Column[]::new))
        .write()
        .parquet(directory);
    return spark.read().parquet(directory);
  }

  /** Overwrites the annotations within a value, keeping everything else as it is. */
  @Nonnull
  private static org.apache.spark.sql.Column disagreeing(
      @Nonnull final org.apache.spark.sql.Column value, @Nonnull final StructField field) {
    return switch (field.name()) {
      case "__start", "__end" -> value.plus(expr("INTERVAL 10 YEARS"));
      case "__numeric" -> negate(value);
      case "__canonical_code" -> when(value.isNotNull(), lit("m"));
      case "__canonical_value_exact" ->
          when(
              value.isNotNull(),
              struct(
                  value.getField("value").multiply(10).cast("decimal(38,0)").alias("value"),
                  value.getField("scale").alias("scale")));
      default -> disagreeingWithin(value, field.dataType());
    };
  }

  @Nonnull
  private static org.apache.spark.sql.Column disagreeingWithin(
      @Nonnull final org.apache.spark.sql.Column value, @Nonnull final DataType type) {
    // A value whose type holds no annotation is kept whole.
    if (!type.catalogString().contains("__")) {
      return value;
    }
    if (type instanceof final StructType struct) {
      return when(
          value.isNotNull(),
          struct(
              Stream.of(struct.fields())
                  .map(
                      field -> disagreeing(value.getField(field.name()), field).alias(field.name()))
                  .toArray(org.apache.spark.sql.Column[]::new)));
    }
    if (type instanceof final ArrayType array) {
      return transform(value, element -> disagreeingWithin(element, array.elementType()));
    }
    return value;
  }

  @Nonnull
  private Dataset<Row> evaluate(
      @Nonnull final Map<String, Dataset<Row>> data,
      @Nonnull final String resourceType,
      @Nonnull final String expression) {
    return AnnotatedDatasets.evaluate(
        fhirEncoders.getContext(),
        ResourceType.fromCode(resourceType),
        data.get(resourceType),
        expression);
  }

  /** A view of the resource id and the value of an expression, as a collection. */
  @Nonnull
  private Dataset<Row> view(
      @Nonnull final Map<String, Dataset<Row>> data,
      @Nonnull final String resourceType,
      @Nonnull final String expression) {
    final DataSource source =
        new DataSource() {
          @Nonnull
          @Override
          public Dataset<Row> read(@Nullable final String resourceCode) {
            return data.get(resourceCode);
          }

          @Nonnull
          @Override
          public Set<String> getResourceTypes() {
            return data.keySet();
          }
        };
    return new FhirViewExecutor(fhirEncoders.getContext(), source)
        .buildQuery(
            FhirView.ofResource(resourceType)
                .select(
                    columns(
                        Column.single("id", "id"),
                        Column.collectionBuilder("value", expression).build()))
                .build());
  }

  @Nonnull
  private static List<String> rows(@Nonnull final Dataset<Row> result) {
    return result.collectAsList().stream().map(row -> row.getString(0) + "=" + row.get(1)).toList();
  }

  @Nonnull
  private static List<String> viewRows(@Nonnull final Dataset<Row> result) {
    return result.collectAsList().stream()
        .map(row -> row.getString(0) + "=" + row.getList(1))
        .toList();
  }

  /**
   * Builds the fixtures, as read or as annotated under a configuration, and writes them to Parquet
   * and reads them back, so that the engine reads stored files.
   */
  @Nonnull
  private Map<String, Dataset<Row>> stored(
      @Nonnull final String name, @Nullable final SchemaConfiguration annotation) {
    return Map.of(
        "Observation", store(name, "Observation", annotation),
        "MedicationRequest", store(name, "MedicationRequest", annotation));
  }

  @Nonnull
  private Dataset<Row> store(
      @Nonnull final String name,
      @Nonnull final String resourceType,
      @Nullable final SchemaConfiguration annotation) {
    return AnnotatedDatasets.stored(
        fhirEncoders.getContext(),
        resourceType,
        PofDatasets.fromJson(
            spark, fhirEncoders.getContext(), resourceType, FIXTURES.get(resourceType)),
        Optional.ofNullable(annotation),
        tempDir.resolve(name + "-" + resourceType).toString());
  }

  @Nonnull
  private static String quantity(@Nonnull final String value, @Nonnull final String code) {
    return "{\"value\":"
        + value
        + ",\"unit\":\""
        + code
        + "\",\"system\":\"http://unitsofmeasure.org\",\"code\":\""
        + code
        + "\"}";
  }
}
