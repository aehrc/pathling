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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.definition.fhir.FhirDefinitionContext;
import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.fhirpath.evaluation.CollectionDataset;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluator;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluatorBuilder;
import au.csiro.pathling.fhirpath.parser.Parser;
import au.csiro.pathling.io.Annotator;
import au.csiro.pathling.schema.SchemaConfiguration;
import au.csiro.pathling.search.SearchColumnBuilder;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.datasource.PrunedSchemaReader;
import au.csiro.pathling.test.layout.PofDatasets;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.expressions.codegen.ByteCodeStats;
import org.apache.spark.sql.execution.debug.package$;
import org.apache.spark.sql.functions;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import scala.Tuple3;
import scala.jdk.javaapi.CollectionConverters;

/**
 * Tests that cross-unit quantity comparison computes canonicalisation when no annotation is present
 * (T087, FR-022), and takes the {@code __canonical_code} and {@code __canonical_value_exact}
 * annotations as a fast path where it is, with the same answers (T087a).
 *
 * <p>Each fixture is given as FHIR JSON and read in the Parquet on FHIR layout, once as read, which
 * carries no annotation, and once annotated, as encoding stores it. The expected answers are the
 * ones the previous layout gave before the port. The schema is pruned to the elements the fixtures
 * populate, so the quantities have a different shape from the engine's own quantity literals.
 *
 * <p>The fixtures cover a quantity at the resource root and under a repeating parent, units related
 * by a multiplicative factor and by an additive offset, a unit outside UCUM, a UCUM code under a
 * system other than UCUM, and a value with more than six fractional digits.
 *
 * @author Piotr Szul
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class QuantityCollectionTest {

  private static final Parser PARSER = new Parser();

  private static final String UCUM = "http://unitsofmeasure.org";

  /** The name the canonicalisation carries in a plan. */
  private static final String CANONICALISATION = "quantity_canonical";

  private static final String CANONICAL_VALUE_EXACT = "__canonical_value_exact";

  private static final String CANONICAL_CODE = "__canonical_code";

  /** The largest method the JVM compiles to native code, in bytes of bytecode. */
  private static final int MAX_METHOD_CODE_SIZE = 8000;

  private static final List<String> OBSERVATIONS =
      List.of(
          observation("o1", quantity("1.5", "g", UCUM, "g"), ""),
          observation("o2", quantity("1500", "mg", UCUM, "mg"), ""),
          observation(
              "o3",
              quantity("2", "kg", UCUM, "kg"),
              ",\"component\":[{\"code\":{\"text\":\"a\"},\"valueQuantity\":"
                  + quantity("500", "mg", UCUM, "mg")
                  + "},{\"code\":{\"text\":\"b\"},\"valueQuantity\":"
                  + quantity("0.5", "g", UCUM, "g")
                  + "}]"),
          observation("o4", quantity("3", "tab", "http://example.org/units", "tab"), ""),
          observation("o5", quantity("0.0000002", "kg", UCUM, "kg"), ""),
          observation("o6", quantity("37", "Cel", UCUM, "Cel"), ""),
          // A UCUM code under another system is not a UCUM quantity, so it has no canonical form
          // (T096b).
          observation("o7", quantity("2", "kg", "http://example.org/units", "kg"), ""));

  @Autowired SparkSession spark;

  @Autowired FhirEncoders fhirEncoders;

  @TempDir static Path tempDir;

  private Dataset<Row> dataset;

  private Dataset<Row> annotated;

  @BeforeAll
  void setUp() {
    dataset = stored(false).read();
    annotated = stored(true).read();
  }

  @Nonnull
  Stream<Arguments> cases() {
    return Stream.of(
        // Equality across units related by a factor, against a literal.
        arguments(
            "value.ofType(Quantity) = 1500 'mg'",
            List.of("o1=true", "o2=true", "o3=false", "o4=null", "o5=false", "o6=null", "o7=null")),
        // Ordering across units, in both directions.
        arguments(
            "value.ofType(Quantity) > 1 'g'",
            List.of("o1=true", "o2=true", "o3=true", "o4=null", "o5=false", "o6=null", "o7=null")),
        arguments(
            "value.ofType(Quantity) < 1 'kg'",
            List.of("o1=true", "o2=true", "o3=false", "o4=null", "o5=true", "o6=null", "o7=null")),
        arguments(
            "1 'kg' >= value.ofType(Quantity)",
            List.of("o1=true", "o2=true", "o3=false", "o4=null", "o5=true", "o6=null", "o7=null")),
        // Units related by an additive offset.
        arguments(
            "value.ofType(Quantity) > 300 'K'",
            List.of("o1=null", "o2=null", "o3=null", "o4=null", "o5=null", "o6=true", "o7=null")),
        // Two stored quantities in different units, under a repeating parent.
        arguments(
            "component.value.ofType(Quantity)[0] = component.value.ofType(Quantity)[1]",
            List.of("o1=null", "o2=null", "o3=true", "o4=null", "o5=null", "o6=null", "o7=null")),
        arguments(
            "component.value.ofType(Quantity).where($this >= 0.5 'g').count()",
            List.of("o1=0", "o2=0", "o3=2", "o4=0", "o5=0", "o6=0", "o7=0")),
        // A unit outside UCUM has no canonical form, and compares on its stored value.
        arguments(
            "value.ofType(Quantity) = value.ofType(Quantity)",
            List.of("o1=true", "o2=true", "o3=true", "o4=true", "o5=true", "o6=true", "o7=true")),
        // The elements of a quantity.
        arguments(
            "value.ofType(Quantity).value",
            List.of(
                "o1=1.50000000",
                "o2=1500.00000000",
                "o3=2.00000000",
                "o4=3.00000000",
                "o5=2.0E-7",
                "o6=37.00000000",
                "o7=2.00000000")),
        arguments(
            "value.ofType(Quantity).code",
            List.of("o1=g", "o2=mg", "o3=kg", "o4=tab", "o5=kg", "o6=Cel", "o7=kg")),
        arguments(
            "value.ofType(Quantity).unit",
            List.of("o1=g", "o2=mg", "o3=kg", "o4=tab", "o5=kg", "o6=Cel", "o7=kg")),
        // Rendering, conversion and combination with a literal.
        arguments(
            "value.ofType(Quantity).toString()",
            List.of(
                "o1=1.5 'g'",
                "o2=1500 'mg'",
                "o3=2 'kg'",
                "o4=null",
                "o5=0.0000002 'kg'",
                "o6=37 'Cel'",
                "o7=null")),
        // toQuantity() converts the System.Decimal value, which keeps the seventh fractional digit
        // of the stored 0.0000002 kg of o5 (owner, 2026-11-12, decision 153).
        arguments(
            "value.ofType(Quantity).toQuantity('g').value",
            List.of(
                "o1=1.50000000",
                "o2=1.50000000",
                "o3=2000.00000000",
                "o4=null",
                "o5=0.00020000",
                "o6=null",
                "o7=null")),
        arguments(
            "value.ofType(Quantity).convertsToQuantity('g')",
            List.of(
                "o1=true", "o2=true", "o3=true", "o4=false", "o5=true", "o6=false", "o7=false")),
        arguments(
            "(value.ofType(Quantity) | 1 'g').count()",
            List.of("o1=2", "o2=2", "o3=2", "o4=2", "o5=2", "o6=2", "o7=2")));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("cases")
  void quantityOperationsOverStoredQuantities(
      @Nonnull final String expression, @Nonnull final List<String> expected) {
    assertThat(evaluate(dataset, expression)).containsExactlyInAnyOrderElementsOf(expected);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("cases")
  void quantityOperationsOverAnnotatedQuantities(
      @Nonnull final String expression, @Nonnull final List<String> expected) {
    assertThat(evaluate(annotated, expression)).containsExactlyInAnyOrderElementsOf(expected);
  }

  @Nonnull
  Stream<Arguments> precisionCases() {
    // A quantity is canonicalised from its value rounded to eight fractional digits, not from every
    // digit of its stored text (FR-008). So the stored 0.0000002 kg of o5 is 0.2 mg, which is more
    // than 0.1 mg, over annotated data as over unannotated data.
    return Stream.of(
        arguments(
            "value.ofType(Quantity) = 0.2 'mg'",
            List.of(
                "o1=false", "o2=false", "o3=false", "o4=null", "o5=true", "o6=null", "o7=null")),
        arguments(
            "value.ofType(Quantity) > 0.1 'mg'",
            List.of("o1=true", "o2=true", "o3=true", "o4=null", "o5=true", "o6=null", "o7=null")));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("precisionCases")
  void canonicalisationIsOfTheValueRoundedToEightPlaces(
      @Nonnull final String expression, @Nonnull final List<String> expected) {
    assertThat(evaluate(dataset, expression)).containsExactlyInAnyOrderElementsOf(expected);
    assertThat(evaluate(annotated, expression)).containsExactlyInAnyOrderElementsOf(expected);
  }

  @Nonnull
  Stream<String> fieldPlanCases() {
    // The stored value is text already, so it is read without being rendered.
    return Stream.of("value.ofType(Quantity).value", "component.value.ofType(Quantity).value");
  }

  /**
   * A field of a decoded quantity is read from the stored quantity, without computing its canonical
   * form for nothing, and without converting it to a System quantity, which would test its
   * comparator.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("fieldPlanCases")
  void fieldOfADecodedQuantityIsReadFromTheStoredQuantity(@Nonnull final String expression) {
    assertThat(plan(dataset, expression))
        .doesNotContain(CANONICALISATION)
        .doesNotContain("comparator");
  }

  /**
   * A comparison with a literal over annotated quantities reads the stored annotation and computes
   * no canonical form on either side: the literal carries its own as a constant. Over quantities
   * without the annotation, the stored side computes it.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("comparisonPlanCases")
  void comparisonWithALiteralComputesNoCanonicalFormForTheLiteral(
      @Nonnull final String expression) {
    assertThat(plan(annotated, expression))
        .contains(CANONICAL_VALUE_EXACT)
        .contains(CANONICAL_CODE)
        .doesNotContain(CANONICALISATION);
    assertThat(plan(dataset, expression)).contains(CANONICALISATION);
  }

  @Nonnull
  Stream<String> comparisonPlanCases() {
    return Stream.of(
        "value.ofType(Quantity) = 1500 'mg'",
        "component.value.ofType(Quantity).where($this >= 0.5 'g').count()");
  }

  @Nonnull
  Stream<String> conversionCases() {
    // A stored quantity, a quantity literal parsed from text, a quantity parsed from text computed
    // per row, and a converted quantity that is then compared.
    return Stream.of(
        "value.ofType(Quantity).toQuantity('g')",
        "'1.0000001 \\'g\\''.toQuantity().toQuantity('mg')",
        "(value.ofType(Quantity).value.toString() + ' \\'' + value.ofType(Quantity).code + '\\'')"
            + ".toQuantity().toQuantity('g')",
        "value.ofType(Quantity).toQuantity('mg') = 1500 'mg'",
        "value.ofType(Quantity).toQuantity('mg') > 1 'g'",
        "value.ofType(Quantity).convertsToQuantity('mg')");
  }

  /**
   * A unit conversion stays within whole-stage code generation. The conversion reads its quantity
   * many times, and repeating the quantity's own computation at each read once produced methods
   * beyond the 64 KB limit, from which Spark falls back to interpreted execution (#2893). The
   * generated code must compile, and its largest method must stay within the size the JVM will
   * compile to native code (8000 bytes).
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("conversionCases")
  void unitConversionStaysWithinWholeStageCodegen(@Nonnull final String expression) {
    for (final Dataset<Row> resources : List.of(dataset, annotated)) {
      final List<ByteCodeStats> stages =
          CollectionConverters.asJava(
                  package$.MODULE$.codegenStringSeq(
                      result(resources, expression).queryExecution().executedPlan()))
              .stream()
              .map(Tuple3::_3)
              .toList();
      // A stage whose code fails to compile has no statistics, and a negative method size.
      assertThat(stages)
          .isNotEmpty()
          .allSatisfy(
              stats -> assertThat(stats.maxMethodCodeSize()).isBetween(0, MAX_METHOD_CODE_SIZE));
    }
  }

  /** Evaluates an expression over each resource, giving a dataset of its id and the result. */
  @Nonnull
  private Dataset<Row> result(
      @Nonnull final Dataset<Row> dataset, @Nonnull final String expression) {
    final DatasetEvaluator evaluator =
        DatasetEvaluatorBuilder.create(ResourceType.OBSERVATION, fhirEncoders.getContext())
            .withDataset(dataset)
            .build();
    final CollectionDataset result = evaluator.evaluate(PARSER.parse(expression)).toCanonical();
    // The value is read as a caller is given it, so that a stored decimal is its number.
    return result
        .getDataset()
        .select(
            functions.col(CollectionDataset.ID_COLUMN),
            result.getValue().getOutputColumn().getValue());
  }

  @Nonnull
  private String plan(@Nonnull final Dataset<Row> resources, @Nonnull final String expression) {
    return resources
        .select(
            SearchColumnBuilder.withDefaultRegistry(fhirEncoders.getContext())
                .fromExpression(ResourceType.OBSERVATION, expression)
                .alias("x"))
        .queryExecution()
        .optimizedPlan()
        .expressions()
        .mkString(",");
  }

  /**
   * Builds the fixtures, annotated or not, and writes them to Parquet, returning a reader over the
   * files, so that the engine reads stored files.
   */
  @Nonnull
  private PrunedSchemaReader stored(final boolean annotate) {
    final Dataset<Row> read =
        PofDatasets.fromJson(spark, fhirEncoders.getContext(), "Observation", OBSERVATIONS);
    final Dataset<Row> observations =
        annotate
            ? Annotator.of(
                    FhirDefinitionContext.of(fhirEncoders.getContext()),
                    SchemaConfiguration.builder().build())
                .annotate("Observation", read)
            : read;
    return PrunedSchemaReader.write(
        observations, tempDir.resolve(annotate ? "annotated" : "read").toString());
  }

  /**
   * Evaluates an expression over each resource in the dataset, returning one {@code id=value} entry
   * per resource.
   */
  @Nonnull
  private List<String> evaluate(
      @Nonnull final Dataset<Row> dataset, @Nonnull final String expression) {
    return result(dataset, expression).collectAsList().stream()
        .map(row -> row.getString(0) + "=" + Objects.toString(row.get(1)))
        .toList();
  }

  @Nonnull
  private static String quantity(
      @Nonnull final String value,
      @Nonnull final String unit,
      @Nonnull final String system,
      @Nonnull final String code) {
    return "{\"value\":"
        + value
        + ",\"unit\":\""
        + unit
        + "\",\"system\":\""
        + system
        + "\",\"code\":\""
        + code
        + "\"}";
  }

  @Nonnull
  private static String observation(
      @Nonnull final String id, @Nonnull final String valueQuantity, @Nonnull final String rest) {
    return "{\"resourceType\":\"Observation\",\"id\":\""
        + id
        + "\",\"status\":\"final\",\"code\":{\"text\":\"x\"},\"valueQuantity\":"
        + valueQuantity
        + rest
        + "}";
  }
}
