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
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.fhirpath.evaluation.CollectionDataset;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluator;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluatorBuilder;
import au.csiro.pathling.fhirpath.parser.Parser;
import au.csiro.pathling.io.source.DataSource;
import au.csiro.pathling.schema.SchemaConfiguration;
import au.csiro.pathling.search.SearchColumnBuilder;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.layout.AnnotatedDatasets;
import au.csiro.pathling.test.layout.PofDatasets;
import au.csiro.pathling.utilities.SystemDecimal;
import au.csiro.pathling.views.Column;
import au.csiro.pathling.views.FhirView;
import au.csiro.pathling.views.FhirViewExecutor;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.hl7.fhir.r4.model.DecimalType;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * The users of System.Decimal, {@code DECIMAL(38,8)}, beyond the operators: a view's output, the
 * text of a decimal, and unit conversion (ADR-0009). Each keeps the seventh and eighth fractional
 * digits.
 *
 * <p>The stored decimals have a nonzero seventh and eighth fractional digit: {@code
 * position.latitude = 1.12345678}, and {@code position.altitude = 1.123456789}, whose value is its
 * text rounded once to eight places, {@code 1.12345679}.
 *
 * @author Piotr Szul
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class SystemDecimalUsersTest {

  private static final Parser PARSER = new Parser();

  private static final List<String> LOCATIONS =
      List.of(
          "{\"resourceType\":\"Location\",\"id\":\"l1\","
              + "\"position\":{\"latitude\":1.12345678,\"longitude\":0,"
              + "\"altitude\":1.123456789}}");

  @Autowired SparkSession spark;

  @Autowired FhirEncoders fhirEncoders;

  @TempDir static Path tempDir;

  private Dataset<Row> locations;

  @BeforeAll
  void setUp() {
    locations =
        AnnotatedDatasets.stored(
            fhirEncoders.getContext(),
            "Location",
            PofDatasets.fromJson(spark, fhirEncoders.getContext(), "Location", LOCATIONS),
            Optional.of(SchemaConfiguration.builder().build()),
            tempDir.resolve("Location").toString());
  }

  @Nonnull
  Stream<Arguments> values() {
    return Stream.of(
        arguments("position.latitude", "1.12345678"),
        arguments("position.altitude", "1.12345679"),
        arguments("position.latitude + 0", "1.12345680"),
        arguments("'1.123456789'.toDecimal()", "1.12345679"),
        arguments("1.5 + 1", "2.50000000"));
  }

  /**
   * A stored decimal and a computed one are both System.Decimal, as {@code fhirPathToColumn} gives
   * them, and keep eight places.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("values")
  void aDecimalIsGivenAsSystemDecimal(
      @Nonnull final String expression, @Nonnull final String expected) {
    assertThat(select(expression).schema().apply("x").dataType()).isEqualTo(SystemDecimal.TYPE);
    assertThat(evaluate(expression)).containsExactly("l1=" + expected);
  }

  /**
   * A view outputs a decimal column, declared or not and stored or computed, as the text of its
   * System.Decimal number without trailing zeros (decision 76), so it keeps eight places. A stored
   * decimal's own text reaches views only with ticket 16, so {@code 1.123456789} is output as
   * {@code 1.12345679}.
   */
  @Test
  void aViewOutputsADecimalAsTheTextOfItsNumber() {
    final Dataset<Row> result =
        view(
            Column.singleBuilder("declared", "position.latitude").type("decimal").build(),
            Column.single("stored", "position.altitude"),
            Column.single("computed", "position.latitude + 0"),
            Column.single("literal", "1.5 + 1"));
    assertThat(result.schema().fields())
        .allSatisfy(field -> assertThat(field.dataType()).isEqualTo(DataTypes.StringType));
    assertThat(result.collectAsList())
        .singleElement()
        .hasToString("[1.12345678,1.12345679,1.1234568,2.5]");
  }

  /**
   * A view's decimal constant is System.Decimal, as a literal is: rounded once, half up, to eight
   * places, and empty where it has more than 30 integer digits. Arithmetic on it keeps the
   * precision that arithmetic on a literal of the same value keeps.
   */
  @Test
  void aViewConstantIsSystemDecimal() {
    final Dataset<Row> result =
        view(
            FhirView.ofResource("Location")
                .constant("c", new DecimalType("1.123456789"))
                .constant("h", new DecimalType("1.5"))
                .constant("big", new DecimalType("1234567890123456789012345678901"))
                .select(
                    columns(
                        Column.single("c", "%c"),
                        Column.single("c_equals", "%c = 1.12345679"),
                        Column.single("by_constant", "position.latitude / %h"),
                        Column.single("by_literal", "position.latitude / 1.5"),
                        Column.single("big", "%big"),
                        Column.single("big_exists", "%big.exists()")))
                .build());
    assertThat(result.collectAsList())
        .singleElement()
        .hasToString("[1.12345679,true,0.748971,0.748971,null,false]");
  }

  /**
   * A view's decimal constant whose exponent is far outside System.Decimal's range is
   * System.Decimal too, without work in proportion to the exponent: 0 where it is below the
   * smallest step, and empty where it is beyond the range.
   */
  @Test
  @Timeout(value = 30, threadMode = ThreadMode.SEPARATE_THREAD)
  void aViewConstantWithAnExtremeExponentIsSystemDecimal() {
    final Dataset<Row> result =
        view(
            FhirView.ofResource("Location")
                .constant("tiny", new DecimalType("1e-10000000"))
                .constant("huge", new DecimalType("1e2147483647"))
                .select(
                    columns(
                        Column.single("tiny", "%tiny"),
                        Column.single("tiny_is_zero", "%tiny = 0"),
                        Column.single("huge_exists", "%huge.exists()")))
                .build());
    assertThat(result.collectAsList()).singleElement().hasToString("[0,true,false]");
  }

  @Nonnull
  Stream<Arguments> extremeExponents() {
    return Stream.of(
        arguments("'1e-100000000'.toDecimal()", "0E-8"),
        arguments("'1e-2147483647'.toDecimal()", "0E-8"),
        arguments("'1e2147483647'.toDecimal()", "null"),
        arguments("'-1e2147483647'.toDecimal()", "null"),
        arguments("'0e2147483647'.toDecimal()", "null"));
  }

  /**
   * A string whose exponent is far outside System.Decimal's range converts as a stored decimal's
   * text is decoded, without work in proportion to the exponent: to 0 where it is below the
   * smallest step, and to nothing where it is beyond the range.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("extremeExponents")
  @Timeout(value = 30, threadMode = ThreadMode.SEPARATE_THREAD)
  void aStringWithAnExtremeExponentConvertsAsAStoredDecimalsText(
      @Nonnull final String expression, @Nonnull final String expected) {
    assertThat(evaluate(expression)).containsExactly("l1=" + expected);
  }

  @Nonnull
  Stream<Arguments> text() {
    return Stream.of(
        // A computed decimal is given without trailing zeros, as it was at six places.
        arguments("(1.5 + 1).toString()", "2.5"),
        arguments("(position.latitude + 0).toString()", "1.1234568"),
        arguments("(position.latitude * 1).toString()", "1.123457"),
        arguments("'1.123456789'.toDecimal().toString()", "1.12345679"),
        // A stored decimal is given as its stored text (decision 147).
        arguments("position.latitude.toString()", "1.12345678"),
        arguments("position.altitude.toString()", "1.123456789"),
        // A quantity converted from a computed decimal keeps its eight places.
        arguments("(1.5 + 1).toQuantity().toString()", "2.5 '1'"),
        arguments("(position.latitude + 0).toQuantity().toString()", "1.1234568 '1'"),
        arguments("(position.latitude + 0).toQuantity().value", "1.12345680"));
  }

  /** The text of a decimal keeps eight places, without trailing zeros. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("text")
  void theTextOfADecimalKeepsEightPlaces(
      @Nonnull final String expression, @Nonnull final String expected) {
    assertThat(evaluate(expression)).containsExactly("l1=" + expected);
  }

  @Nonnull
  Stream<Arguments> conversions() {
    return Stream.of(
        arguments("(123.456495 'mg').toQuantity('g').value", "0.12345650"),
        // The exact value is 0.3312092249999995. Rounded once to eight places it is 0.33120922;
        // rounded first to fifteen places, then to eight, it would be 0.33120923.
        arguments("(0.73019135 '[lb_av]').toQuantity('kg').value", "0.33120922"));
  }

  /** A converted value is System.Decimal, rounded once, half up, to eight places. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("conversions")
  void aConvertedValueIsRoundedOnceToEightPlaces(
      @Nonnull final String expression, @Nonnull final String expected) {
    assertThat(select(expression).schema().apply("x").dataType()).isEqualTo(SystemDecimal.TYPE);
    assertThat(evaluate(expression)).containsExactly("l1=" + expected);
  }

  /** Selects the column an expression builds over each resource. */
  @Nonnull
  private Dataset<Row> select(@Nonnull final String expression) {
    return locations.select(
        SearchColumnBuilder.withDefaultRegistry(fhirEncoders.getContext())
            .fromExpression(ResourceType.LOCATION, expression)
            .alias("x"));
  }

  /**
   * Evaluates an expression over each resource, returning one {@code id=value} entry per resource.
   */
  @Nonnull
  private List<String> evaluate(@Nonnull final String expression) {
    final DatasetEvaluator evaluator =
        DatasetEvaluatorBuilder.create(ResourceType.LOCATION, fhirEncoders.getContext())
            .withDataset(locations)
            .build();
    final CollectionDataset result = evaluator.evaluate(PARSER.parse(expression)).toCanonical();
    return result
        .getDataset()
        .select(
            functions.col(CollectionDataset.ID_COLUMN),
            result.getValue().getOutputColumn().getValue())
        .collectAsList()
        .stream()
        .map(row -> row.getString(0) + "=" + Objects.toString(row.get(1)))
        .toList();
  }

  /** Runs a view of the given columns over the locations. */
  @Nonnull
  private Dataset<Row> view(@Nonnull final Column... selected) {
    return view(FhirView.ofResource("Location").select(columns(selected)).build());
  }

  /** Runs a view over the locations. */
  @Nonnull
  private Dataset<Row> view(@Nonnull final FhirView view) {
    final DataSource source =
        new DataSource() {
          @Nonnull
          @Override
          public Dataset<Row> read(@Nullable final String resourceCode) {
            return locations;
          }

          @Nonnull
          @Override
          public Set<String> getResourceTypes() {
            return Set.of("Location");
          }
        };
    return new FhirViewExecutor(fhirEncoders.getContext(), source).buildQuery(view);
  }
}
