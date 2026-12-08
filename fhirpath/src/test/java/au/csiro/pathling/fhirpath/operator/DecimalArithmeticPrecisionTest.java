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

package au.csiro.pathling.fhirpath.operator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.fhirpath.evaluation.CollectionDataset;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluator;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluatorBuilder;
import au.csiro.pathling.fhirpath.parser.Parser;
import au.csiro.pathling.schema.SchemaConfiguration;
import au.csiro.pathling.search.SearchColumnBuilder;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.layout.AnnotatedDatasets;
import au.csiro.pathling.test.layout.PofDatasets;
import au.csiro.pathling.utilities.SystemDecimal;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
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

/**
 * Pins the precision of decimal arithmetic (FR-014, research R13, ADR-0009). Arithmetic uses
 * Spark's decimal operators, and every result is System.Decimal, {@code DECIMAL(38,8)}. Every
 * decimal operand is System.Decimal, and an integer operand of decimal arithmetic is converted to
 * it, so each operator keeps one precision whatever the kind of its operands: {@code +} and {@code
 * -} keep seven fractional digits, {@code *} and {@code /} six, rounded half away from zero, and
 * {@code mod} eight. The division of two integers converts only the numerator, and keeps eight.
 * This is a documented deviation from FHIRPath, which requires eight digits, until #3050 makes
 * arithmetic exact.
 *
 * <p>The operands have a nonzero seventh and eighth fractional digit: the stored decimals {@code x
 * = position.latitude = 1.12345678} and {@code y = position.longitude = -1.12345675}, whose eighth
 * digit is a tie for seven places. Each operator is applied with each kind of right operand (a
 * stored decimal, a computed decimal, a decimal literal and an integer) after {@code x}, and with
 * each kind of left operand before {@code x}.
 *
 * @author Piotr Szul
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class DecimalArithmeticPrecisionTest {

  private static final Parser PARSER = new Parser();

  private static final List<String> LOCATIONS =
      List.of(
          "{\"resourceType\":\"Location\",\"id\":\"l1\","
              + "\"position\":{\"latitude\":1.12345678,\"longitude\":-1.12345675}}");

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
  Stream<Arguments> arithmetic() {
    return Stream.of(
        // Addition keeps seven fractional digits.
        arguments("position.latitude + position.longitude", "0E-8"),
        arguments("position.latitude + '0.7'.toDecimal()", "1.82345680"),
        arguments("position.latitude + 0.7", "1.82345680"),
        arguments("position.latitude + 2", "3.12345680"),
        arguments("'2.5'.toDecimal() + position.latitude", "3.62345680"),
        arguments("2.5 + position.latitude", "3.62345680"),
        arguments("2 + position.latitude", "3.12345680"),
        arguments("position.latitude + 0", "1.12345680"),
        // An eighth digit that is a tie rounds away from zero.
        arguments("position.longitude + 2", "0.87654330"),
        // A literal's eighth digit is lost too (ADR-0009, decision D1).
        arguments("0.00000001 + 0", "0E-8"),
        // Subtraction keeps seven fractional digits.
        arguments("position.latitude - position.longitude", "2.24691350"),
        arguments("position.latitude - '0.7'.toDecimal()", "0.42345680"),
        arguments("position.latitude - 0.7", "0.42345680"),
        arguments("position.latitude - 2", "-0.87654320"),
        arguments("'2.5'.toDecimal() - position.latitude", "1.37654320"),
        arguments("2.5 - position.latitude", "1.37654320"),
        arguments("2 - position.latitude", "0.87654320"),
        arguments("position.longitude - 2", "-3.12345680"),
        // Multiplication keeps six fractional digits.
        arguments("position.latitude * position.longitude", "-1.26215500"),
        arguments("position.latitude * '0.7'.toDecimal()", "0.78642000"),
        arguments("position.latitude * 0.7", "0.78642000"),
        arguments("position.latitude * 2", "2.24691400"),
        arguments("'2.5'.toDecimal() * position.latitude", "2.80864200"),
        arguments("2.5 * position.latitude", "2.80864200"),
        arguments("2 * position.latitude", "2.24691400"),
        arguments("position.latitude * 1", "1.12345700"),
        arguments("position.longitude * 2", "-2.24691400"),
        // Division keeps six fractional digits, whatever the kind of the divisor.
        arguments("position.latitude / position.longitude", "-1.00000000"),
        arguments("position.latitude / '0.7'.toDecimal()", "1.60493800"),
        arguments("position.latitude / 0.7", "1.60493800"),
        arguments("position.latitude / 2", "0.56172800"),
        arguments("'2.5'.toDecimal() / position.latitude", "2.22527500"),
        arguments("2.5 / position.latitude", "2.22527500"),
        arguments("2 / position.latitude", "1.78022000"),
        arguments("position.longitude / 2", "-0.56172800"),
        arguments("1.2 / 1.8", "0.66666700"),
        // The division of two integers converts only the numerator, and keeps eight digits.
        arguments("1 / 3", "0.33333333"),
        arguments("10 / 4", "2.50000000"),
        arguments("2 / 3", "0.66666667"),
        arguments("(-2) / 3", "-0.66666667"),
        // The modulus keeps eight fractional digits, with the sign of the dividend.
        arguments("position.latitude mod position.longitude", "3E-8"),
        arguments("position.latitude mod '0.7'.toDecimal()", "0.42345678"),
        arguments("position.latitude mod 0.7", "0.42345678"),
        arguments("position.latitude mod 2", "1.12345678"),
        arguments("'2.5'.toDecimal() mod position.latitude", "0.25308644"),
        arguments("2.5 mod position.latitude", "0.25308644"),
        arguments("2 mod position.latitude", "0.87654322"),
        arguments("position.longitude mod 2", "-1.12345675"));
  }

  /** Each operator gives System.Decimal, at the precision R13 documents for it. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("arithmetic")
  void arithmeticKeepsTheDocumentedPrecision(
      @Nonnull final String expression, @Nonnull final String expected) {
    assertThat(select(expression).schema().apply("x").dataType()).isEqualTo(SystemDecimal.TYPE);
    assertThat(evaluate(expression)).containsExactly("l1=" + expected);
  }

  @Nonnull
  Stream<Arguments> identities() {
    return Stream.of(
        // A result keeps fewer digits than its operand, so an identity does not hold for it.
        arguments("position.latitude + 0 = position.latitude", "false"),
        arguments("position.latitude - 0.0 = position.latitude", "false"),
        arguments("position.latitude * 1 = position.latitude", "false"),
        arguments("position.latitude / 1.0 = position.latitude", "false"),
        // The modulus keeps every digit.
        arguments("position.latitude mod 2 = position.latitude", "true"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("identities")
  void anIdentityHoldsOnlyWhereEveryDigitIsKept(
      @Nonnull final String expression, @Nonnull final String expected) {
    assertThat(evaluate(expression)).containsExactly("l1=" + expected);
  }

  @Nonnull
  Stream<Arguments> unaryMinus() {
    final String widest = "123456789012345678901234567890.12345678";
    return Stream.of(
        // Unary minus keeps every digit of a value of up to 34 significant digits.
        arguments("-position.latitude", "-1.12345678"),
        arguments("-(12345678901234567890123456.12345678)", "-12345678901234567890123456.12345678"),
        // Spark negates a decimal at 34 significant digits, rounded half away from zero, so a
        // value with more loses its last digits.
        arguments(
            "-(1234567890123456789012345678.12345678)", "-1234567890123456789012345678.12345700"),
        arguments("-(" + widest + ")", "-123456789012345678901234567890.12350000"),
        arguments("-(-(" + widest + "))", "123456789012345678901234567890.12350000"),
        // Subtraction from zero keeps seven fractional digits, as any subtraction does, so it
        // agrees with unary minus on neither value.
        arguments("0 - " + widest, "-123456789012345678901234567890.12345680"),
        arguments("-(" + widest + ") = 0 - " + widest, "false"),
        arguments("0 - position.latitude", "-1.12345680"),
        arguments("-position.latitude = 0 - position.latitude", "false"));
  }

  /**
   * Unary minus is exact up to 34 significant digits, and rounds a value with more to 34, where
   * subtraction from zero keeps seven fractional digits. Both are precision limits of Spark's
   * decimal arithmetic, which #3050 removes.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("unaryMinus")
  void unaryMinusKeepsThirtyFourSignificantDigits(
      @Nonnull final String expression, @Nonnull final String expected) {
    assertThat(evaluate(expression)).containsExactly("l1=" + expected);
  }

  @Nonnull
  Stream<Arguments> outOfRange() {
    return Stream.of(
        arguments("999999999999999999999999999999.5 + 0.5", "null"),
        arguments("-999999999999999999999999999999.5 - 0.5", "null"),
        arguments("100000000000000000000000000000.0 * 10", "null"),
        arguments("100000000000000000000000000000.0 / 0.1", "null"),
        // The largest value System.Decimal holds is in range.
        arguments(
            "999999999999999999999999999998.5 + 0.5", "999999999999999999999999999999.00000000"));
  }

  /** A result of {@code 1e30} or more is beyond System.Decimal, and is empty. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("outOfRange")
  void aResultBeyondSystemDecimalIsEmpty(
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
}
