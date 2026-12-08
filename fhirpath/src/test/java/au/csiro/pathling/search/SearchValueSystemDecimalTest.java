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

package au.csiro.pathling.search;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.when;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.datasource.DatasetDataSource;
import au.csiro.pathling.test.datasource.PrunedSchemaReader;
import au.csiro.pathling.test.layout.PofDatasets;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.hl7.fhir.r4.model.Enumerations.SearchParamType;
import org.hl7.fhir.r4.model.SearchParameter;
import org.junit.jupiter.api.BeforeAll;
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
 * Tests that a number or quantity search takes its search value as the engine's System.Decimal
 * holds it, as it takes the element (owner, 2026-11-12, decision 153): a value with more than six
 * fractional digits is rounded to six, its implicit range is that of the rounded value, and a value
 * outside the System.Decimal's range is not available, so it matches nothing, under {@code ne} too.
 * A search on an integer element rounds its search value too, before it applies the integer rule. A
 * quantity search value with the UCUM system is the exception: it is canonicalised at the eight
 * fractional digits of the numeric annotation (FR-008), as a stored quantity is.
 *
 * <p>A search value, like a stored decimal, is decoded through the numeric annotation, so one with
 * more integer digits than the annotation holds is not available either. The fixtures include
 * values with the 30 integer digits a stored decimal decodes to and six fractional digits, so that
 * a comparison with a search value, or with the boundary of its implicit range, that Spark widened
 * beyond the System.Decimal's scale would lose it, and values with 32 integer digits, which neither
 * a stored decimal nor a search value has.
 *
 * @author Piotr Szul
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class SearchValueSystemDecimalTest {

  private static final String UCUM = "http://unitsofmeasure.org";

  /**
   * A value with 32 integer digits, more than a stored decimal or a search value decodes to, and
   * six fractional digits.
   */
  private static final String WIDEST = "12345678901234567890123456789012.123456";

  /**
   * A value with as many integer digits as a stored decimal decodes to, through the numeric
   * annotation, and six fractional digits.
   */
  private static final String WIDEST_STORED = "123456789012345678901234567890.123456";

  /** The largest value a stored decimal decodes to. */
  private static final String LARGEST_STORED = "999999999999999999999999999999.999999";

  /** A value with more integer digits than a stored decimal decodes to. */
  private static final String BEYOND_STORED = "1234567890123456789012345678901";

  private static final List<String> OBSERVATIONS =
      List.of(
          observation("d1", "1.5"),
          observation("d2", "1"),
          observation("d3", "0"),
          observation("d4", "1"),
          observation("d5", "1"));

  private final SearchParameterRegistry registry =
      SearchParameterRegistry.fromSearchParameters(
          List.of(
              parameter("value-number", SearchParamType.NUMBER, "Observation.valueQuantity.value"),
              parameter(
                  "value-quantity", SearchParamType.QUANTITY, "Observation.value.ofType(Quantity)"),
              parameter(
                  "value-integer", SearchParamType.NUMBER, "Observation.value.ofType(integer)"),
              parameter(
                  "component-number",
                  SearchParamType.NUMBER,
                  "Observation.component.valueQuantity.value")));

  @Autowired SparkSession spark;

  @Autowired FhirEncoders encoders;

  @TempDir static Path tempDir;

  private Dataset<Row> dataset;

  private Dataset<Row> integers;

  private Dataset<Row> edges;

  private Dataset<Row> components;

  private Dataset<Row> stored;

  @BeforeAll
  void setUp() {
    // The stored texts are set directly, as JSON ingest would store them through a double. d2 has
    // more fractional digits than the System.Decimal holds, and is 0 there; d5 has more integer
    // digits, and has no value there.
    final Column text =
        when(col("id").equalTo("d2"), lit("0.0000002"))
            .when(col("id").equalTo("d4"), lit(WIDEST))
            .when(col("id").equalTo("d5"), lit("1.0E33"))
            .otherwise(col("valueQuantity.value"));
    final Dataset<Row> observations =
        PofDatasets.fromJson(spark, encoders.getContext(), "Observation", OBSERVATIONS)
            .withColumn("valueQuantity", col("valueQuantity").withField("value", text));
    dataset =
        PrunedSchemaReader.write(observations, tempDir.resolve("Observation").toString()).read();
    integers =
        PrunedSchemaReader.write(
                PofDatasets.fromJson(
                    spark,
                    encoders.getContext(),
                    "Observation",
                    List.of(
                        integerObservation("i1", 1),
                        integerObservation("i2", 2),
                        integerObservation("i3", 10),
                        integerObservation("i4", 14))),
                tempDir.resolve("integers").toString())
            .read();
    // e1 is the largest value the System.Decimal holds, which has more integer digits than a stored
    // decimal decodes to, and e2 is close below a power of ten.
    final Column edgeText =
        when(col("id").equalTo("e1"), lit("99999999999999999999999999999999.999999"))
            .when(col("id").equalTo("e2"), lit("999999999999999.999999"))
            .when(col("id").equalTo("e3"), lit("1000000000000000"))
            .otherwise(lit("1000"));
    edges =
        PrunedSchemaReader.write(
                PofDatasets.fromJson(
                        spark,
                        encoders.getContext(),
                        "Observation",
                        List.of(
                            observation("e1", "1"),
                            observation("e2", "1"),
                            observation("e3", "1"),
                            observation("e4", "1")))
                    .withColumn("valueQuantity", col("valueQuantity").withField("value", edgeText)),
                tempDir.resolve("edges").toString())
            .read();
    components =
        PrunedSchemaReader.write(
                PofDatasets.fromJson(
                    spark,
                    encoders.getContext(),
                    "Observation",
                    List.of(
                        componentObservation("c1", "1.0000001", "5"),
                        componentObservation("c2", "3"))),
                tempDir.resolve("components").toString())
            .read();
    // s1 and s2 are at the edge of the range of a stored decimal, and s3 is a value that a search
    // value with more than eight fractional digits rounds to twice.
    final Column storedText =
        when(col("id").equalTo("s1"), lit(LARGEST_STORED))
            .when(col("id").equalTo("s2"), lit(WIDEST_STORED))
            .when(col("id").equalTo("s3"), lit("0.123457"))
            .otherwise(lit("1"));
    stored =
        PrunedSchemaReader.write(
                PofDatasets.fromJson(
                        spark,
                        encoders.getContext(),
                        "Observation",
                        List.of(
                            observation("s1", "1"),
                            observation("s2", "1"),
                            observation("s3", "1"),
                            observation("s4", "1")))
                    .withColumn(
                        "valueQuantity", col("valueQuantity").withField("value", storedText)),
                tempDir.resolve("stored").toString())
            .read();
  }

  @Nonnull
  Stream<Arguments> numberCases() {
    return Stream.of(
        // Up to eight fractional digits: unchanged, with the range of the value.
        arguments("eq0.0000002", List.of("d2")),
        arguments("eq2e-7", List.of("d2")),
        arguments("ne0.0000002", List.of("d1", "d3")),
        arguments("gt0.0000002", List.of("d1")),
        arguments("ge0.0000004", List.of("d1")),
        arguments("lt0.0000006", List.of("d2", "d3")),
        arguments("le0.0000004", List.of("d2", "d3")),
        // Fewer fractional digits: a wider range.
        arguments("eq0", List.of("d2", "d3")),
        arguments("eq1.5", List.of("d1")),
        // Outside the System.Decimal's range: not available, so nothing matches.
        arguments("eq1E40", List.of()),
        arguments("ne1E40", List.of()),
        arguments("gt1E40", List.of()),
        arguments("lt1E40", List.of()),
        // A value with 32 integer digits has more integer digits than a search value
        // decodes to, so it is not available, and nothing matches.
        arguments("eq" + WIDEST, List.of()),
        arguments("eq" + WIDEST + "4", List.of()),
        arguments("ne" + WIDEST, List.of()),
        arguments("ge" + WIDEST, List.of()),
        arguments("gt12345678901234567890123456789012.1234554", List.of()),
        arguments("lt" + WIDEST, List.of()));
  }

  @ParameterizedTest(name = "value-number={0}")
  @MethodSource("numberCases")
  void numberSearchTakesTheSearchValueAsTheSystemDecimal(
      @Nonnull final String searchValue, @Nonnull final List<String> expectedIds) {
    assertThat(search("value-number", searchValue))
        .containsExactlyInAnyOrderElementsOf(expectedIds);
  }

  @Nonnull
  Stream<Arguments> quantityCases() {
    return Stream.of(
        // With the UCUM system, the value is canonicalised at eight fractional digits, so it is
        // exactly 0.0000002 g, as d2 is, and not the 0 g of d3.
        arguments("eq0.0000002|" + UCUM + "|g", List.of("d2")),
        // The value is rounded as it is written, before it is canonicalised, so 0.0002 mg is
        // exactly 0.0000002 g, as d2 is.
        arguments("eq0.0002|" + UCUM + "|mg", List.of("d2")),
        arguments("gt0.0000002|" + UCUM + "|g", List.of("d1")),
        // Without a system, the value is matched with the range of the value.
        arguments("eq0.0000002||g", List.of("d2")),
        arguments("lt0.0000006||g", List.of("d2", "d3")),
        // Outside the System.Decimal's range: not available, so nothing matches.
        arguments("eq1E40|" + UCUM + "|g", List.of()),
        arguments("ne1E40|" + UCUM + "|g", List.of()),
        arguments("gt1E40||g", List.of()),
        arguments("ne1E40||g", List.of()),
        // A value with 32 integer digits, canonicalised and not, is not available.
        arguments("eq" + WIDEST + "|" + UCUM + "|g", List.of()),
        arguments("eq" + WIDEST + "||g", List.of()),
        arguments("ge" + WIDEST + "4||g", List.of()));
  }

  @ParameterizedTest(name = "value-quantity={0}")
  @MethodSource("quantityCases")
  void quantitySearchCanonicalisesAUcumValueAtEightPlacesAndRoundsAnyOtherToTheSystemDecimal(
      @Nonnull final String searchValue, @Nonnull final List<String> expectedIds) {
    assertThat(search("value-quantity", searchValue))
        .containsExactlyInAnyOrderElementsOf(expectedIds);
  }

  @Nonnull
  Stream<Arguments> extremeExponentCases() {
    return Stream.of(
        // A value below the System.Decimal's smallest step is 0, whatever its exponent.
        arguments("value-number", "eq1e-100000000", List.of("d3")),
        arguments("value-number", "eq-1e-2147483647", List.of("d3")),
        arguments("value-quantity", "eq1e-100000000|" + UCUM + "|g", List.of("d3")),
        arguments("value-quantity", "eq1e-100000000||g", List.of("d3")),
        // A value beyond the System.Decimal's range is not available, so nothing matches, under ne
        // too.
        arguments("value-number", "eq1e2147483647", List.of()),
        arguments("value-number", "ne1e2147483647", List.of()),
        arguments("value-number", "gt-1e2147483647", List.of()),
        arguments("value-quantity", "eq1e2147483647|" + UCUM + "|g", List.of()),
        arguments("value-quantity", "ne1e2147483647||g", List.of()));
  }

  /**
   * A search value whose exponent is far outside the System.Decimal's range is taken as the
   * System.Decimal holds it, as any other is, without work in proportion to the exponent.
   */
  @ParameterizedTest(name = "{0}={1}")
  @MethodSource("extremeExponentCases")
  @Timeout(value = 30, threadMode = ThreadMode.SEPARATE_THREAD)
  void searchTakesASearchValueWithAnExtremeExponentAsTheSystemDecimal(
      @Nonnull final String code,
      @Nonnull final String searchValue,
      @Nonnull final List<String> expectedIds) {
    assertThat(search(code, searchValue)).containsExactlyInAnyOrderElementsOf(expectedIds);
  }

  @Nonnull
  Stream<Arguments> integerCases() {
    return Stream.of(
        arguments("eq1", List.of("i1")),
        // The integer rule is exact: the implicit range of 1e1, [5, 15), would find 14 too.
        arguments("eq1e1", List.of("i3")),
        // Taken at eight fractional digits: 1.0000001 and 1.0000005 keep their seventh digit, so no
        // integer equals either.
        arguments("eq1.0000001", List.of()),
        arguments("ne1.0000001", List.of("i1", "i2", "i3", "i4")),
        arguments("eq1.0000005", List.of()),
        arguments("ne1.0000005", List.of("i1", "i2", "i3", "i4")),
        arguments("gt1.0000001", List.of("i2", "i3", "i4")),
        // Close to an integer: 2.0000004 is above 2, and 1.9999996 below it.
        arguments("ge2.0000004", List.of("i3", "i4")),
        arguments("le1.9999996", List.of("i1")),
        // Outside the System.Decimal's range: not available, so nothing matches.
        arguments("eq1E40", List.of()),
        arguments("ne1E40", List.of()),
        arguments("lt1E40", List.of()));
  }

  @ParameterizedTest(name = "value-integer={0}")
  @MethodSource("integerCases")
  void integerSearchTakesTheSearchValueAsTheSystemDecimal(
      @Nonnull final String searchValue, @Nonnull final List<String> expectedIds) {
    assertThat(search(integers, "value-integer", searchValue))
        .containsExactlyInAnyOrderElementsOf(expectedIds);
  }

  @Nonnull
  Stream<Arguments> edgeCases() {
    return Stream.of(
        // The largest value of DECIMAL(38,6) has more integer digits than a stored decimal
        // or a search value decodes to, so neither is available.
        arguments("eq99999999999999999999999999999999.999999", List.of()),
        arguments("ne99999999999999999999999999999999.999999", List.of()),
        arguments("eq99999999999999999999999999999999.99999", List.of()),
        arguments("ge99999999999999999999999999999999.99999", List.of()),
        // Close below a power of ten: the range is [999999999999999.9999985, 1E15 + 0.0000005),
        // which does not reach 1E15.
        arguments("eq999999999999999.999999", List.of("e2")),
        arguments("eq1000000000000000", List.of("e2", "e3")),
        // A search value with a negative scale.
        arguments("gt1E3", List.of("e2", "e3")),
        arguments("ge1E3", List.of("e2", "e3", "e4")),
        arguments("eq1E3", List.of("e4")));
  }

  @ParameterizedTest(name = "value-number={0}")
  @MethodSource("edgeCases")
  void numberSearchMatchesAtTheEdgesOfTheSystemDecimal(
      @Nonnull final String searchValue, @Nonnull final List<String> expectedIds) {
    assertThat(search(edges, "value-number", searchValue))
        .containsExactlyInAnyOrderElementsOf(expectedIds);
  }

  @Nonnull
  Stream<Arguments> storedRangeCases() {
    return Stream.of(
        // The largest value a stored decimal decodes to.
        arguments("value-number", "eq" + LARGEST_STORED, List.of("s1")),
        arguments("value-number", "ne" + LARGEST_STORED, List.of("s2", "s3", "s4")),
        arguments("value-number", "ge999999999999999999999999999999.99999", List.of("s1")),
        // The widest value, against a search value and range boundaries of its own scale and more.
        arguments("value-number", "eq" + WIDEST_STORED, List.of("s2")),
        arguments("value-number", "eq" + WIDEST_STORED + "4", List.of()),
        arguments("value-number", "ne" + WIDEST_STORED, List.of("s1", "s3", "s4")),
        arguments("value-number", "gt123456789012345678901234567890.1234554", List.of("s1", "s2")),
        arguments("value-number", "lt" + WIDEST_STORED, List.of("s3", "s4")),
        arguments("value-quantity", "eq" + WIDEST_STORED + "||g", List.of("s2")),
        arguments("value-quantity", "eq" + WIDEST_STORED + "|" + UCUM + "|g", List.of("s2")),
        // A search value is rounded once, to eight fractional digits, as a stored decimal's text
        // is:
        // 0.123456495 is 0.12345650, whose range does not reach the stored 0.123457.
        arguments("value-number", "eq0.123456495", List.of()),
        arguments("value-number", "eq0.1234565", List.of()),
        // More integer digits than a stored decimal decodes to: not available, so nothing
        // matches, under ne too.
        arguments("value-number", "eq" + BEYOND_STORED, List.of()),
        arguments("value-number", "ne" + BEYOND_STORED, List.of()),
        arguments("value-number", "lt" + BEYOND_STORED, List.of()),
        arguments("value-quantity", "ne" + BEYOND_STORED + "||g", List.of()));
  }

  @ParameterizedTest(name = "{0}={1}")
  @MethodSource("storedRangeCases")
  void searchMatchesAtTheEdgesOfTheRangeOfAStoredDecimal(
      @Nonnull final String code,
      @Nonnull final String searchValue,
      @Nonnull final List<String> expectedIds) {
    assertThat(search(stored, code, searchValue)).containsExactlyInAnyOrderElementsOf(expectedIds);
  }

  @Nonnull
  Stream<Arguments> componentCases() {
    return Stream.of(
        arguments("eq1", List.of("c1")),
        arguments("eq1.0000001", List.of("c1")),
        arguments("gt4", List.of("c1")),
        arguments("eq3", List.of("c2")),
        arguments("lt1.0000004", List.of("c1")),
        arguments("eq1E40", List.of()));
  }

  @ParameterizedTest(name = "component-number={0}")
  @MethodSource("componentCases")
  void numberSearchOverARepeatingDecimalTakesTheSearchValueAsTheSystemDecimal(
      @Nonnull final String searchValue, @Nonnull final List<String> expectedIds) {
    assertThat(search(components, "component-number", searchValue))
        .containsExactlyInAnyOrderElementsOf(expectedIds);
  }

  /** The ids of the Observations a search finds. */
  @Nonnull
  private List<String> search(@Nonnull final String code, @Nonnull final String searchValue) {
    return search(dataset, code, searchValue);
  }

  /** The ids of the Observations in some data that a search finds. */
  @Nonnull
  private List<String> search(
      @Nonnull final Dataset<Row> data,
      @Nonnull final String code,
      @Nonnull final String searchValue) {
    final FhirSearchExecutor executor =
        FhirSearchExecutor.withRegistry(
            encoders.getContext(), new DatasetDataSource(Map.of("Observation", data)), registry);
    return executor
        .execute(
            ResourceType.OBSERVATION, FhirSearch.builder().criterion(code, searchValue).build())
        .select("id")
        .collectAsList()
        .stream()
        .map(row -> row.getString(0))
        .toList();
  }

  @Nonnull
  private static SearchParameter parameter(
      @Nonnull final String code,
      @Nonnull final SearchParamType type,
      @Nonnull final String expression) {
    final SearchParameter parameter = new SearchParameter();
    parameter.setCode(code);
    parameter.setType(type);
    parameter.addBase("Observation");
    parameter.setExpression(expression);
    return parameter;
  }

  @Nonnull
  private static String componentObservation(
      @Nonnull final String id, @Nonnull final String... values) {
    return "{\"resourceType\":\"Observation\",\"id\":\""
        + id
        + "\",\"status\":\"final\",\"code\":{\"text\":\"x\"},\"component\":["
        + String.join(
            ",",
            Stream.of(values)
                .map(
                    value ->
                        "{\"code\":{\"text\":\"c\"},\"valueQuantity\":{\"value\":" + value + "}}")
                .toList())
        + "]}";
  }

  @Nonnull
  private static String integerObservation(@Nonnull final String id, final int value) {
    return "{\"resourceType\":\"Observation\",\"id\":\""
        + id
        + "\",\"status\":\"final\",\"code\":{\"text\":\"x\"},\"valueInteger\":"
        + value
        + "}";
  }

  @Nonnull
  private static String observation(@Nonnull final String id, @Nonnull final String value) {
    return "{\"resourceType\":\"Observation\",\"id\":\""
        + id
        + "\",\"status\":\"final\",\"code\":{\"text\":\"x\"},\"valueQuantity\":{\"value\":"
        + value
        + ",\"unit\":\"g\",\"system\":\""
        + UCUM
        + "\",\"code\":\"g\"}}";
  }
}
