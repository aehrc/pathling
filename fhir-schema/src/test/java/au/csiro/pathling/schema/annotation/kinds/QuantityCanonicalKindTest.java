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

package au.csiro.pathling.schema.annotation.kinds;

import static au.csiro.pathling.schema.LayoutFields.CANONICAL_CODE_ANNOTATION;
import static au.csiro.pathling.schema.LayoutFields.CANONICAL_VALUE_EXACT_ANNOTATION;
import static au.csiro.pathling.schema.LayoutFields.START_ANNOTATION;
import static au.csiro.pathling.schema.annotation.kinds.QuantityCanonicalKind.CALENDAR_DURATION_SYSTEM;
import static au.csiro.pathling.schema.annotation.kinds.QuantityCanonicalKind.EXACT_VALUE_TYPE;
import static au.csiro.pathling.schema.annotation.kinds.QuantityCanonicalKind.UCUM_SYSTEM;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.struct;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.schema.unit.CanonicalQuantity;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests the canonical form of a quantity, and the exact value of the canonical annotation, which
 * keeps at most 38 digits, and the computed annotations of a stored quantity.
 *
 * @author Piotr Szul
 */
class QuantityCanonicalKindTest {

  @Nullable private static SparkSession spark;

  @BeforeAll
  static void startSpark() {
    spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("fhir-schema-testing")
            .config("spark.driver.bindAddress", "localhost")
            .config("spark.driver.host", "localhost")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    Objects.requireNonNull(spark).stop();
  }

  @Test
  void keepsValueThatFits() {
    final Row value = exactValue("1.25");
    assertEquals(new BigDecimal("125"), value.get(0));
    assertEquals(2, value.getInt(1));
  }

  @Test
  void dropsFractionalDigitsBeyondTheMaximum() {
    final Row value = exactValue("0." + "1".repeat(39));
    assertEquals(new BigDecimal("1".repeat(38)), value.get(0));
    assertEquals(38, value.getInt(1));
  }

  @Test
  void roundingThatCarriesStaysWithinTheMaximum() {
    // Rounding 39 nines to 38 digits carries into a new integer digit, and leaves only zeros after
    // it, which are removed.
    final Row value = exactValue("0." + "9".repeat(39));
    assertEquals(new BigDecimal("1"), value.get(0));
    assertEquals(0, value.getInt(1));
  }

  @Test
  void roundingThatCarriesFromIntegerDigitsStaysWithinTheMaximum() {
    // The zeros before the decimal point are kept, so that the scale is not negative.
    final Row value = exactValue("9." + "9".repeat(38));
    assertEquals(new BigDecimal("10"), value.get(0));
    assertEquals(0, value.getInt(1));
  }

  @Test
  void hasNoValueWhereIntegerDigitsAreTooMany() {
    assertNull(QuantityCanonicalKind.toExact(canonical("9".repeat(39))));
  }

  @Test
  void hasNoValueWhereRoundingCarriesBeyondTheIntegerDigits() {
    assertNull(QuantityCanonicalKind.toExact(canonical("9".repeat(38) + ".9")));
  }

  @Nonnull
  private static Row exactValue(@Nonnull final String value) {
    final CanonicalQuantity exact = QuantityCanonicalKind.toExact(canonical(value));
    assertEquals("m", exact.getCode());
    return QuantityCanonicalKind.toValueExactRow(exact);
  }

  @Test
  void theScaleIsNeverNegative() {
    // A value with trailing zeros before its decimal point is not given a negative scale.
    final Row value = exactValue("7.25E+4");
    assertEquals(new BigDecimal("72500"), value.get(0));
    assertEquals(0, value.getInt(1));
  }

  @Nonnull
  private static CanonicalQuantity canonical(@Nonnull final String value) {
    return new CanonicalQuantity(new BigDecimal(value), "m");
  }

  @Test
  void aUcumQuantityIsCanonicalised() {
    final CanonicalQuantity canonical =
        QuantityCanonicalKind.canonicalOf(new BigDecimal("1500"), UCUM_SYSTEM, "mg");
    assertEquals(0, new BigDecimal("1.5").compareTo(canonical.getValue()));
    assertEquals("g", canonical.getCode());
  }

  @Test
  void aDefiniteCalendarDurationIsCanonicalisedFromItsUcumEquivalent() {
    final CanonicalQuantity canonical =
        QuantityCanonicalKind.canonicalOf(
            new BigDecimal("2"), CALENDAR_DURATION_SYSTEM, "millisecond");
    assertEquals(0, new BigDecimal("0.002").compareTo(canonical.getValue()));
    assertEquals("s", canonical.getCode());
  }

  @Test
  void aQuantityOutsideUcumHasNoCanonicalForm() {
    // A calendar month has no fixed length.
    assertNull(
        QuantityCanonicalKind.canonicalOf(BigDecimal.ONE, CALENDAR_DURATION_SYSTEM, "month"));
    assertNull(QuantityCanonicalKind.canonicalOf(BigDecimal.ONE, "http://example.org", "mg"));
    assertNull(QuantityCanonicalKind.canonicalOf(BigDecimal.ONE, null, "mg"));
    assertNull(QuantityCanonicalKind.canonicalOf(null, UCUM_SYSTEM, "mg"));
  }

  /**
   * A quantity whose value is not a decimal, or whose unit UCUM does not know, has null
   * annotations, and computing them does not throw (FR-015.4).
   */
  @Test
  void anInvalidValueOrAnUnknownUnitGivesNullAnnotations() {
    assertNull(QuantityCanonicalKind.codeOf("abc", UCUM_SYSTEM, "mg"));
    assertNull(QuantityCanonicalKind.valueExactOf("abc", UCUM_SYSTEM, "mg"));
    for (final String unit : List.of("notaunit", "[", "mg/{")) {
      assertNull(QuantityCanonicalKind.codeOf("1.5", UCUM_SYSTEM, unit), unit);
      assertNull(QuantityCanonicalKind.valueExactOf("1.5", UCUM_SYSTEM, unit), unit);
    }
  }

  @Test
  void aStoredValueIsParsedWithEveryDigit() {
    assertEquals(new BigDecimal("1.50"), QuantityCanonicalKind.parseValue(" 1.50 "));
    assertNull(QuantityCanonicalKind.parseValue("one"));
    assertNull(QuantityCanonicalKind.parseValue(null));
  }

  @Test
  void noCanonicalFormHasNoExactForm() {
    assertNull(QuantityCanonicalKind.toExact(null));
    assertNull(QuantityCanonicalKind.toValueExactRow(null));
  }

  @Test
  void aKnownQuantityIsCarriedAsConstants() {
    final CanonicalQuantity exact = QuantityCanonicalKind.toExact(canonical("1.25"));
    assertEquals(lit("m").cast(DataTypes.StringType), QuantityCanonicalKind.toCodeLiteral(exact));
    assertEquals(
        functions
            .named_struct(lit("value"), lit(new BigDecimal("125")), lit("scale"), lit(2))
            .cast(EXACT_VALUE_TYPE),
        QuantityCanonicalKind.toValueExactLiteral(exact));
  }

  @Test
  void aKnownQuantityWithoutACanonicalFormIsCarriedAsNullConstants() {
    assertEquals(lit(null).cast(DataTypes.StringType), QuantityCanonicalKind.toCodeLiteral(null));
    assertEquals(lit(null).cast(EXACT_VALUE_TYPE), QuantityCanonicalKind.toValueExactLiteral(null));
  }

  @Test
  void theAnnotationsAreComputedFromTheFieldsTheyRead() {
    final List<String> read = new ArrayList<>();
    final Column code =
        QuantityCanonicalKind.INSTANCE.compute(
            CANONICAL_CODE_ANNOTATION,
            col("quantity"),
            name -> {
              read.add(name);
              return col(name);
            });
    assertEquals(List.of("value", "system", "code"), read);
    assertNotEquals(
        code,
        QuantityCanonicalKind.INSTANCE.compute(
            CANONICAL_VALUE_EXACT_ANNOTATION, col("quantity"), functions::col));
  }

  @Test
  void eachAnnotationOfAStructureIsItsOwnComputation() {
    final Column quantity = col("quantity");
    assertNotEquals(
        QuantityCanonicalKind.INSTANCE.compute(CANONICAL_CODE_ANNOTATION, quantity),
        QuantityCanonicalKind.INSTANCE.compute(CANONICAL_VALUE_EXACT_ANNOTATION, quantity));
    assertThrows(
        IllegalArgumentException.class,
        () -> QuantityCanonicalKind.INSTANCE.compute(START_ANNOTATION, quantity));
  }

  @Test
  void canonicalisationOfASmallUnitLosesNoDigits() {
    // The exact value keeps the digits that canonicalisation itself makes, beyond the scale of the
    // engine's System.Decimal: 1 ns is 0.000000001 s, not 0 s.
    final Row value =
        QuantityCanonicalKind.toValueExactRow(
            QuantityCanonicalKind.toExact(
                QuantityCanonicalKind.canonicalOf(BigDecimal.ONE, UCUM_SYSTEM, "ns")));
    assertEquals(new BigDecimal("1"), value.get(0));
    assertEquals(9, value.getInt(1));
  }

  @Test
  void aStoredQuantityIsCanonicalisedFromItsValueRoundedToEightPlaces() {
    // 1.234567891 mg rounds to 1.23456789 mg, which is 0.00123456789 g. The System.Decimal value,
    // 1.234568 mg, would give 0.001234568 g.
    final Row annotations = computedAnnotations("1.234567891", "mg");
    assertEquals("g", annotations.getString(0));
    final Row value = annotations.getStruct(1);
    assertEquals(new BigDecimal("123456789"), value.get(0));
    assertEquals(11, value.getInt(1));
  }

  @Test
  void aStoredQuantityWithoutANumericAnnotationHasNoCanonicalForm() {
    // A value of 31 integer digits does not fit the numeric annotation.
    final Row annotations = computedAnnotations("1" + "0".repeat(30), "g");
    assertNull(annotations.get(0));
    assertNull(annotations.get(1));
  }

  @Nonnull
  static Stream<Arguments> normalForms() {
    return Stream.of(
        arguments("1", "ng", "1", 9, "g"),
        arguments("1000", "pg", "1", 9, "g"),
        arguments("4", "ng", "4", 9, "g"),
        arguments("250", "pg", "25", 11, "g"),
        arguments("0", "mg", "0", 0, "g"),
        arguments("1000", "kg", "1000000", 0, "g"),
        // The value is rounded to eight fractional digits before it is converted.
        arguments("1.000000001", "g", "1", 0, "g"),
        arguments("0.123456789", "mg", "12345679", 11, "g"),
        arguments("0.000000005", "g", "1", 8, "g"),
        arguments("5", "%", "5", 2, "1"),
        arguments("5", "1", "5", 0, "1"),
        arguments("120", "mm[Hg]", "15998640", 0, "g.m-1.s-2"),
        arguments("37", "Cel", "31015", 2, "K"),
        arguments("98.6", "[degF]", "31015", 2, "K"),
        arguments("310.15", "K", "31015", 2, "K"),
        arguments("35", "Cel", "30815", 2, "K"),
        arguments("95", "[degF]", "30815", 2, "K"),
        arguments("-40", "Cel", "23315", 2, "K"),
        arguments("-40", "[degF]", "23315", 2, "K"),
        arguments("0.01", "Cel", "27316", 2, "K"),
        arguments("-273.15", "Cel", "0", 0, "K"),
        // Conversions that do not terminate are rounded to 38 significant digits.
        arguments("1", "[degF]", "25592777777777777777777777777777777778", 35, "K"),
        arguments("7", "/h", "19444444444444444444444444444444444444", 40, "s-1"),
        arguments("1", "ng/d", "11574074074074074074074074074074074074", 51, "g.s-1"),
        arguments("1000", "pg/d", "11574074074074074074074074074074074074", 51, "g.s-1"),
        arguments("7", "mL/d", "81018518518518518518518518518518518519", 48, "m+3.s-1"),
        arguments("1", "/[ly]", "10570008340246154637094605244851272334", 53, "m-1"),
        arguments("1", "kg/mol", "16605390671738466637900373487782773115", 58, "g"),
        arguments("1000", "g/mol", "16605390671738466637900373487782773115", 58, "g"),
        arguments("7.4", "[pH]", "23974574186384875544114778019529069579", 18, "m-3"));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("normalForms")
  void theExactValueIsInItsNormalForm(
      @Nonnull final String value,
      @Nonnull final String unit,
      @Nonnull final String unscaled,
      final int scale,
      @Nonnull final String code) {
    final Row annotations = computedAnnotations(value, unit);
    assertEquals(code, annotations.getString(0));
    final Row exact = annotations.getStruct(1);
    assertEquals(new BigDecimal(unscaled), exact.getDecimal(0));
    assertEquals(scale, exact.getInt(1));
  }

  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({
    "100000000000000000000, Ym",
    "1E30, g",
    "-1E30, g",
    // The value is within the limit of a logarithmic unit, and its canonical value is not.
    "-10000, [pH]",
    "10000, Np"
  })
  void aCanonicalValueBeyondTheRangeGivesNullAnnotations(
      @Nonnull final String value, @Nonnull final String unit) {
    assertNoAnnotations(value, unit);
  }

  /**
   * A value above 10,000 in magnitude in a logarithmic unit is refused, rather than computed, which
   * could exhaust the heap. The limit is on the number in the unit without its prefix. This is an
   * accepted departure from the specification, which gives {@code 20000 [pH]} a tiny canonical
   * value. The timeout makes a regression fail, not hang.
   */
  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({
    "10001, [pH]",
    "20000, [pH]",
    "10000.00000001, [pH]",
    "-10000000, [pH]",
    "1000000000, [pH]",
    "-1000000000, [pH]",
    "10000000, Np",
    "-1000000000, Np",
    "1000000000, B",
    "-1000000000, B",
    "1000000000, B[V]",
    "-1000000000, B[SPL]",
    // Without the limit, each of these has a tiny canonical value.
    "-10001, Np",
    "-10001, B",
    "-10001, B[V]",
    "-10001, B[SPL]",
    "10001, [hp'_X]",
    "10001, [hp'_C]",
    "10001, [hp'_M]",
    "10001, [hp'_Q]",
    "1, MB",
    "-1, MB",
    "-100001, dB"
  })
  void aValueBeyondTheLimitOfALogarithmicUnitGivesNullAnnotations(
      @Nonnull final String value, @Nonnull final String unit) {
    assertTimeoutPreemptively(Duration.ofSeconds(10), () -> assertNoAnnotations(value, unit));
  }

  @Test
  void aValueAtTheLimitOfALogarithmicUnitHasACanonicalForm() {
    // The concentration is 6.02214076e26 per cubic metre, scaled by 10 to the power of -10000.
    final Row exact = QuantityCanonicalKind.valueExactOf("10000", UCUM_SYSTEM, "[pH]");
    assertEquals(new BigDecimal("602214076"), exact.getDecimal(0));
    assertEquals(9982, exact.getInt(1));
  }

  @Test
  void theLimitOfALogarithmicUnitIsOnTheNumberWithoutItsPrefix() {
    // -20000 dB is -2000 B, which is 10 to the power of -2000.
    final Row exact = QuantityCanonicalKind.valueExactOf("-20000", UCUM_SYSTEM, "dB");
    assertEquals(new BigDecimal("1"), exact.getDecimal(0));
    assertEquals(2000, exact.getInt(1));
  }

  /**
   * A conversion factor below 1e-100 becomes zero, because a division is carried to 100 fractional
   * digits. This is an accepted departure from the specification, and not a correct value: 1 {@code
   * /[ly]7} is about 1.47e-112 {@code m-7}.
   */
  @Test
  void aQuantityWithAFactorBelowThePrecisionOfADivisionIsStoredAsZero() {
    final Row annotations = computedAnnotations("1", "/[ly]7");
    assertEquals("m-7", annotations.getString(0));
    final Row exact = annotations.getStruct(1);
    assertEquals(new BigDecimal("0"), exact.getDecimal(0));
    assertEquals(0, exact.getInt(1));
  }

  private static void assertNoAnnotations(@Nonnull final String value, @Nonnull final String unit) {
    assertNull(QuantityCanonicalKind.codeOf(value, UCUM_SYSTEM, unit));
    assertNull(QuantityCanonicalKind.valueExactOf(value, UCUM_SYSTEM, unit));
  }

  @Test
  void theLargestExactValueIsBelowTheLimit() {
    final Row value = exactValue("9".repeat(38) + ".4");
    assertEquals(new BigDecimal("9".repeat(38)), value.get(0));
    assertEquals(0, value.getInt(1));
    assertNull(QuantityCanonicalKind.toExact(canonical("1E38")));
    assertNull(QuantityCanonicalKind.toExact(canonical("-1E38")));
  }

  @Test
  void aMissingValueOrCodeGivesNullAnnotations() {
    assertNull(QuantityCanonicalKind.codeOf(null, UCUM_SYSTEM, "mg"));
    assertNull(QuantityCanonicalKind.valueExactOf(null, UCUM_SYSTEM, "mg"));
    assertNull(QuantityCanonicalKind.codeOf("1.5", UCUM_SYSTEM, null));
    assertNull(QuantityCanonicalKind.valueExactOf("1.5", UCUM_SYSTEM, null));
  }

  @Test
  void celsiusIsConvertedAsExactArithmeticDoes() {
    for (int i = 0; i <= 5000; i++) {
      final BigDecimal value = BigDecimal.valueOf(i, 2);
      assertExact(value.add(new BigDecimal("273.15")), value, "Cel");
    }
  }

  @Test
  void fahrenheitIsConvertedAsExactArithmeticDoes() {
    final MathContext digits = new MathContext(38, RoundingMode.HALF_UP);
    for (int i = 900; i <= 1100; i++) {
      final BigDecimal value = BigDecimal.valueOf(i, 1);
      final BigDecimal expected =
          value
              .add(new BigDecimal("459.67"))
              .multiply(new BigDecimal("5"))
              .divide(new BigDecimal("9"), digits);
      assertExact(expected, value, "[degF]");
    }
  }

  /** Asserts the exact value of a quantity in kelvins, and that it is in its normal form. */
  private static void assertExact(
      @Nonnull final BigDecimal expected,
      @Nonnull final BigDecimal value,
      @Nonnull final String unit) {
    final String text = value.toPlainString();
    assertEquals("K", QuantityCanonicalKind.codeOf(text, UCUM_SYSTEM, unit));
    final Row exact = QuantityCanonicalKind.valueExactOf(text, UCUM_SYSTEM, unit);
    final BigDecimal unscaled = exact.getDecimal(0);
    final int scale = exact.getInt(1);
    assertEquals(0, expected.compareTo(unscaled.movePointLeft(scale)), text + " " + unit);
    assertTrue(scale >= 0);
    assertTrue(scale == 0 || unscaled.remainder(BigDecimal.TEN).signum() != 0, text + " " + unit);
  }

  /** Evaluates the computed canonical annotations of a UCUM quantity stored with the given text. */
  @Nonnull
  private static Row computedAnnotations(@Nonnull final String value, @Nonnull final String code) {
    final Column quantity =
        struct(lit(value).as("value"), lit(UCUM_SYSTEM).as("system"), lit(code).as("code"));
    return Objects.requireNonNull(spark)
        .range(1)
        .select(
            QuantityCanonicalKind.INSTANCE.compute(CANONICAL_CODE_ANNOTATION, quantity),
            QuantityCanonicalKind.INSTANCE.compute(CANONICAL_VALUE_EXACT_ANNOTATION, quantity))
        .first();
  }
}
