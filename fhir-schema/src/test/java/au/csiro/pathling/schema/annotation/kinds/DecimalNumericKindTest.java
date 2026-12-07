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

import static au.csiro.pathling.schema.LayoutFields.NUMERIC_ANNOTATION;
import static org.apache.spark.sql.functions.col;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import au.csiro.pathling.utilities.SystemDecimal;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;

/**
 * Tests that the numeric annotation of a decimal is its text rounded half up to eight fractional
 * digits, and that the engine's System.Decimal is the annotation's type, so that a decimal's text
 * is decoded to its annotation and a stored annotation is read unchanged.
 */
class DecimalNumericKindTest {

  /** The type of the annotation, {@code DECIMAL(38,8)}, written out independently of the kind. */
  private static final DecimalType ANNOTATION_TYPE = DataTypes.createDecimalType(38, 8);

  /** A local session, in which the plan's decoding of the corpus is evaluated. */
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

  /** Thirty nines, the largest integer part a non-zero annotation holds. */
  private static final String THIRTY_NINES = "9".repeat(30);

  /**
   * The rounding corpus: each decimal text, with the annotation an independent half-up rounding to
   * eight places gives for it, or null where there is none. The expected values are worked out by
   * hand, and {@link #theReferenceGivesTheCorpusValues} checks the reference against them.
   */
  static final List<String[]> ROUNDING_CORPUS =
      List.of(
          // A tie at the ninth fractional digit, of both signs.
          new String[] {"1.123456785", "1.12345679"},
          new String[] {"-1.123456785", "-1.12345679"},
          new String[] {"0.000000005", "0.00000001"},
          new String[] {"-0.000000005", "-0.00000001"},
          // A tie at the seventh fractional digit, of both signs, which the annotation keeps.
          new String[] {"0.1234565", "0.1234565"},
          new String[] {"-0.1234565", "-0.1234565"},
          // A value rounded once, to eight places, not again to six.
          new String[] {"0.123456495", "0.12345650"},
          new String[] {"-0.123456495", "-0.12345650"},
          // A value just past a tie at the ninth digit.
          new String[] {"1.1234567851", "1.12345679"},
          // The carry from rounding to eight places, past 30 integer digits.
          new String[] {THIRTY_NINES + ".999999995", null},
          // The widest value with eight fractional digits.
          new String[] {THIRTY_NINES + ".99999999", THIRTY_NINES + ".99999999"},
          // Thirty integer digits fit, and 31 do not.
          new String[] {
            "123456789012345678901234567890.123456789", "123456789012345678901234567890.12345679"
          },
          new String[] {"1234567890123456789012345678901", null},
          new String[] {"-1234567890123456789012345678901", null},
          // A zero fits up to 38 integer digits, whatever its exponent.
          new String[] {"0e35", "0E+35"},
          new String[] {"0e40", null},
          // A small exponent.
          new String[] {"1e-9", "0E-8"},
          // Text that is not a decimal.
          new String[] {"abc", null},
          new String[] {"1.2.3", null});

  /**
   * The annotation of a decimal's text, worked out independently of the kind: the text rounded half
   * up to eight fractional digits where it has more, and null where it is not a decimal, where the
   * rounded value is not zero and is 10^30 or more in magnitude, or where it is written with more
   * than 38 integer digits.
   *
   * @param text the decimal text
   * @return the annotation, or null where there is none
   */
  @Nullable
  static BigDecimal referenceAnnotation(@Nonnull final String text) {
    final BigDecimal value;
    try {
      value = new BigDecimal(text);
    } catch (final NumberFormatException e) {
      return null;
    }
    final BigDecimal rounded = value.scale() > 8 ? value.setScale(8, RoundingMode.HALF_UP) : value;
    // A non-zero value has at most 30 integer digits when it is less than 10^30 in magnitude.
    if (rounded.signum() != 0 && rounded.abs().compareTo(BigDecimal.TEN.pow(30)) >= 0) {
      return null;
    }
    // A zero has as many integer digits as it is written with: its one digit, and its exponent.
    if (rounded.signum() == 0 && 1 - rounded.scale() > 38) {
      return null;
    }
    return rounded;
  }

  @Test
  void theReferenceGivesTheCorpusValues() {
    for (final String[] c : ROUNDING_CORPUS) {
      assertEquals(toBigDecimal(c[1]), referenceAnnotation(c[0]), c[0]);
    }
  }

  @Test
  void theEnginesDecimalIsTheAnnotationsType() {
    assertEquals(DecimalNumericKind.TYPE, SystemDecimal.TYPE);
    assertEquals(ANNOTATION_TYPE, SystemDecimal.TYPE);
  }

  @Nullable
  private static BigDecimal toBigDecimal(@Nullable final String value) {
    return Objects.isNull(value) ? null : new BigDecimal(value);
  }

  @Test
  void theAnnotationIsTheStoredTextCastSafelyToTheAnnotationType() {
    final List<Row> rows =
        Objects.requireNonNull(spark)
            .createDataset(ROUNDING_CORPUS.stream().map(c -> c[0]).toList(), Encoders.STRING())
            .select(
                col("value").try_cast(ANNOTATION_TYPE),
                DecimalNumericKind.INSTANCE.compute(NUMERIC_ANNOTATION, col("value")))
            .collectAsList();
    for (final Row row : rows) {
      assertEquals(row.getDecimal(0), row.getDecimal(1));
    }
  }

  @Test
  void theComputedAnnotationOfEachCorpusTextIsTheReferenceAtEightPlaces() {
    final Dataset<Row> computed =
        Objects.requireNonNull(spark)
            .createDataset(ROUNDING_CORPUS.stream().map(c -> c[0]).toList(), Encoders.STRING())
            .select(
                col("value"),
                DecimalNumericKind.INSTANCE.compute(NUMERIC_ANNOTATION, col("value")));

    assertEquals(ANNOTATION_TYPE, computed.schema().fields()[1].dataType());
    for (final Row row : computed.collectAsList()) {
      final BigDecimal reference = referenceAnnotation(row.getString(0));
      assertEquals(
          reference == null ? null : reference.setScale(8, RoundingMode.UNNECESSARY),
          row.getDecimal(1),
          row.getString(0));
    }
  }

  @Test
  void theAnnotationOfEachCorpusDecimalKnownOutsideThePlanIsTheReference() {
    // Text that is not a decimal has no number to give, so only the decimals are taken.
    ROUNDING_CORPUS.stream()
        .map(c -> c[0])
        .filter(DecimalNumericKindTest::isDecimal)
        .forEach(
            text ->
                assertEquals(
                    referenceAnnotation(text),
                    DecimalNumericKind.annotationValue(new BigDecimal(text)),
                    text));
  }

  @Test
  void noNumberHasNoAnnotation() {
    assertNull(DecimalNumericKind.annotationValue(null));
  }

  private static boolean isDecimal(@Nonnull final String text) {
    try {
      new BigDecimal(text);
      return true;
    } catch (final NumberFormatException e) {
      return false;
    }
  }

  @Test
  void aStoredAnnotationIsReadByCastingItSafelyToTheEnginesDecimal() {
    final Column resolved = col("resolved");
    assertEquals(resolved.try_cast(SystemDecimal.TYPE), DecimalNumericKind.INSTANCE.read(resolved));
  }

  @Test
  void aStoredAnnotationOfEitherDecimalTypeIsReadAtEightPlaces() {
    // An annotation at the layout's type, and one at System.Decimal's type, as a pre-release build
    // wrote it (FR-009).
    final Dataset<Row> read =
        Objects.requireNonNull(spark)
            .sql(
                "SELECT CAST('0.12345650' AS DECIMAL(38,8)) AS eight,"
                    + " CAST('-0.12345650' AS DECIMAL(38,8)) AS negative,"
                    + " CAST('0.123457' AS DECIMAL(38,6)) AS six")
            .select(
                DecimalNumericKind.INSTANCE.read(col("eight")),
                DecimalNumericKind.INSTANCE.read(col("negative")),
                DecimalNumericKind.INSTANCE.read(col("six")));

    final Row row = read.first();
    assertEquals(new BigDecimal("0.12345650"), row.getDecimal(0));
    assertEquals(new BigDecimal("-0.12345650"), row.getDecimal(1));
    assertEquals(new BigDecimal("0.12345700"), row.getDecimal(2));
  }

  @Test
  void aComputedDecimalKeepsUpToThirtyIntegerDigits() {
    final String widest = THIRTY_NINES + ".999999";
    final String tooWide = "9".repeat(32) + ".999999";
    final Row row =
        Objects.requireNonNull(spark)
            .sql(
                "SELECT CAST('"
                    + widest
                    + "' AS DECIMAL(38,6)) AS widest, CAST('"
                    + tooWide
                    + "' AS DECIMAL(38,6)) AS tooWide")
            .select(
                DecimalNumericKind.annotate(col("widest")),
                DecimalNumericKind.annotate(col("tooWide")))
            .first();
    assertEquals(new BigDecimal(widest).setScale(8), row.getDecimal(0));
    assertNull(row.getDecimal(1));
  }

  @Test
  void aKnownNumberIsAnnotatedAsTheEnginesDecimalHoldsIt() {
    // Each number, and what the engine's System.Decimal holds for it, or null where it holds
    // nothing.
    final String[][] cases = {
      {"1", "1"},
      {"1.0", "1.0"},
      {"1.0000001", "1.0000001"},
      {"1.0000005", "1.0000005"},
      {"-1.0000005", "-1.0000005"},
      {"0.1234567", "0.1234567"},
      {"0.123456495", "0.12345650"},
      {"1E-7", "1E-7"},
      {"7.25E+4", "7.25E+4"},
      {"0E+37", "0E+37"},
      {"0E+38", null},
      {"0E+40", null},
      {"-0E+40", null},
      {THIRTY_NINES + ".99999999", THIRTY_NINES + ".99999999"},
      {THIRTY_NINES + ".999999995", null},
      {"99999999999999999999999999999999.999999", null},
      {"99999999999999999999999999999999.9999995", null},
      {"1.0E32", null},
      {"1.0E33", null}
    };
    for (final String[] c : cases) {
      final BigDecimal value = DecimalNumericKind.annotationValue(new BigDecimal(c[0]));
      if (c[1] == null) {
        assertNull(value, c[0]);
      } else {
        assertEquals(new BigDecimal(c[1]), value, c[0]);
      }
    }
  }

  /**
   * Decimals whose exponent is far outside the annotation's range, each with its annotation, or
   * null where there is none. A value whose magnitude is below the annotation's smallest step
   * rounds to zero, and a value with more integer digits than the annotation holds has none, as a
   * zero written with more than 38 integer digits has none. The texts are valid decimal syntax, and
   * none is the kind of text the cast rejects.
   */
  static final List<String[]> EXTREME_EXPONENTS =
      List.of(
          new String[] {"1e2147483647", null},
          new String[] {"-1e2147483647", null},
          new String[] {"1e+2147483647", null},
          new String[] {"1E-100000000", "0E-8"},
          new String[] {"1.5e2147483647", null},
          new String[] {"1e-2147483647", "0E-8"},
          new String[] {"-1e-2147483647", "0E-8"},
          new String[] {"1.5e-2147483646", "0E-8"},
          new String[] {"15e-2147483647", "0E-8"},
          new String[] {"1e-10000000", "0E-8"},
          new String[] {"1e-100000000", "0E-8"},
          new String[] {"-1e-100000000", "0E-8"},
          new String[] {"1e100000000", null},
          new String[] {"0e2147483647", null},
          new String[] {"-0e2147483647", null},
          new String[] {"0e-2147483647", "0E-8"},
          new String[] {"0e100000000", null},
          new String[] {"0e-100000000", "0E-8"},
          // Many digits, scaled back into the range by the exponent.
          new String[] {"1" + "0".repeat(100) + "e-100", "1.00000000"},
          new String[] {"0." + "0".repeat(100) + "1e101", "1"},
          new String[] {"0." + "0".repeat(100) + "1e131", null},
          new String[] {"5" + "0".repeat(100) + "e-109", "1E-8"});

  @Test
  @Timeout(value = 10, threadMode = ThreadMode.SEPARATE_THREAD)
  void theAnnotationOfAKnownNumberWithAnExtremeExponentIsDecidedQuickly() {
    for (final String[] c : EXTREME_EXPONENTS) {
      assertEquals(
          toBigDecimal(c[1]), DecimalNumericKind.annotationValue(new BigDecimal(c[0])), c[0]);
    }
  }

  @Test
  @Timeout(value = 10, threadMode = ThreadMode.SEPARATE_THREAD)
  void theAnnotationOfAScaleAtTheEndsOfTheIntRangeIsDecidedQuickly() {
    // The scales that no text gives, as a text's exponent is one more or one less than an int.
    assertNull(DecimalNumericKind.annotationValue(BigDecimal.valueOf(1, Integer.MIN_VALUE)));
    assertNull(DecimalNumericKind.annotationValue(BigDecimal.valueOf(0, Integer.MIN_VALUE)));
    assertEquals(
        new BigDecimal("0E-8"),
        DecimalNumericKind.annotationValue(BigDecimal.valueOf(1, Integer.MAX_VALUE)));
    assertEquals(
        new BigDecimal("0E-8"),
        DecimalNumericKind.annotationValue(BigDecimal.valueOf(0, Integer.MAX_VALUE)));
  }

  @Test
  @Timeout(value = 60, threadMode = ThreadMode.SEPARATE_THREAD)
  void theComputedAnnotationOfATextWithAnExtremeExponentIsDecidedQuicklyAsOutsideThePlan() {
    // The texts the cast rejects, because their exponent or scale is beyond an int, have none.
    final List<String[]> cases =
        Stream.concat(
                EXTREME_EXPONENTS.stream(),
                Stream.of(
                    new String[] {"1e-2147483648", null},
                    new String[] {"1.5e-2147483647", null},
                    new String[] {"1e-99999999999999999999", null},
                    new String[] {"1e-9223372036854775808", null},
                    new String[] {"1e99999999999999999999", null},
                    new String[] {" 1e-100000000 ", "0E-8"},
                    new String[] {"1e-100000000x", null},
                    new String[] {"x1e-100000000", null},
                    new String[] {"1e5e-100000000", null},
                    new String[] {"1E+5", "100000"}))
            .toList();
    final List<Row> rows =
        Objects.requireNonNull(spark)
            .createDataset(cases.stream().map(c -> c[0]).toList(), Encoders.STRING())
            .select(
                col("value"), DecimalNumericKind.INSTANCE.compute(NUMERIC_ANNOTATION, col("value")))
            .collectAsList();
    for (int i = 0; i < cases.size(); i++) {
      final String expected = cases.get(i)[1];
      assertEquals(
          expected == null ? null : new BigDecimal(expected).setScale(8),
          rows.get(i).getDecimal(1),
          cases.get(i)[0]);
    }
  }
}
