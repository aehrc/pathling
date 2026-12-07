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
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.length;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.negate;
import static org.apache.spark.sql.functions.regexp_extract;
import static org.apache.spark.sql.functions.regexp_replace;
import static org.apache.spark.sql.functions.when;

import au.csiro.pathling.schema.annotation.AnnotationKind;
import au.csiro.pathling.schema.annotation.AnnotationSwitch;
import au.csiro.pathling.utilities.SystemDecimal;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;

/**
 * The numeric annotation of a decimal, {@code __numeric}: the value of the decimal's stored text,
 * rounded half up to eight fractional digits, at {@code DECIMAL(38,8)} (FR-002, decision 135).
 *
 * <p>The specification rounds half to even. Pathling rounds half up, as a cast from text to a
 * decimal does, which differs only where the text is exactly halfway at the ninth fractional digit
 * (aehrc/parquet-on-fhir#17). The text stays the stored value, which egress writes. The annotation
 * is only the engine's fast path to the number.
 *
 * <p>The annotation is a field of the decimal's metadata group, {@code _<element>}, after its
 * {@code id} and {@code extension}.
 */
public final class DecimalNumericKind extends AnnotationKind {

  /** The total number of digits the annotation holds. */
  public static final int PRECISION = SystemDecimal.PRECISION;

  /** The number of fractional digits the annotation holds. */
  public static final int SCALE = SystemDecimal.SCALE;

  /** The number of integer digits a non-zero annotation holds. */
  public static final int INTEGER_DIGITS = SystemDecimal.INTEGER_DIGITS;

  /** The type of the annotation, {@code DECIMAL(38,8)}. */
  @Nonnull public static final DecimalType TYPE = SystemDecimal.TYPE;

  /**
   * The exponent of a decimal's text: its digits with their sign, and whatever follows them, which
   * for a decimal is only the whitespace the cast ignores.
   */
  @Nonnull private static final String EXPONENT = "[eE]([+-]?[0-9]+)([^0-9]*)$";

  /** The fractional digits of a decimal's text that has an exponent. */
  @Nonnull
  private static final String FRACTION_BEFORE_EXPONENT = "\\.([0-9]*)[eE][+-]?[0-9]+[^0-9]*$";

  /**
   * How far beyond the length of a decimal's text its exponent may be, upwards, before the value
   * has more integer digits than the annotation holds whatever its digits are. A non-zero value is
   * then at least 10^40, and a zero is written with more than 40 integer digits.
   */
  private static final int EXPONENT_ABOVE_LENGTH = PRECISION + 2;

  /**
   * How far beyond the length of a decimal's text its exponent may be, downwards, before the value
   * rounds to zero whatever its digits are, as it is then less than 10^-10.
   */
  private static final int EXPONENT_BELOW_LENGTH = SCALE + 2;

  /** The kind. The set of kinds is closed, so there is only the one. */
  @Nonnull public static final DecimalNumericKind INSTANCE = new DecimalNumericKind();

  private DecimalNumericKind() {
    super(AnnotationSwitch.NUMERIC, List.of(NUMERIC_ANNOTATION));
  }

  /**
   * Computes the annotation of a decimal from its stored text.
   *
   * @param field the annotation, {@code __numeric}
   * @param value the stored text of the decimal
   * @return the annotation, typed as {@link #TYPE}
   */
  @Override
  @Nonnull
  public Column compute(@Nonnull final String field, @Nonnull final Column value) {
    requireField(field);
    return annotateText(value);
  }

  /**
   * Takes a numeric annotation as the engine reads it: at the engine's System.Decimal type, which
   * is the annotation's type, cast safely from whatever type it was stored at.
   *
   * @param resolved the resolved annotation
   * @return the annotation, typed as {@link SystemDecimal#TYPE}
   */
  @Override
  @Nonnull
  public Column read(@Nonnull final Column resolved) {
    return annotate(resolved);
  }

  /**
   * Annotates a decimal, given as text or as a number: rounded half up to the annotation's scale
   * where it has more fractional digits, and null where it is not a decimal or does not fit the
   * annotation's type. The annotation's type is the engine's System.Decimal, so this is also how
   * text or a computed number becomes a System.Decimal. The cast is a safe one, so the result does
   * not depend on the session's ANSI setting. Text whose exponent may be far outside the
   * annotation's range is annotated with {@link #annotateText}, which gives the same annotation.
   *
   * @param value the stored text of a decimal, or a number
   * @return the annotation, typed as {@link #TYPE}
   */
  @Nonnull
  public static Column annotate(@Nonnull final Column value) {
    return value.try_cast(TYPE);
  }

  /**
   * Annotates the text of a decimal, as {@link #annotate} does, and as {@link #annotationValue}
   * gives the annotation of its number, also where the text has an exponent far outside the
   * annotation's range.
   *
   * <p>The cast takes time in proportion to such an exponent, and fails where it is close to the
   * limit of an int, so the cast is given the text only where its exponent is within a margin of
   * its length. Beyond the margin upwards, the value has more integer digits than the annotation
   * holds, so it has none. Beyond it downwards, the value rounds to zero, so the exponent is
   * replaced by the one at the margin, which gives the same annotation, zero, or none where the
   * text is not a decimal. A text whose exponent or scale is beyond an int is not a decimal to the
   * cast, so it has none.
   *
   * @param text the text of a decimal
   * @return the annotation, typed as {@link #TYPE}
   */
  @Nonnull
  public static Column annotateText(@Nonnull final Column text) {
    return when(text.contains("e").or(text.contains("E")), annotateExponent(text))
        .otherwise(annotate(text));
  }

  /** Annotates the text of a decimal that may have an exponent, as {@link #annotateText} does. */
  @Nonnull
  private static Column annotateExponent(@Nonnull final Column text) {
    final Column exponent = regexp_extract(text, EXPONENT, 1).try_cast(DataTypes.LongType);
    final Column length = length(text).cast(DataTypes.LongType);
    final Column fractionDigits =
        length(regexp_extract(text, FRACTION_BEFORE_EXPONENT, 1)).cast(DataTypes.LongType);
    final Column lowest = negate(length.plus(EXPONENT_BELOW_LENGTH));
    final Column none = lit(null).cast(TYPE);
    // An exponent with more digits than a long has is beyond an int, which the cast rejects
    // quickly.
    return when(exponent.isNull(), annotate(text))
        .when(exponent.gt(length.plus(EXPONENT_ABOVE_LENGTH)), none)
        .when(exponent.geq(lowest), annotate(text))
        .when(exponent.lt(Integer.MIN_VALUE), none)
        .when(fractionDigits.minus(exponent).gt(Integer.MAX_VALUE), none)
        .otherwise(
            annotate(
                regexp_replace(
                    text,
                    lit(EXPONENT),
                    concat(lit("e"), lowest.cast(DataTypes.StringType), lit("$2")))));
  }

  /**
   * Annotates a number known outside the plan with the value {@link #annotate} gives in the plan,
   * which is also the value the engine's System.Decimal holds for it: rounded half up to the
   * annotation's scale where it has more fractional digits, and null where its integer digits are
   * more than a non-zero annotation holds, or for a zero, more than the annotation's precision.
   *
   * <p>A value with no more fractional digits than the annotation holds keeps its own scale, so
   * that the value is unchanged where it does not need rounding.
   *
   * @param number the number, or null
   * @return the annotation, or null where there is no number or it does not fit
   */
  @Nullable
  public static BigDecimal annotationValue(@Nullable final BigDecimal number) {
    if (number == null) {
      return null;
    }
    // The range is decided from the integer digits before the number is rounded, as rounding takes
    // time in proportion to its scale. They are counted in long arithmetic, as the difference of
    // the precision and the scale can be beyond an int.
    final long writtenIntegerDigits = (long) number.precision() - number.scale();
    if (writtenIntegerDigits > PRECISION) {
      // Rounding does not take integer digits away, so the number has more than the type holds.
      return null;
    }
    if (writtenIntegerDigits < -SCALE) {
      // The number is less than 10^-9 in magnitude, so it rounds to zero.
      return BigDecimal.valueOf(0, SCALE);
    }
    final BigDecimal rounded =
        number.scale() > SCALE ? number.setScale(SCALE, RoundingMode.HALF_UP) : number;
    // Rounding may carry into a further integer digit, so the range is tested after it. The cast
    // holds a zero with up to the type's precision in integer digits, whatever its exponent.
    final long integerDigits = (long) rounded.precision() - rounded.scale();
    return integerDigits > PRECISION || rounded.signum() != 0 && integerDigits > INTEGER_DIGITS
        ? null
        : rounded;
  }
}
