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

import au.csiro.pathling.schema.annotation.AnnotationKind;
import au.csiro.pathling.schema.annotation.AnnotationSwitch;
import au.csiro.pathling.utilities.SystemDecimal;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.StructType;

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
   * The type at which pre-release builds of 11.0.0 stored the annotation, {@code DECIMAL(38,6)},
   * which is still accepted in a stored schema without a layout column, as those builds wrote, and
   * widened to {@link #TYPE} when read (owner, 2026-12-08, R35, DEV-11).
   */
  @Nonnull public static final DecimalType LEGACY_TYPE = DataTypes.createDecimalType(38, 6);

  /** The kind. The set of kinds is closed, so there is only the one. */
  @Nonnull public static final DecimalNumericKind INSTANCE = new DecimalNumericKind();

  private DecimalNumericKind() {
    super(AnnotationSwitch.NUMERIC, new StructType().add(NUMERIC_ANNOTATION, SystemDecimal.TYPE));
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
    return annotate(value);
  }

  /**
   * Returns the types a stored annotation may have: {@link #TYPE}, and {@link #LEGACY_TYPE}, at
   * which pre-release builds stored it.
   *
   * @param field the annotation, {@code __numeric}
   * @return the accepted types, {@link #TYPE} first
   */
  @Override
  @Nonnull
  public List<DataType> getAcceptedStoredTypes(@Nonnull final String field) {
    requireField(field);
    return List.of(TYPE, LEGACY_TYPE);
  }

  /**
   * Takes a numeric annotation as the engine reads it: at the engine's System.Decimal type, which
   * is the annotation's type, cast safely from the legacy type where it was stored at that. A
   * legacy value with more integer digits than System.Decimal holds becomes null, as one written at
   * the annotation's type would have been (R29).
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
   * not depend on the session's ANSI setting.
   *
   * @param value the stored text of a decimal, or a number
   * @return the annotation, typed as {@link #TYPE}
   */
  @Nonnull
  public static Column annotate(@Nonnull final Column value) {
    return value.try_cast(TYPE);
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
   * <p>For text with an exponent far outside the annotation's range, Spark 4.1's cast fails or is
   * slow until SPARK-60118 and SPARK-60119 are picked up, and this gives the value the fixed cast
   * gives, except that a zero written with more than 38 integer digits stays null here, as in Spark
   * 4.1, to be revisited at that upgrade. Where such a zero's exponent is near the limit of an int,
   * as in {@code 0e2147483647}, Spark 4.1's cast gives zero instead.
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
