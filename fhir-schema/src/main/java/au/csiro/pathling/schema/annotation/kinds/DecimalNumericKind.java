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
import java.util.Optional;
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
  public static final int PRECISION = 38;

  /** The number of fractional digits the annotation holds. */
  public static final int SCALE = 8;

  /** The number of integer digits a non-zero annotation holds. */
  public static final int INTEGER_DIGITS = PRECISION - SCALE;

  /** The type of the annotation, {@code DECIMAL(38,8)}. */
  @Nonnull public static final DecimalType TYPE = DataTypes.createDecimalType(PRECISION, SCALE);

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
    return annotate(value);
  }

  /**
   * Takes a numeric annotation as the engine reads it: at the engine's System.Decimal type,
   * narrowed from whatever type it was stored at by {@link #toSystemDecimal}.
   *
   * @param resolved the resolved annotation
   * @return the annotation, typed as {@link SystemDecimal#TYPE}
   */
  @Override
  @Nonnull
  public Column read(@Nonnull final Column resolved) {
    return toSystemDecimal(resolved);
  }

  /**
   * Annotates the stored text of a decimal: rounded half up to the annotation's scale where it has
   * more fractional digits, and null where it is not a decimal or does not fit the annotation's
   * type. The cast is a safe one, so the result does not depend on the session's ANSI setting.
   *
   * @param text the stored text of a decimal
   * @return the annotation, typed as {@link #TYPE}
   */
  @Nonnull
  public static Column annotate(@Nonnull final Column text) {
    return text.try_cast(TYPE);
  }

  /**
   * Decodes the text of a decimal to the engine's System.Decimal type, through the numeric
   * annotation: the text is annotated, then narrowed, so that its number is the one read from the
   * annotation computed from it (FR-004).
   *
   * <p>The value is rounded half up to the annotation's eight fractional digits, which the type
   * also holds, so it is rounded once, and is null where the text is not a decimal or has more
   * integer digits than the annotation holds. The casts are safe ones, so the result does not
   * depend on the session's ANSI setting.
   *
   * @param text the text of a decimal
   * @return the value, typed as {@link SystemDecimal#TYPE}
   */
  @Nonnull
  public static Column decode(@Nonnull final Column text) {
    return toSystemDecimal(annotate(text));
  }

  /**
   * Narrows a number to the engine's System.Decimal type: a stored numeric annotation of whatever
   * type it was written at, or a number the engine computed, which is not text and so is not
   * decoded through the annotation.
   *
   * <p>A value with more fractional digits than the type holds is rounded half up, and one beyond
   * its range is null. The cast is a safe one, so the result does not depend on the session's ANSI
   * setting.
   *
   * @param number a number
   * @return the value, typed as {@link SystemDecimal#TYPE}
   */
  @Nonnull
  public static Column toSystemDecimal(@Nonnull final Column number) {
    return number.try_cast(SystemDecimal.TYPE);
  }

  /**
   * Annotates a number known outside the plan with the value {@link #annotate} gives in the plan:
   * rounded half up to the annotation's scale where it has more fractional digits, and null where
   * its integer digits are more than a non-zero annotation holds, or for a zero, more than the
   * annotation's precision.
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
    final BigDecimal rounded =
        number.scale() > SCALE ? number.setScale(SCALE, RoundingMode.HALF_UP) : number;
    // Rounding may carry into a further integer digit, so the range is tested after it. The cast
    // holds a zero with up to the type's precision in integer digits, whatever its exponent.
    final int integerDigits = rounded.precision() - rounded.scale();
    return integerDigits > PRECISION || rounded.signum() != 0 && integerDigits > INTEGER_DIGITS
        ? null
        : rounded;
  }

  /**
   * Decodes a decimal known outside the plan to the value {@link #decode} gives its text in the
   * plan: its annotation, as {@link #annotationValue} computes it, narrowed by {@link
   * #toSystemDecimalValue}.
   *
   * @param number the number, or null
   * @return the value the engine's System.Decimal holds for its text, or null where there is no
   *     number or it does not fit
   */
  @Nullable
  public static BigDecimal decodeValue(@Nullable final BigDecimal number) {
    return Optional.ofNullable(annotationValue(number))
        .map(DecimalNumericKind::toSystemDecimalValue)
        .orElse(null);
  }

  /**
   * Narrows a number known outside the plan to the value the engine's System.Decimal holds for it,
   * as {@link #toSystemDecimal} narrows it in the plan: rounded half up to the type's scale where
   * it has more fractional digits, and null where its integer digits are more than the type holds,
   * or for a zero, more than the type's precision.
   *
   * <p>A value with no more fractional digits than the type holds keeps its own scale, so that the
   * value is unchanged where it does not need rounding.
   *
   * @param number the number, or null
   * @return the value the engine's System.Decimal holds for it, or null where there is no number or
   *     it does not fit
   */
  @Nullable
  public static BigDecimal toSystemDecimalValue(@Nullable final BigDecimal number) {
    if (number == null) {
      return null;
    }
    final BigDecimal rounded =
        number.scale() > SystemDecimal.SCALE
            ? number.setScale(SystemDecimal.SCALE, RoundingMode.HALF_UP)
            : number;
    // Rounding may carry into a further integer digit, so the range is tested after it. The cast
    // holds a zero with up to the type's precision in integer digits, whatever its exponent.
    final int integerDigits = rounded.precision() - rounded.scale();
    return integerDigits > SystemDecimal.PRECISION
            || rounded.signum() != 0 && integerDigits > SystemDecimal.INTEGER_DIGITS
        ? null
        : rounded;
  }
}
