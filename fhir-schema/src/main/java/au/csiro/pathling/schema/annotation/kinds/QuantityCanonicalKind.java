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

import au.csiro.pathling.schema.annotation.AnnotationKind;
import au.csiro.pathling.schema.annotation.AnnotationSwitch;
import au.csiro.pathling.schema.annotation.PerThreadLruCache;
import au.csiro.pathling.schema.unit.CanonicalQuantity;
import au.csiro.pathling.schema.unit.UcumUnits;
import au.csiro.pathling.utilities.ExactDecimal;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.api.java.UDF3;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/**
 * The canonical annotations of a quantity (FR-005, decision 149): its unit and value canonicalised
 * to the base units of UCUM, carried flat in the last two fields of the quantity's own structure.
 * {@code __canonical_code} is the code of the canonical units, and {@code __canonical_value_exact}
 * the value in them, a flexible decimal, which keeps every digit up to 38 of them: a structure of
 * the unscaled value and its scale. It is in the normal form the specification requires, at the
 * smallest scale that represents it and is not negative, so {@code 37 Cel}, {@code 98.6 [degF]} and
 * {@code 310.15 K} are all {@code 31015} at scale 2. The code is carried with the value, because
 * without it one metre and one second would compare equal.
 *
 * <p>The Parquet on FHIR specification's own {@code __canonical}, whose fixed scale makes
 * quantities that differ by orders of magnitude equal, is not offered: annotations are optional,
 * and nothing reads it (decision 137).
 *
 * <p>Each annotation is its own function of the quantity's value, system and code, {@code
 * quantity_canonical_code} and {@code quantity_canonical_value_exact}, so that either can be read
 * without the other. Both come from one canonicalisation of the quantity, memoised in a cache held
 * per thread, so that computing both canonicalises it once (decision 145). It is the computation
 * ingest stores and the engine falls back on (decision 135). A quantity whose code UCUM cannot
 * canonicalise has neither.
 *
 * <p>The canonical form is a function of the quantity's value rounded half away from zero to eight
 * fractional digits, as its numeric annotation holds it, and of its unit, not of every digit of its
 * text: a stored {@code 1.234567891 mg} canonicalises to {@code 0.00123456789 g}, and a value that
 * the numeric annotation cannot hold, such as {@code 1.0E33}, has no canonical form (FR-008). The
 * exact value keeps the canonicalisation itself from losing digits, so that {@code 1 ns} is {@code
 * 0.000000001 s} rather than {@code 0 s}.
 *
 * @author Piotr Szul
 */
public final class QuantityCanonicalKind extends AnnotationKind {

  /** The kind. The set of kinds is closed, so there is only the one. */
  @Nonnull public static final QuantityCanonicalKind INSTANCE = new QuantityCanonicalKind();

  /** The system of UCUM units. */
  @Nonnull public static final String UCUM_SYSTEM = "http://unitsofmeasure.org";

  /** The system of the FHIRPath calendar durations. */
  @Nonnull
  public static final String CALENDAR_DURATION_SYSTEM =
      "https://hl7.org/fhirpath/N1/calendar-duration";

  /**
   * The UCUM equivalent of each definite calendar duration, by its code. The other calendar
   * durations have no fixed length, and so no canonical form.
   */
  @Nonnull
  public static final Map<String, String> DEFINITE_CALENDAR_DURATIONS =
      Map.of("second", "s", "millisecond", "ms");

  /**
   * The field of a quantity that holds its value, and the field of {@code __canonical_value_exact}
   * that holds the unscaled value.
   */
  @Nonnull public static final String VALUE_FIELD = "value";

  /** The field of a quantity that holds the code of its unit. */
  @Nonnull public static final String CODE_FIELD = "code";

  /** The field of {@code __canonical_value_exact} that holds the scale. */
  @Nonnull public static final String SCALE_FIELD = ExactDecimal.SCALE_FIELD;

  /** The field of a quantity that holds its system. */
  @Nonnull private static final String SYSTEM_FIELD = "system";

  /** The type of {@code __canonical_value_exact}: the unscaled value and its scale. */
  @Nonnull public static final StructType EXACT_VALUE_TYPE = ExactDecimal.TYPE;

  /**
   * The number of canonicalisations each thread's cache holds, as many as the dates of {@link
   * DateRangeKind#CACHE_CAPACITY}, for the same reason.
   */
  public static final int CACHE_CAPACITY = DateRangeKind.CACHE_CAPACITY;

  /**
   * The canonicalisations of quantities, by their value, system and code, memoised per thread. A
   * quantity with no canonical form is cached as having none.
   */
  @Nonnull
  private static final PerThreadLruCache<List<String>, Optional<CanonicalQuantity>>
      CANONICALISATIONS =
          new PerThreadLruCache<>(CACHE_CAPACITY, QuantityCanonicalKind::canonicalise);

  @Nonnull
  private static final UserDefinedFunction CODE =
      functions
          .udf(
              (UDF3<String, String, String, String>) QuantityCanonicalKind::codeOf,
              DataTypes.StringType)
          .withName("quantity_canonical_code");

  @Nonnull
  private static final UserDefinedFunction VALUE_EXACT =
      functions
          .udf(
              (UDF3<String, String, String, Row>) QuantityCanonicalKind::valueExactOf,
              EXACT_VALUE_TYPE)
          .withName("quantity_canonical_value_exact");

  private QuantityCanonicalKind() {
    // The kind is created before EXACT_VALUE_TYPE is initialised, so the type is taken from its
    // source.
    super(
        AnnotationSwitch.CANONICAL,
        new StructType()
            .add(CANONICAL_CODE_ANNOTATION, DataTypes.StringType)
            .add(CANONICAL_VALUE_EXACT_ANNOTATION, ExactDecimal.TYPE));
  }

  /**
   * Computes one canonical annotation of a quantity structure, reading its {@code value}, {@code
   * system} and {@code code} as text, as {@link #compute(String, Column, Function)} does. The
   * structure must carry the three fields; a caller whose quantity may be pruned to the fields it
   * populates passes a function that reads them instead.
   *
   * @param field the annotation, {@code __canonical_code} or {@code __canonical_value_exact}
   * @param value the quantity
   * @return the annotation, a string or typed as {@link #EXACT_VALUE_TYPE}, or null where the
   *     quantity has no canonical form
   */
  @Override
  @Nonnull
  public Column compute(@Nonnull final String field, @Nonnull final Column value) {
    return compute(field, value, name -> value.getField(name).cast(DataTypes.StringType));
  }

  /**
   * Computes one canonical annotation of a quantity from its {@code value}, {@code system} and
   * {@code code}, each passed to the computation as a column of its own, as text, so that the
   * quantity's structure is not converted for it (owner, 2026-11-10). A field the quantity does not
   * carry is read as null by the function the caller gives, so the quantity may be pruned to the
   * fields it populates.
   *
   * @param field the annotation, {@code __canonical_code} or {@code __canonical_value_exact}
   * @param value the quantity
   * @param fieldOf reads a field of the quantity by name, as text, null where it does not carry it
   * @return the annotation, a string or typed as {@link #EXACT_VALUE_TYPE}, or null where the
   *     quantity has no canonical form
   */
  @Override
  @Nonnull
  public Column compute(
      @Nonnull final String field,
      @Nonnull final Column value,
      @Nonnull final Function<String, Column> fieldOf) {
    final UserDefinedFunction function =
        CANONICAL_CODE_ANNOTATION.equals(requireField(field)) ? CODE : VALUE_EXACT;
    return function.apply(
        fieldOf.apply(VALUE_FIELD), fieldOf.apply(SYSTEM_FIELD), fieldOf.apply(CODE_FIELD));
  }

  /**
   * Returns the number of times a quantity has been canonicalised for an annotation in this JVM,
   * which shows how often the memoised canonicalisation is shared.
   *
   * @return the number of canonicalisations
   */
  public static long getCanonicalisationCount() {
    return CANONICALISATIONS.getComputationCount();
  }

  /**
   * Computes the canonical form of a quantity.
   *
   * <p>Only a UCUM quantity is canonicalised, as FHIR maps only a quantity with a UCUM code to a
   * FHIRPath quantity, and as quantity search canonicalises only a UCUM quantity (decision 77,
   * T096b). A definite calendar duration is canonicalised from its UCUM equivalent. Every other
   * quantity has no canonical form.
   *
   * @param value the value
   * @param system the system of the unit
   * @param code the code of the unit
   * @return the canonical form, or null where there is none
   */
  @Nullable
  public static CanonicalQuantity canonicalOf(
      @Nullable final BigDecimal value,
      @Nullable final String system,
      @Nullable final String code) {
    final String ucumCode;
    if (CALENDAR_DURATION_SYSTEM.equals(system)) {
      ucumCode = DEFINITE_CALENDAR_DURATIONS.get(code);
    } else {
      ucumCode = UCUM_SYSTEM.equals(system) ? code : null;
    }
    if (value == null || ucumCode == null) {
      return null;
    }
    return UcumUnits.canonicalize(value, ucumCode);
  }

  /**
   * Returns the exact canonical form of a canonical form: its value rounded half away from zero to
   * the maximum number of digits, at the smallest scale that represents it and is not negative.
   *
   * @param canonical the canonical form, or null
   * @return the exact form, or null where there is no canonical form or its value does not fit
   */
  @Nullable
  public static CanonicalQuantity toExact(@Nullable final CanonicalQuantity canonical) {
    final BigDecimal rounded =
        canonical == null ? null : ExactDecimal.normalize(canonical.getValue());
    if (rounded == null) {
      return null;
    }
    // The zeros are removed after rounding, which can leave some, as 0.99…9 rounded to 1.00…0 does.
    final BigDecimal stripped = rounded.stripTrailingZeros();
    return new CanonicalQuantity(
        stripped.scale() < 0 ? stripped.setScale(0) : stripped, canonical.getCode());
  }

  /**
   * Returns the value of an exact canonical form, as a row of {@link #EXACT_VALUE_TYPE}.
   *
   * @param exact the exact canonical form, as {@link #toExact} gives it, or null
   * @return the row, or null where there is no canonical form
   */
  @Nullable
  public static Row toValueExactRow(@Nullable final CanonicalQuantity exact) {
    return exact == null
        ? null
        : RowFactory.create(
            new BigDecimal(exact.getValue().unscaledValue()), exact.getValue().scale());
  }

  /**
   * Returns the canonical code of a quantity known when the plan is built, as a constant.
   *
   * @param exact the exact canonical form, as {@link #toExact} gives it, or null
   * @return the constant, a string, null where there is no exact canonical form
   */
  @Nonnull
  public static Column toCodeLiteral(@Nullable final CanonicalQuantity exact) {
    return functions.lit(exact == null ? null : exact.getCode()).cast(DataTypes.StringType);
  }

  /**
   * Returns the exact canonical value of a quantity known when the plan is built, as a constant, so
   * that it carries it without computing it for every row.
   *
   * @param exact the exact canonical form, as {@link #toExact} gives it, or null
   * @return the constant, typed as {@link #EXACT_VALUE_TYPE}
   */
  @Nonnull
  public static Column toValueExactLiteral(@Nullable final CanonicalQuantity exact) {
    final Row value = toValueExactRow(exact);
    if (value == null) {
      return functions.lit(null).cast(EXACT_VALUE_TYPE);
    }
    return functions
        .named_struct(
            functions.lit(VALUE_FIELD),
            functions.lit(value.get(0)),
            functions.lit(SCALE_FIELD),
            functions.lit(value.get(1)))
        .cast(EXACT_VALUE_TYPE);
  }

  /** The function the canonical code is computed by, over a quantity's value, system and code. */
  @Nullable
  static String codeOf(
      @Nullable final String value, @Nullable final String system, @Nullable final String code) {
    return exactOf(value, system, code).map(CanonicalQuantity::getCode).orElse(null);
  }

  /** The function the exact canonical value is computed by, over the same fields. */
  @Nullable
  static Row valueExactOf(
      @Nullable final String value, @Nullable final String system, @Nullable final String code) {
    return toValueExactRow(exactOf(value, system, code).orElse(null));
  }

  /**
   * Returns the exact canonical form of a quantity's value, system and code, from this thread's
   * cache where it holds it, as the annotations are computed: from the value rounded to eight
   * fractional digits.
   *
   * @param value the text of the value, or null
   * @param system the system of the unit, or null
   * @param code the code of the unit, or null
   * @return the exact canonical form, or empty where there is none
   */
  @Nonnull
  public static Optional<CanonicalQuantity> exactOf(
      @Nullable final String value, @Nullable final String system, @Nullable final String code) {
    if (value == null) {
      return Optional.empty();
    }
    // The key holds nulls, which an immutable list cannot, and is never changed.
    return CANONICALISATIONS.get(Arrays.asList(value, system, code));
  }

  /**
   * Canonicalises a quantity from the key it is cached by, its value, system and code. The value is
   * the text rounded to eight fractional digits, as {@link DecimalNumericKind} annotates it, so
   * that a stored quantity's canonical form agrees with its numeric annotation (FR-008).
   */
  @Nonnull
  private static Optional<CanonicalQuantity> canonicalise(@Nonnull final List<String> key) {
    return Optional.ofNullable(
        toExact(
            canonicalOf(
                DecimalNumericKind.annotationValue(parseValue(key.get(0))),
                key.get(1),
                key.get(2))));
  }

  /**
   * Parses the stored text of a quantity's value to a decimal with every digit it has.
   *
   * @param text the text of the value
   * @return the value, or null where there is no text or it is not a decimal
   */
  @Nullable
  public static BigDecimal parseValue(@Nullable final String text) {
    if (text == null) {
      return null;
    }
    try {
      return new BigDecimal(text.trim());
    } catch (final NumberFormatException e) {
      return null;
    }
  }
}
