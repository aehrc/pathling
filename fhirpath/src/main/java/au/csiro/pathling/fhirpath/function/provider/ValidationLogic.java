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

package au.csiro.pathling.fhirpath.function.provider;

import static au.csiro.pathling.sql.SqlFunctions.isDeterministic;
import static au.csiro.pathling.sql.SqlFunctions.let;
import static org.apache.spark.sql.functions.callUDF;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.when;

import au.csiro.pathling.fhirpath.FhirPathType;
import au.csiro.pathling.fhirpath.collection.BooleanCollection;
import au.csiro.pathling.fhirpath.collection.Collection;
import au.csiro.pathling.fhirpath.collection.DecimalCollection;
import au.csiro.pathling.fhirpath.collection.EmptyCollection;
import au.csiro.pathling.fhirpath.column.DefaultRepresentation;
import au.csiro.pathling.fhirpath.column.QuantityValue;
import au.csiro.pathling.fhirpath.column.StoredDecimal;
import au.csiro.pathling.schema.annotation.kinds.DateRangeKind;
import au.csiro.pathling.sql.misc.LowBoundaryForTime;
import jakarta.annotation.Nonnull;
import java.util.Map;
import java.util.function.BiFunction;
import lombok.experimental.UtilityClass;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.types.DataTypes;

/**
 * Package-private utility class containing conversion validation orchestration and logic.
 *
 * <p>This class provides the template method for performing conversion validation and all
 * type-specific validation helper methods used by {@link ConversionFunctions}.
 *
 * @author John Grimes
 */
@UtilityClass
class ValidationLogic {

  /**
   * Regex pattern for validating FHIRPath decimal strings.
   *
   * <p>Matches numeric values with optional sign and optional decimal part:
   *
   * <ul>
   *   <li>Optional sign: + or - (e.g., "+3.14", "-2.5")
   *   <li>Integer part: One or more digits (required)
   *   <li>Decimal part: Period followed by one or more digits (optional)
   * </ul>
   *
   * <p>Examples: "123", "123.456", "+123.456", "-123.456", "0.5", "+0.5", "-0.5"
   *
   * <p>Pattern: ^(\+|-)?\d+(\.\d+)?$
   */
  private static final String DECIMAL_REGEX = "^(\\+|-)?\\d+(\\.\\d+)?$";

  private static final String INTEGER_REGEX = ConversionLogic.INTEGER_REGEX;
  private static final String DATE_REGEX = ConversionLogic.DATE_REGEX;
  private static final String DATETIME_REGEX = ConversionLogic.DATETIME_REGEX;
  private static final String TIME_REGEX = ConversionLogic.TIME_REGEX;
  private static final String QUANTITY_REGEX = ConversionLogic.QUANTITY_REGEX;

  // Registry mapping target types to their validation functions
  private static final Map<FhirPathType, BiFunction<FhirPathType, Column, Column>>
      VALIDATION_REGISTRY =
          Map.ofEntries(
              Map.entry(FhirPathType.BOOLEAN, ValidationLogic::validateConversionToBoolean),
              Map.entry(FhirPathType.INTEGER, ValidationLogic::validateConversionToInteger),
              Map.entry(FhirPathType.DECIMAL, ValidationLogic::validateConversionToDecimal),
              Map.entry(FhirPathType.STRING, ValidationLogic::validateConversionToString),
              Map.entry(FhirPathType.DATE, ValidationLogic::validateConversionToDate),
              Map.entry(FhirPathType.DATETIME, ValidationLogic::validateConversionToDateTime),
              Map.entry(FhirPathType.TIME, ValidationLogic::validateConversionToTime),
              Map.entry(FhirPathType.QUANTITY, ValidationLogic::validateConversionToQuantity));

  /**
   * Template method for performing conversion validation. Handles common orchestration for
   * convertsToXXX functions.
   *
   * <p>The validation function is automatically determined from the target type using the internal
   * registry. A Quantity source is never trivially convertible to Quantity, because a FHIR Quantity
   * converts to a System.Quantity only if it is representable as one (see {@link
   * QuantityValue#isSystemQuantity()}).
   *
   * @param input The input collection to validate
   * @param targetType The target FHIRPath type
   * @return BooleanCollection indicating whether conversion is possible
   */
  Collection performValidation(
      @Nonnull final Collection input, @Nonnull final FhirPathType targetType) {

    // Handle explicit empty collection
    if (input instanceof EmptyCollection) {
      return EmptyCollection.getInstance();
    }

    // Look up validation function from registry
    final BiFunction<FhirPathType, Column, Column> validationLogic =
        VALIDATION_REGISTRY.get(targetType);

    // A stored decimal is validated as the number it converts to, without the decimals that have
    // no value, and a primitive held with its id and extensions as its System value. A stored
    // quantity is validated as it is stored, because whether it has a System form depends on its
    // comparator.
    final boolean storedDecimal =
        input instanceof final DecimalCollection decimal && decimal.isStored();
    final Collection source =
        storedDecimal
            ? ((DecimalCollection) input).withoutValuelessItems()
            : input.withoutPrimitiveMetadata();
    final Column singularValue = source.getColumn().singular().getValue();
    // Use Nothing when the type is not known to enforce default value for a non-convertible type
    final FhirPathType sourceType = input.getType().orElse(FhirPathType.NOTHING);
    final boolean isIdentity = sourceType == targetType && sourceType != FhirPathType.QUANTITY;
    // An invalid value is an element with no System value, so it converts to nothing (FR-015).
    final Column validated =
        let(
            singularValue,
            value -> {
              final Column present = value.isNotNull();
              final Column system =
                  storedDecimal ? StoredDecimal.number(value) : source.validOrNull(value);
              return when(
                  present,
                  when(system.isNull(), lit(false))
                      .otherwise(
                          isIdentity ? lit(true) : validationLogic.apply(sourceType, system)));
            });

    return BooleanCollection.build(
        new DefaultRepresentation(
            // A deterministic value may not be read by the validation, so more than one item is
            // checked for separately where the result is null. A non-deterministic value, such as
            // one that is traced, is evaluated once by let(), which makes that check, and is not
            // read again.
            isDeterministic(singularValue)
                ? coalesce(validated, source.getColumn().ensureSingular())
                : validated));
  }

  /**
   * Validates if a value can be converted to Boolean.
   *
   * <ul>
   *   <li>STRING: Check for "1.0"/"0.0" or valid boolean cast
   *   <li>INTEGER: Must be 0 or 1
   *   <li>DECIMAL: Must be 0.0 or 1.0
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return Column expression evaluating to {@code true} if convertible, {@code false} otherwise
   */
  Column validateConversionToBoolean(
      @Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case STRING ->
          // For strings: check if '1.0'/'0.0' or if cast to boolean succeeds.
          let(
              value,
              v ->
                  v.isNotNull()
                      .and(
                          v.equalTo(lit("1.0"))
                              .or(v.equalTo(lit("0.0")))
                              .or(v.try_cast(DataTypes.BooleanType).isNotNull())));
      case INTEGER ->
          // Only 0 and 1 can be converted.
          let(value, v -> v.equalTo(lit(0)).or(v.equalTo(lit(1))));
      case DECIMAL ->
          // Only 0.0 and 1.0 can be converted.
          let(value, v -> v.equalTo(lit(0.0)).or(v.equalTo(lit(1.0))));
      default ->
          // Other types cannot be converted.
          lit(false);
    };
  }

  /**
   * Validates if a value can be converted to Integer.
   *
   * <ul>
   *   <li>BOOLEAN: Always {@code true} (any boolean can cast to int)
   *   <li>STRING: Check if cast succeeds
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return Column expression evaluating to {@code true} if convertible, {@code false} otherwise
   */
  Column validateConversionToInteger(
      @Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case BOOLEAN ->
          // Boolean can always be converted.
          lit(true);
      case STRING ->
          // String must match integer format: (\+|-)?\d+ (no decimal point).
          value.rlike(INTEGER_REGEX);
      default ->
          // Other types cannot be converted.
          lit(false);
    };
  }

  /**
   * Validates if a value can be converted to Decimal.
   *
   * <ul>
   *   <li>BOOLEAN/INTEGER: Always {@code true}
   *   <li>STRING: Check that it has the decimal format and its value fits System.Decimal
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return Column expression evaluating to {@code true} if convertible, {@code false} otherwise
   */
  Column validateConversionToDecimal(
      @Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case BOOLEAN, INTEGER ->
          // Boolean and integer can always be converted.
          lit(true);
      case STRING ->
          // String must match decimal format: (\+|-)?\d+(\.\d+)?, and its value must fit
          // System.Decimal, so that a string that converts gives a value.
          value
              .rlike(DECIMAL_REGEX)
              .and(ConversionLogic.convertToDecimal(sourceType, value).isNotNull());
      default ->
          // Other types cannot be converted.
          lit(false);
    };
  }

  /**
   * Validates if a value can be converted to String. All primitive types and Coding can convert to
   * String, as can a Quantity that is representable as a System.Quantity.
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return Column expression evaluating to {@code true} if convertible, {@code false} otherwise
   */
  Column validateConversionToString(
      @Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case BOOLEAN, INTEGER, DECIMAL, DATE, DATETIME, TIME, CODING ->
          // All primitive types and Coding can be converted to string.
          lit(true);
      case QUANTITY ->
          // Only a Quantity representable as a System.Quantity has a literal form.
          let(value, v -> QuantityValue.of(v).isSystemQuantity());
      default ->
          // Other types cannot be converted.
          lit(false);
    };
  }

  /**
   * Validates if a value can be converted to Date.
   *
   * <ul>
   *   <li>STRING: Check if matches date pattern (YYYY or YYYY-MM or YYYY-MM-DD)
   *   <li>DATETIME: Convertible where valid, to its date part
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return Column expression evaluating to {@code true} if convertible, {@code false} otherwise
   */
  Column validateConversionToDate(
      @Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case STRING ->
          // String can be converted only if it matches the date format: YYYY or YYYY-MM or
          // YYYY-MM-DD, and names a date that exists.
          let(value, v -> v.rlike(DATE_REGEX).and(isDate(v)));
      case DATETIME ->
          // Every valid dateTime has a date part.
          lit(true);
      // Other types cannot be converted.
      default -> lit(false);
    };
  }

  /**
   * Validates if a value can be converted to DateTime.
   *
   * <ul>
   *   <li>STRING: Check if matches datetime pattern (YYYY-MM-DDThh:mm:ss with optional timezone)
   *   <li>DATE: Convertible where valid, to the dateTime of its precision
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return Column expression evaluating to {@code true} if convertible, {@code false} otherwise
   */
  Column validateConversionToDateTime(
      @Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case STRING ->
          // String can be converted only if it matches ISO 8601 datetime format.
          // Supports partial precision: YYYY, YYYY-MM, YYYY-MM-DD, YYYY-MM-DDThh, etc.
          // It must also name a date and time that exist.
          let(value, v -> v.rlike(DATETIME_REGEX).and(isDate(v)));
      case DATE ->
          // Every valid date is also a dateTime of its precision.
          lit(true);
      // Other types cannot be converted.
      default -> lit(false);
    };
  }

  /** Whether a text that follows the grammar names a date, and a time, that exist. */
  @Nonnull
  private Column isDate(@Nonnull final Column text) {
    return DateRangeKind.INSTANCE.start(text).isNotNull();
  }

  /**
   * Validates if a value can be converted to Time.
   *
   * <ul>
   *   <li>STRING: Check if matches time pattern (hh:mm:ss with optional milliseconds) and names a
   *       time that exists, as {@code toTime()} requires
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return Column expression evaluating to {@code true} if convertible, {@code false} otherwise
   */
  Column validateConversionToTime(
      @Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    if (sourceType == FhirPathType.STRING) {
      // String can be converted only if it matches time format.
      // Supports partial precision: hh, hh:mm, hh:mm:ss, hh:mm:ss.fff
      // It must also name a time that exists, as judged for a stored time. The value is bound
      // once, as the pattern and the time both read it.
      return let(
          value,
          v -> v.rlike(TIME_REGEX).and(callUDF(LowBoundaryForTime.FUNCTION_NAME, v).isNotNull()));
    }
    // Other types cannot be converted.
    return lit(false);
  }

  /**
   * Validates if a value can be converted to Quantity.
   *
   * <ul>
   *   <li>BOOLEAN/INTEGER/DECIMAL: Always {@code true}
   *   <li>STRING: Check that it has the quantity format and its value fits System.Decimal
   *   <li>QUANTITY: Check if representable as a System.Quantity
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return Column expression evaluating to {@code true} if convertible, {@code false} otherwise
   */
  Column validateConversionToQuantity(
      @Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case BOOLEAN, INTEGER, DECIMAL ->
          // Boolean, Integer, and Decimal can always be converted to Quantity
          lit(true);
      case STRING ->
          // String can be converted only if it matches the quantity format:
          // value (optional +/-) + optional whitespace + unit (quoted UCUM or bareword calendar),
          // and its value must fit System.Decimal, so that a string that converts gives a value.
          value
              .rlike(QUANTITY_REGEX)
              .and(ConversionLogic.convertToQuantity(sourceType, value).isNotNull());
      case QUANTITY ->
          // A FHIR Quantity without a value, without a UCUM or calendar duration system and
          // code, or with a comparator has no System.Quantity equivalent.
          let(value, v -> QuantityValue.of(v).isSystemQuantity());
      default ->
          // Other types cannot be converted.
          lit(false);
    };
  }
}
