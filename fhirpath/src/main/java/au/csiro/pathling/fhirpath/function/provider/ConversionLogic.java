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
import static org.apache.spark.sql.functions.substring_index;
import static org.apache.spark.sql.functions.when;

import au.csiro.pathling.fhirpath.FhirPathType;
import au.csiro.pathling.fhirpath.StringCoercible;
import au.csiro.pathling.fhirpath.collection.BooleanCollection;
import au.csiro.pathling.fhirpath.collection.Collection;
import au.csiro.pathling.fhirpath.collection.DateCollection;
import au.csiro.pathling.fhirpath.collection.DateTimeCollection;
import au.csiro.pathling.fhirpath.collection.DecimalCollection;
import au.csiro.pathling.fhirpath.collection.EmptyCollection;
import au.csiro.pathling.fhirpath.collection.IntegerCollection;
import au.csiro.pathling.fhirpath.collection.QuantityCollection;
import au.csiro.pathling.fhirpath.collection.StringCollection;
import au.csiro.pathling.fhirpath.collection.TimeCollection;
import au.csiro.pathling.fhirpath.column.DefaultRepresentation;
import au.csiro.pathling.fhirpath.column.QuantityValue;
import au.csiro.pathling.fhirpath.column.SystemDateTime;
import au.csiro.pathling.fhirpath.encoding.QuantityEncoding;
import au.csiro.pathling.schema.annotation.kinds.DecimalNumericKind;
import au.csiro.pathling.sql.misc.CodingToLiteral;
import au.csiro.pathling.sql.misc.DecimalToLiteral;
import au.csiro.pathling.sql.misc.LowBoundaryForTime;
import au.csiro.pathling.sql.misc.QuantityToLiteral;
import au.csiro.pathling.sql.misc.StringToQuantity;
import jakarta.annotation.Nonnull;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;
import lombok.experimental.UtilityClass;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.types.DataTypes;

/**
 * Package-private utility class containing type conversion orchestration and logic.
 *
 * <p>This class provides the template method for performing type conversions and all type-specific
 * conversion helper methods used by {@link ConversionFunctions}.
 *
 * @author Piotr Szul
 * @author John Grimes
 */
@UtilityClass
class ConversionLogic {

  /**
   * Regex pattern for validating FHIRPath integer strings.
   *
   * <p>Matches: Optional sign (+ or -) followed by one or more digits.
   *
   * <p>Examples: "123", "+456", "-789", "0"
   *
   * <p>Pattern: ^(\+|-)?\d+$
   */
  static final String INTEGER_REGEX = "^(\\+|-)?\\d+$";

  /**
   * Regex pattern for validating FHIR date strings with partial precision support.
   *
   * <p>Matches three valid formats:
   *
   * <ul>
   *   <li>YYYY - Year only (e.g., "2023")
   *   <li>YYYY-MM - Year and month (e.g., "2023-06")
   *   <li>YYYY-MM-DD - Full date (e.g., "2023-06-15")
   * </ul>
   *
   * <p>Pattern: ^\d{4}(-\d{2}(-\d{2})?)?$
   */
  static final String DATE_REGEX = "^\\d{4}(-\\d{2}(-\\d{2})?)?$";

  /**
   * Regex pattern for validating FHIR dateTime strings with partial precision and timezone support.
   *
   * <p>Matches progressively more precise formats:
   *
   * <ul>
   *   <li>YYYY - Year (e.g., "2023")
   *   <li>YYYY-MM - Year and month (e.g., "2023-06")
   *   <li>YYYY-MM-DD - Date (e.g., "2023-06-15")
   *   <li>YYYY-MM-DDThh - Date with hour (e.g., "2023-06-15T14")
   *   <li>YYYY-MM-DDThh:mm - Date with hour and minute (e.g., "2023-06-15T14:30")
   *   <li>YYYY-MM-DDThh:mm:ss - Date with seconds (e.g., "2023-06-15T14:30:45")
   *   <li>YYYY-MM-DDThh:mm:ss.fff - Date with fractional seconds (e.g., "2023-06-15T14:30:45.123")
   * </ul>
   *
   * <p>Optional timezone: Z for UTC or ±hh:mm offset (e.g., "2023-06-15T14:30:45+10:00")
   *
   * <p>Pattern: ^\d{4}(-\d{2}(-\d{2}(T\d{2}(:\d{2}(:\d{2}(\.\d+)?)?)?(Z|[+\-]\d{2}:\d{2})?)?)?)?$
   */
  static final String DATETIME_REGEX =
      "^\\d{4}(-\\d{2}(-\\d{2}(T\\d{2}(:\\d{2}(:\\d{2}(\\.\\d+)?)?)?(Z|[+\\-]\\d{2}:\\d{2})?)?)?)?$";

  /**
   * Regex pattern for validating FHIR time strings with partial precision support.
   *
   * <p>Matches three valid formats:
   *
   * <ul>
   *   <li>hh - Hour only (e.g., "14")
   *   <li>hh:mm - Hour and minute (e.g., "14:30")
   *   <li>hh:mm:ss - Hour, minute, and second (e.g., "14:30:45")
   *   <li>hh:mm:ss.fff - Hour, minute, second with fractional seconds (e.g., "14:30:45.123")
   * </ul>
   *
   * <p>Pattern: ^\d{2}(:\d{2}(:\d{2}(\.\d+)?)?)?$
   */
  static final String TIME_REGEX = "^\\d{2}(:\\d{2}(:\\d{2}(\\.\\d+)?)?)?$";

  /**
   * Regex pattern for validating FHIRPath quantity literal strings.
   *
   * <p>Matches a numeric value with optional unit specification:
   *
   * <ul>
   *   <li>Numeric part: Optional sign (+ or -), integer or decimal (e.g., "1", "-2.5", "+3.14")
   *   <li>Optional whitespace separator
   *   <li>Optional unit: Either quoted UCUM code (e.g., "'mg'") or calendar duration unit
   * </ul>
   *
   * <p>Valid calendar duration units (case-insensitive, singular or plural): year, month, week,
   * day, hour, minute, second, millisecond
   *
   * <p>Examples: "5", "1.5 'kg'", "3 weeks", "10.5 mg", "-2.5 'cm'"
   *
   * <p>Note: Unit is optional per FHIRPath spec. When absent, unitCode defaults to '1'.
   *
   * <p>Pattern:
   * ^[+-]?\d+(?:\.\d+)?\s*(?:'[^']+'|(?i:years?|months?|weeks?|days?|hours?|minutes?|seconds?|milliseconds?))?$
   */
  static final String QUANTITY_REGEX =
      "^[+-]?\\d+(?:\\.\\d+)?\\s*(?:'[^']+'|(?i:years?|months?|weeks?|days?|hours?|minutes?|seconds?|milliseconds?))?$";

  // Registry mapping target types to their conversion functions
  private static final Map<FhirPathType, BiFunction<FhirPathType, Column, Column>>
      CONVERSION_REGISTRY =
          Map.ofEntries(
              Map.entry(FhirPathType.BOOLEAN, ConversionLogic::convertToBoolean),
              Map.entry(FhirPathType.INTEGER, ConversionLogic::convertToInteger),
              Map.entry(FhirPathType.DECIMAL, ConversionLogic::convertToDecimal),
              Map.entry(FhirPathType.STRING, ConversionLogic::convertToString),
              Map.entry(FhirPathType.DATE, ConversionLogic::convertToDate),
              Map.entry(FhirPathType.DATETIME, ConversionLogic::convertToDateTime),
              Map.entry(FhirPathType.TIME, ConversionLogic::convertToTime),
              Map.entry(FhirPathType.QUANTITY, ConversionLogic::convertToQuantity));

  // Registry mapping target types to their collection builders
  private static final Map<FhirPathType, Function<DefaultRepresentation, ? extends Collection>>
      BUILDER_REGISTRY =
          Map.ofEntries(
              Map.entry(FhirPathType.BOOLEAN, BooleanCollection::build),
              Map.entry(FhirPathType.INTEGER, IntegerCollection::build),
              Map.entry(FhirPathType.DECIMAL, DecimalCollection::build),
              Map.entry(FhirPathType.STRING, StringCollection::build),
              Map.entry(FhirPathType.DATE, repr -> DateCollection.build(repr, Optional.empty())),
              Map.entry(
                  FhirPathType.DATETIME, repr -> DateTimeCollection.build(repr, Optional.empty())),
              Map.entry(FhirPathType.TIME, repr -> TimeCollection.build(repr, Optional.empty())),
              Map.entry(FhirPathType.QUANTITY, QuantityCollection::build));

  /**
   * Template method for performing type conversions. Handles common orchestration: empty check,
   * singular check, identity conversion, delegation to conversion logic, and result building.
   *
   * <p>A Quantity source is never an identity conversion, because a FHIR Quantity converts to a
   * System.Quantity only if it is representable as one (see {@link
   * QuantityValue#isSystemQuantity()}).
   *
   * <p>The conversion function and collection builder are automatically determined from the target
   * type using internal registries.
   *
   * @param source The input collection to convert
   * @param targetType The target FHIRPath type
   * @return The converted collection or EmptyCollection if conversion fails
   */
  Collection performConversion(
      @Nonnull final Collection source, @Nonnull final FhirPathType targetType) {

    if (source instanceof EmptyCollection) {
      return EmptyCollection.getInstance();
    }
    // A stored quantity's string is formatted from its stored text, which converting it first
    // would lose.
    if (targetType == FhirPathType.STRING && isStoredQuantity(source)) {
      return ((StringCoercible) source).asStringPath();
    }
    // A conversion computes with the values, so a stored value is taken as the System value it
    // converts to.
    final Collection input = source.toEngineForm();

    // Look up conversion function and builder from registries
    final BiFunction<FhirPathType, Column, Column> conversionLogic =
        CONVERSION_REGISTRY.get(targetType);
    @SuppressWarnings("unchecked")
    final Function<DefaultRepresentation, Collection> collectionBuilder =
        (Function<DefaultRepresentation, Collection>) BUILDER_REGISTRY.get(targetType);

    final Column singularValue = input.getColumn().singular().getValue();
    // Use Nothing when the type is not known to enforce default value for a non-convertible type
    final FhirPathType sourceType = input.getType().orElse(FhirPathType.NOTHING);
    final boolean isIdentity = sourceType == targetType && sourceType != FhirPathType.QUANTITY;
    // An invalid value has no System value, so it converts to nothing (FR-015).
    final Column converted =
        let(
            singularValue,
            value -> {
              final Column system = input.validOrNull(value);
              return isIdentity ? system : conversionLogic.apply(sourceType, system);
            });

    return collectionBuilder.apply(
        new DefaultRepresentation(
            // A deterministic value may not be read by the conversion, as for a type that cannot be
            // converted, so more than one item is checked for separately where the result is null.
            // A non-deterministic value, such as one that is traced, is evaluated once by let(),
            // which makes that check, and is not read again.
            isDeterministic(singularValue)
                ? coalesce(converted, input.getColumn().ensureSingular())
                : converted));
  }

  /** Whether a collection holds stored quantities, which keep their text. */
  private boolean isStoredQuantity(@Nonnull final Collection source) {
    return source instanceof final QuantityCollection quantity && quantity.isStored();
  }

  /**
   * Converts a value to Boolean based on source type.
   *
   * <ul>
   *   <li>STRING: Special handling for "1.0"/"0.0", then cast
   *   <li>INTEGER: Only 0 or 1
   *   <li>DECIMAL: Only 0.0 or 1.0
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return The converted column
   */
  @Nonnull
  Column convertToBoolean(@Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case STRING ->
          // String: Handle '1.0' and '0.0' specially, use SparkSQL cast for other values.
          // SparkSQL cast handles 'true', 'false', 't', 'f', 'yes', 'no', 'y', 'n', '1', '0'
          // (case-insensitive).
          let(
              value,
              v ->
                  when(v.equalTo(lit("1.0")), lit(true))
                      .when(v.equalTo(lit("0.0")), lit(false))
                      .otherwise(v.try_cast(DataTypes.BooleanType)));
      case INTEGER ->
          // Integer: Only 0 or 1 can be converted (1 → true, 0 → false, otherwise null).
          let(value, v -> when(v.equalTo(lit(1)), lit(true)).when(v.equalTo(lit(0)), lit(false)));
      case DECIMAL ->
          // Decimal: Only 0.0 or 1.0 can be converted (1.0 → true, 0.0 → false, otherwise null).
          let(
              value,
              v -> when(v.equalTo(lit(1.0)), lit(true)).when(v.equalTo(lit(0.0)), lit(false)));
      default -> lit(null);
    };
  }

  /**
   * Converts a value to Integer based on source type.
   *
   * <ul>
   *   <li>BOOLEAN: Direct cast (true → 1, false → 0)
   *   <li>STRING: Validates integer format (regex: (\+|-)?\d+) then casts
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return The converted column
   */
  @Nonnull
  Column convertToInteger(@Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case BOOLEAN ->
          // Boolean: Use SparkSQL cast (true → 1, false → 0).
          value.try_cast(DataTypes.IntegerType);
      case STRING ->
          // String: Only convert if it matches integer format (no decimal point).
          // Per FHIRPath spec, valid integer strings match: (\+|-)?\d+
          let(value, v -> when(v.rlike(INTEGER_REGEX), v.try_cast(DataTypes.IntegerType)));
      default -> lit(null);
    };
  }

  /**
   * Converts a value to Decimal based on source type.
   *
   * <ul>
   *   <li>BOOLEAN/INTEGER: Direct cast to Decimal
   *   <li>STRING: Decoded through the numeric annotation, as the text of a stored decimal is, so
   *       that it is rounded once, to eight fractional digits (FR-004)
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return The converted column
   */
  @Nonnull
  Column convertToDecimal(@Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case BOOLEAN, INTEGER ->
          // Boolean/Integer: cast to decimal.
          value.try_cast(DecimalCollection.getDecimalType());
      case STRING -> DecimalNumericKind.annotate(value);
      default -> lit(null);
    };
  }

  /**
   * Converts a value to String based on source type.
   *
   * <ul>
   *   <li>BOOLEAN, INTEGER, TIME: Direct cast to String
   *   <li>DATE, DATETIME: The text of the System date
   *   <li>DECIMAL: Use DecimalToLiteral UDF to format with trailing zeros removed
   *   <li>QUANTITY: Use QuantityToLiteral UDF to format as FHIRPath quantity literal (null if the
   *       quantity is not representable as a System.Quantity)
   *   <li>CODING: Use CodingToLiteral UDF to format as Coding literal
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return The converted column
   */
  @Nonnull
  Column convertToString(@Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case BOOLEAN, INTEGER, TIME ->
          // Primitive types can be cast to string directly.
          value.try_cast(DataTypes.StringType);
      case DATE, DATETIME ->
          // A date is held as a System date, and converts to its text.
          SystemDateTime.text(value);
      case DECIMAL ->
          // Decimal: Use DecimalToLiteral UDF to strip trailing zeros.
          // E.g., 101.99000000 -> 101.99, 1.0 -> 1
          callUDF(DecimalToLiteral.FUNCTION_NAME, value, lit(null));
      case QUANTITY ->
          // Quantity: Use QuantityToLiteral UDF to format as FHIRPath quantity literal.
          // E.g., {value: 1, unitCode: "wk", system: "http://unitsofmeasure.org"} -> "1 'wk'"
          // The UDF returns null for a quantity that has no System.Quantity equivalent.
          callUDF(QuantityToLiteral.FUNCTION_NAME, QuantityEncoding.asText(value));
      case CODING ->
          // Coding: Use CodingToLiteral UDF to format as Coding literal.
          // E.g., {system: "http://snomed.info/sct", code: "52101004"} ->
          // "http://snomed.info/sct|52101004"
          callUDF(CodingToLiteral.FUNCTION_NAME, value);
      default -> lit(null);
    };
  }

  /**
   * Converts a value to Date based on source type.
   *
   * <ul>
   *   <li>STRING: Validates format (YYYY or YYYY-MM or YYYY-MM-DD) and returns the System date of
   *       the string value
   *   <li>DATETIME: The date part of the dateTime, without normalising its timezone
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return The converted column
   */
  @Nonnull
  Column convertToDate(@Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case STRING ->
          // Date values are stored as strings in FHIR. Validate format before accepting.
          // Date format: YYYY or YYYY-MM or YYYY-MM-DD
          let(value, v -> SystemDateTime.tryFromText(when(v.rlike(DATE_REGEX), v)));
      case DATETIME ->
          // The date part is the text before the T. A dateTime with no time has no T, and is kept
          // whole.
          SystemDateTime.fromText(substring_index(SystemDateTime.text(value), "T", 1));
      default -> SystemDateTime.empty();
    };
  }

  /**
   * Converts a value to DateTime based on source type.
   *
   * <ul>
   *   <li>STRING: Validates format (supports partial precision) and returns the System dateTime of
   *       the string value
   *   <li>DATE: The dateTime with the year, month and day of the date, and no time
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return The converted column
   */
  @Nonnull
  Column convertToDateTime(@Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case STRING ->
          // DateTime values are stored as strings in FHIR. Validate using simplified pattern.
          // Supports partial precision: YYYY, YYYY-MM, YYYY-MM-DD, YYYY-MM-DDThh, etc.
          let(value, v -> SystemDateTime.tryFromText(when(v.rlike(DATETIME_REGEX), v)));
      case DATE ->
          // A date's text is also a valid dateTime text, of the same precision and with no time.
          SystemDateTime.fromText(SystemDateTime.text(value));
      default -> SystemDateTime.empty();
    };
  }

  /**
   * Converts a value to Time based on source type.
   *
   * <ul>
   *   <li>STRING: Validates format (supports partial precision) and that the text names a time that
   *       exists, and returns the string value
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return The converted column
   */
  @Nonnull
  Column convertToTime(@Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    if (sourceType == FhirPathType.STRING) {
      // Time values are stored as strings in FHIR. Validate using simplified pattern.
      // Supports partial precision: hh, hh:mm, hh:mm:ss, hh:mm:ss.fff
      // The text must also name a time that exists, as judged for a stored time, and is kept as
      // written. The value is bound once, as the pattern and the time both read it.
      return let(
          value,
          v ->
              when(
                  v.rlike(TIME_REGEX).and(callUDF(LowBoundaryForTime.FUNCTION_NAME, v).isNotNull()),
                  v));
    }
    return lit(null);
  }

  /**
   * Converts a value to Quantity based on source type.
   *
   * <ul>
   *   <li>BOOLEAN: true → 1.0 '1', false → 0.0 '1' (null boolean → null)
   *   <li>INTEGER/DECIMAL: Encode as quantity with unitCode '1' (null → null)
   *   <li>STRING: Parse as FHIRPath quantity literal (validates format then calls StringToQuantity
   *       UDF)
   *   <li>QUANTITY: Returned unchanged if representable as a System.Quantity (null otherwise)
   * </ul>
   *
   * @param sourceType The source FHIRPath type
   * @param value The source column value
   * @return The converted column
   */
  @Nonnull
  Column convertToQuantity(@Nonnull final FhirPathType sourceType, @Nonnull final Column value) {
    return switch (sourceType) {
      case BOOLEAN ->
          // Boolean: true → 1.0 '1', false → 0.0 '1', null → null
          // First cast to decimal, then encode as quantity with unitCode '1'
          // Use when() to return typed null for null values instead of empty struct
          QuantityEncoding.encodeNumeric(value);
      case INTEGER, DECIMAL ->
          // Integer/Decimal: Encode as quantity with default unitCode '1', null → null
          // Use when() to return typed null for null values instead of empty struct
          QuantityEncoding.encodeNumeric(value);
      case STRING ->
          // String: Parse as FHIRPath quantity literal using UDF
          // UDF returns null if string doesn't match quantity format
          callUDF(StringToQuantity.FUNCTION_NAME, value);
      case QUANTITY ->
          // Quantity: A FHIR Quantity without a value, without a UCUM or calendar duration
          // system and code, or with a comparator has no System.Quantity equivalent.
          let(value, v -> when(QuantityValue.of(v).isSystemQuantity(), v));
      default -> lit(null).try_cast(QuantityEncoding.dataType());
    };
  }
}
