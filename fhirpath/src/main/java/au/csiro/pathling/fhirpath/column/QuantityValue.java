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

package au.csiro.pathling.fhirpath.column;

import static au.csiro.pathling.sql.SqlFunctions.let;
import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.callUDF;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.element_at;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.not;
import static org.apache.spark.sql.functions.transform;
import static org.apache.spark.sql.functions.when;

import au.csiro.pathling.encoders.ColumnFunctions;
import au.csiro.pathling.fhirpath.encoding.QuantityEncoding;
import au.csiro.pathling.fhirpath.unit.CalendarDurationUnit;
import au.csiro.pathling.fhirpath.unit.UcumUnit;
import au.csiro.pathling.sql.misc.ConvertQuantityToUnit;
import jakarta.annotation.Nonnull;
import java.util.function.BinaryOperator;
import java.util.function.UnaryOperator;
import org.apache.spark.sql.Column;

/**
 * Utility class for working with Quantity columns in SQL operations.
 *
 * <p>Wraps a Quantity struct Column and provides methods for:
 *
 * <ul>
 *   <li>Unit-based conversions (toQuantity, convertsToQuantity)
 *   <li>Quantity comparisons (equals, less than, greater than, etc.)
 *   <li>Accessing different representations (original and literal)
 * </ul>
 *
 * <p>This class centralizes all Quantity-related SQL column operations and provides a unified
 * abstraction through the {@link ValueWithUnit} record.
 *
 * <p>The wrapped column holds a System quantity, in the fixed shape {@link
 * QuantityEncoding#dataType()}. A stored quantity is taken as one where it is computed with. The
 * decimal value and the canonical form are read from the annotations the shape carries.
 *
 * @author Piotr Szul
 */
public class QuantityValue {

  @Nonnull private final Column quantityColumn;

  private QuantityValue(@Nonnull final Column quantityColumn) {
    this.quantityColumn = quantityColumn;
  }

  /**
   * Creates an SQLQuantity wrapper for the specified Quantity column.
   *
   * @param quantityColumn the Quantity struct column to wrap
   * @return an SQLQuantity instance
   */
  @Nonnull
  public static QuantityValue of(@Nonnull final Column quantityColumn) {
    return new QuantityValue(quantityColumn);
  }

  /**
   * Creates an SQLQuantity wrapper for the specified ColumnRepresentation singular value.
   *
   * @param columnRepresentation the ColumnRepresentation to extract single value from.
   * @return an SQLQuantity instance
   */
  @Nonnull
  public static QuantityValue of(@Nonnull final ColumnRepresentation columnRepresentation) {
    return new QuantityValue(
        columnRepresentation.singular("Singular Quantity collection required").getValue());
  }

  /**
   * A helper record to hold a value and a unit column.
   *
   * <p>Provides methods to extract different representations of a Quantity (original and literal)
   * and to compare two {@link ValueWithUnit} instances using a provided comparator, ensuring that
   * the units are the same.
   *
   * @param value the value column
   * @param unit the unit column
   * @param system the system column
   */
  public record ValueWithUnit(@Nonnull Column value, @Nonnull Column unit, @Nonnull Column system) {

    /**
     * Extracts the original value and unit from a Quantity column.
     *
     * <p>Uses the decoded value, code, and system fields. This representation is used for
     * decimal-based comparisons.
     *
     * @param quantity the Quantity column
     * @return a ValueWithUnit instance containing the original value and unit
     */
    @Nonnull
    public static ValueWithUnit originalValueOf(@Nonnull final Column quantity) {
      return new ValueWithUnit(
          QuantityEncoding.numericValue(quantity),
          ColumnFunctions.resolveStringOrNull(quantity, QuantityEncoding.CODE_COLUMN),
          ColumnFunctions.resolveStringOrNull(quantity, QuantityEncoding.SYSTEM_COLUMN));
    }

    /**
     * Extracts the literal value and unit from a Quantity column.
     *
     * <p>Uses the decoded value, unit (literal unit string as written, e.g., "days" instead of
     * "day"), and system fields. This representation is used for exact string matching in unit
     * conversion.
     *
     * @param quantity the Quantity column
     * @return a ValueWithUnit instance containing the literal value and unit
     */
    @Nonnull
    public static ValueWithUnit literalValueOf(@Nonnull final Column quantity) {
      return new ValueWithUnit(
          QuantityEncoding.numericValue(quantity),
          ColumnFunctions.resolveStringOrNull(quantity, QuantityEncoding.UNIT_COLUMN),
          lit(null));
    }

    /**
     * Compares this ValueWithUnit with another using the provided value comparator.
     *
     * <p>First checks that the systems and units match, then applies the comparator to the values.
     * Returns null if they don't match.
     *
     * @param other the ValueWithUnit to compare with
     * @param comparator the binary operator to apply to values (e.g., Column::equalTo)
     * @return Column expression with comparison result, or null if units don't match
     */
    @Nonnull
    public Column compare(
        @Nonnull final ValueWithUnit other, @Nonnull final BinaryOperator<Column> comparator) {
      return when(
          system.equalTo(other.system).and(unit.equalTo(other.unit)),
          comparator.apply(value, other.value));
    }
  }

  /**
   * Gets the original (non-normalized) representation of this Quantity.
   *
   * <p>Returns a ValueWithUnit with value, code (canonical unit), and system fields.
   *
   * @return ValueWithUnit representing the original Quantity
   */
  @Nonnull
  public ValueWithUnit originalValue() {
    return ValueWithUnit.originalValueOf(quantityColumn);
  }

  /**
   * Gets the full Quantity struct column.
   *
   * @return the Quantity column
   */
  @Nonnull
  public Column getColumn() {
    return quantityColumn;
  }

  /**
   * Reads a field of the quantity as text, or null where the quantity does not carry it. A quantity
   * in the stored shape carries only the fields its data uses, so a field such as the comparator
   * may be absent from its schema.
   */
  @Nonnull
  private Column field(@Nonnull final String name) {
    return ColumnFunctions.resolveStringOrNull(quantityColumn, name);
  }

  /**
   * Checks if this quantity carries a comparator ({@code <}, {@code <=}, {@code >=} or {@code >}).
   *
   * <p>Such a quantity records a bound rather than a known value (e.g. {@code <5 mg} is some value
   * below 5 mg), so it cannot be compared as though its value were exact.
   *
   * @return Column of BooleanType indicating if this quantity is bounded
   */
  @Nonnull
  public Column isBounded() {
    return field(QuantityEncoding.COMPARATOR_COLUMN).isNotNull();
  }

  /**
   * Checks if this quantity can be represented as a FHIRPath System.Quantity.
   *
   * <p>That requires a value the engine's System.Decimal can hold (decision 153), a code, a system
   * that is UCUM or the FHIRPath calendar duration system, and no comparator. For example, {@code 3
   * tab} with no system, or {@code <5 mg}, cannot be represented. Formatting and unit conversion
   * give null for such a quantity: {@link QuantityEncoding#asText} for a bound, and {@link
   * QuantityEncoding#decode} for the rest.
   *
   * @return Column of BooleanType that is false rather than null when any field is missing
   * @see <a href="https://hl7.org/fhir/R4/fhirpath.html#quantity">FHIRPath - Quantity</a>
   */
  @Nonnull
  public Column isSystemQuantity() {
    final Column hasSupportedSystem =
        coalesce(
            field(QuantityEncoding.SYSTEM_COLUMN)
                .isin(
                    UcumUnit.UCUM_SYSTEM_URI,
                    CalendarDurationUnit.FHIRPATH_CALENDAR_DURATION_SYSTEM_URI),
            lit(false));
    return QuantityEncoding.numericValue(quantityColumn)
        .isNotNull()
        .and(field(QuantityEncoding.CODE_COLUMN).isNotNull())
        .and(hasSupportedSystem)
        .and(not(isBounded()));
  }

  /**
   * Checks if this quantity uses the UCUM unit system.
   *
   * <p>Returns a boolean column that evaluates to true if the quantity's system field equals {@link
   * UcumUnit#UCUM_SYSTEM_URI}, false otherwise.
   *
   * @return Column of BooleanType indicating if this is a UCUM quantity
   */
  @Nonnull
  public Column isUcum() {
    return field(QuantityEncoding.SYSTEM_COLUMN).equalTo(lit(UcumUnit.UCUM_SYSTEM_URI));
  }

  /**
   * Checks if this quantity uses the FHIRPath calendar duration system.
   *
   * <p>Returns a boolean column that evaluates to true if the quantity's system field equals {@link
   * CalendarDurationUnit#FHIRPATH_CALENDAR_DURATION_SYSTEM_URI}, false otherwise.
   *
   * @return Column of BooleanType indicating if this is a calendar duration quantity
   */
  @Nonnull
  public Column isCalendarDuration() {
    return field(QuantityEncoding.SYSTEM_COLUMN)
        .equalTo(lit(CalendarDurationUnit.FHIRPATH_CALENDAR_DURATION_SYSTEM_URI));
  }

  /**
   * Converts this quantity to the specified unit if units match or are compatible via UCUM
   * conversion, or returns null otherwise. It matches the FHIRPath toXXX() conversion semantics
   * returning null when conversion is not possible.
   *
   * <p>First checks if this is a UCUM or calendar duration quantity. For exact unit match with
   * valid system, returns the quantity without its id and comparator (fast path). Otherwise,
   * attempts UCUM unit conversion via the UDF. Returns the converted quantity if conversion is
   * successful, or null if conversion is not possible.
   *
   * <p>Non-UCUM/non-calendar quantities (e.g., Money with system "urn:iso:std:iso:4217") will
   * always return null, even if the unit string happens to match the target unit.
   *
   * <p>This implements the FHIRPath toQuantity(unit) conversion semantics with full UCUM unit
   * conversion support for compatible units (e.g., 'kg' to 'g', 'wk' to 'd').
   *
   * @param targetUnit the target unit to convert to
   * @return Column expression that evaluates to the converted quantity or null if conversion fails
   */
  @Nonnull
  public Column toUnit(@Nonnull final Column targetUnit) {
    // The quantity is bound once, in a lambda, because the conversion reads it many times. A
    // deterministic quantity is otherwise repeated wherever it is read (SqlFunctions.let does not
    // bind it), and one that is itself a computation, such as a stored quantity converted to a
    // System quantity or one parsed from text, then multiplies into generated code beyond the 64 KB
    // limit of a Java method, from which Spark falls back to interpreted execution for the whole
    // stage (#2893). Binding keeps the stage compiled, but the conversion itself is then always
    // interpreted, because Spark's transform is not code-generated. Binding it in generated code,
    // for example with Spark's With, is a candidate of #2889.
    return bindOnce(
        quantityColumn,
        qc -> {
          final QuantityValue bound = new QuantityValue(qc);
          final ValueWithUnit literal = ValueWithUnit.literalValueOf(qc);

          // Try UCUM conversion (will return null for non-UCUM/non-calendar quantities). The
          // conversion is computed from the quantity's System.Decimal value, as every computation
          // is (decision 153).
          final Column ucumConverted =
              callUDF(
                  ConvertQuantityToUnit.FUNCTION_NAME,
                  QuantityEncoding.asSystemText(qc),
                  targetUnit);

          // Short-circuit: exact match only if unit matches AND system is UCUM or calendar
          // duration. For non-UCUM/non-calendar systems (e.g., Money), fall through to UCUM
          // conversion (returns null).
          final Column hasValidSystem = bound.isUcum().or(bound.isCalendarDuration());
          final Column exactMatchWithValidSystem =
              literal.unit().equalTo(targetUnit).and(hasValidSystem);

          // Return exact match if available (fast path), otherwise UCUM conversion result (or
          // null). Either way the result is a function result, a System quantity with its content
          // only (rule A, design §6, question 6). A stored quantity with no System form, such as a
          // bound, does not convert.
          return when(
              bound.isSystemQuantity(),
              when(exactMatchWithValidSystem, QuantityEncoding.content(qc))
                  .otherwise(coalesce(ucumConverted, lit(null).cast(QuantityEncoding.dataType()))));
        });
  }

  /**
   * Checks if this quantity can be converted to the specified unit via exact match or UCUM
   * conversion.
   *
   * <p>First checks if this is a UCUM or calendar duration quantity with exact unit match. If not,
   * checks if UCUM unit conversion is possible via the UDF. Returns true if the unit matches (with
   * valid system) or conversion is possible, false if not convertible, or null if the quantity row
   * is null (to propagate empty values in the caller's coalesce logic).
   *
   * <p>Non-UCUM/non-calendar quantities (e.g., Money with system "urn:iso:std:iso:4217") will
   * always return false, even if the unit string happens to match the target unit.
   *
   * <p>This implements the FHIRPath convertsToQuantity(unit) validation semantics with full UCUM
   * unit conversion support.
   *
   * @param targetUnit the target unit to check compatibility with
   * @return Column of BooleanType that evaluates to true if convertible and null for empty rows
   */
  @Nonnull
  public Column convertibleToUnit(@Nonnull final Column targetUnit) {
    return let(
        quantityColumn,
        qc -> {
          final QuantityValue bound = new QuantityValue(qc);
          final ValueWithUnit literal = ValueWithUnit.literalValueOf(qc);

          // Check exact string match with valid system (UCUM or calendar duration).
          final Column hasValidSystem = bound.isUcum().or(bound.isCalendarDuration());
          final Column exactMatchWithValidSystem =
              literal.unit().equalTo(targetUnit).and(hasValidSystem);

          // Check UCUM convertibility by attempting conversion and checking if result is non-null.
          final Column ucumConverted =
              callUDF(
                  ConvertQuantityToUnit.FUNCTION_NAME,
                  QuantityEncoding.asSystemText(qc),
                  targetUnit);
          final Column ucumConvertible = ucumConverted.isNotNull();

          // Return true if either exact match (with valid system) or UCUM conversion is possible.
          // Return null if quantity is null (for empty propagation).
          // A quantity whose value the System.Decimal cannot hold has no value to convert.
          return when(
              qc.isNotNull(),
              exactMatchWithValidSystem
                  .and(QuantityEncoding.hasDecodableValue(qc))
                  .or(ucumConvertible));
        });
  }

  /**
   * Evaluates a value once per row, deterministic or not, and passes it to a body. The body is
   * interpreted, not code-generated, because Spark's transform is not.
   */
  @Nonnull
  private static Column bindOnce(
      @Nonnull final Column value, @Nonnull final UnaryOperator<Column> body) {
    return element_at(transform(array(value), body::apply), 1);
  }
}
