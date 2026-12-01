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

package au.csiro.pathling.search.filter;

import static au.csiro.pathling.encoders.ColumnFunctions.resolveStringOrNull;
import static au.csiro.pathling.search.filter.FhirFieldNames.CODE;
import static au.csiro.pathling.search.filter.FhirFieldNames.SYSTEM;
import static au.csiro.pathling.search.filter.FhirFieldNames.UNIT;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.not;
import static org.apache.spark.sql.functions.when;

import au.csiro.pathling.fhirpath.FhirPathNumber;
import au.csiro.pathling.fhirpath.encoding.QuantityEncoding;
import au.csiro.pathling.fhirpath.unit.UcumUnit;
import au.csiro.pathling.schema.annotation.kinds.DecimalNumericKind;
import au.csiro.pathling.schema.annotation.kinds.QuantityCanonicalKind;
import au.csiro.pathling.schema.unit.CanonicalQuantity;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.math.BigDecimal;
import java.util.Objects;
import java.util.Optional;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.types.DataTypes;

/**
 * Matches Quantity elements using FHIR quantity search semantics.
 *
 * <p>Supports matching by numeric value with optional system and code constraints. Uses range-based
 * semantics (for eq/ne) or exact value semantics (for gt/ge/lt/le).
 *
 * <p>UCUM Normalization: When the search specifies a UCUM system ({@code
 * http://unitsofmeasure.org}) with a code, the search value and code are canonicalized using the
 * UCUM library. This enables matching across equivalent unit representations (e.g., {@code 1000 mg}
 * matches {@code 1 g}). The canonical form of the element is its {@code __canonical_code} and
 * {@code __canonical_value_exact} annotation where the schema carries it, and is computed from its
 * value, system and code otherwise (FR-022), as {@link QuantityEncoding#canonical(String, Column)}
 * gives it. It is used only for an element whose system is UCUM. Under {@code eq} and {@code ne},
 * the boundaries of the implicit range of the search value are canonicalized, so that the range is
 * compared in the canonical unit. If canonicalization fails, the matcher falls back to standard
 * matching in the unit of the search.
 *
 * <p>Every field of the element is read by name through the tolerant traversal, so the element may
 * have any shape the definitions allow, including one pruned to the fields it populates (FR-054).
 * Its value is its numeric annotation where the schema carries it, and is decoded from the text it
 * is stored as otherwise, as {@link QuantityEncoding#numericValue(Column)} gives it.
 *
 * <p>Supported search formats:
 *
 * <ul>
 *   <li>{@code [number]} - matches by value only, ignoring units
 *   <li>{@code [number]|[system]|[code]} - matches value with exact system and code
 *   <li>{@code [number]||[code]} - matches value and (code or unit), any system
 * </ul>
 *
 * <p>Matching Logic:
 *
 * <ul>
 *   <li>When system is specified: must match exact system AND exact code
 *   <li>When system is NOT specified: code is matched against EITHER code field OR unit field
 * </ul>
 *
 * <p>Supported prefixes:
 *
 * <ul>
 *   <li>{@code eq} (default) - value is within the implicit range
 *   <li>{@code ne} - value is outside the implicit range
 *   <li>{@code gt} - value greater than search value
 *   <li>{@code ge} - value greater than or equal to search value
 *   <li>{@code lt} - value less than search value
 *   <li>{@code le} - value less than or equal to search value
 * </ul>
 *
 * <p>See SPEC_CLARIFICATIONS.md in the project root for interpretation details on format validation
 * and UCUM normalization behavior.
 *
 * @see <a href="https://hl7.org/fhir/search.html#quantity">FHIR Quantity Search</a>
 * @author John Grimes
 */
public class QuantityMatcher implements ElementMatcher {

  @Override
  @Nonnull
  public Column match(@Nonnull final Column element, @Nonnull final String searchValue) {
    final QuantitySearchValue parsedValue = QuantitySearchValue.parse(searchValue);

    // Try UCUM-aware matching if the search specifies UCUM system with a code
    return tryMatchWithUcumNormalization(element, parsedValue)
        .orElseGet(() -> matchStandard(element, parsedValue));
  }

  /**
   * Matches using standard (non-UCUM) semantics.
   *
   * <p>Handles value matching combined with optional system/code constraints based on their
   * presence.
   */
  @Nonnull
  private Column matchStandard(
      @Nonnull final Column element, @Nonnull final QuantitySearchValue parsedValue) {
    final Column valueMatch =
        matchValue(
            QuantityEncoding.numericValue(element),
            parsedValue.getNumericValue(),
            parsedValue.getPrefix());

    return parsedValue
        .getSystem()
        .map(system -> matchWithSystem(element, system, parsedValue, valueMatch))
        .orElseGet(
            () ->
                parsedValue
                    .getCode()
                    .map(code -> valueMatch.and(matchCodeOrUnit(element, code)))
                    .orElse(valueMatch));
  }

  /**
   * Matches value combined with system and code constraints.
   *
   * <p>Used when system is explicitly specified in the search. Requires exact system match and
   * exact code match (if code is specified).
   */
  @Nonnull
  private Column matchWithSystem(
      @Nonnull final Column element,
      @Nonnull final String system,
      @Nonnull final QuantitySearchValue parsedValue,
      @Nonnull final Column valueMatch) {
    return valueMatch
        .and(resolveStringOrNull(element, SYSTEM).equalTo(lit(system)))
        .and(matchOptionalField(resolveStringOrNull(element, CODE), parsedValue.getCode()));
  }

  /**
   * Attempts UCUM-aware matching using canonical values.
   *
   * <p>When the search specifies a UCUM system with a code, this method canonicalizes the search
   * value and compares against the canonical form computed from the resource's Quantity. This
   * enables matching across equivalent unit representations (e.g., 1000 mg matches 1 g).
   *
   * @param element the Quantity element column
   * @param parsedValue the parsed search value
   * @return an Optional containing the match condition if UCUM normalization applies, or empty if
   *     standard matching should be used
   */
  @Nonnull
  private Optional<Column> tryMatchWithUcumNormalization(
      @Nonnull final Column element, @Nonnull final QuantitySearchValue parsedValue) {
    // UCUM normalization only applies when both system and code are specified and system is UCUM
    return parsedValue
        .getSystem()
        .filter(UcumUnit.UCUM_SYSTEM_URI::equals)
        .flatMap(system -> buildUcumMatch(element, parsedValue, system));
  }

  /**
   * Builds UCUM-aware match condition with fallback to standard matching.
   *
   * <p>Canonicalizes the search value using UCUM and compares against the canonical form computed
   * from the element. If canonicalization fails, returns empty to trigger standard matching
   * fallback.
   */
  @Nonnull
  private Optional<Column> buildUcumMatch(
      @Nonnull final Column element,
      @Nonnull final QuantitySearchValue parsedValue,
      @Nonnull final String system) {
    return parsedValue
        .getCode()
        .flatMap(
            code -> {
              // The search value is canonicalised from its value rounded to eight fractional
              // digits, as a stored element is (FR-008). One outside the range of the numeric
              // annotation has no canonical form, and the standard match then matches nothing.
              final BigDecimal numericValue =
                  DecimalNumericKind.annotationValue(
                      NumericMatchingSupport.parseNumber(parsedValue.getNumericValue()));
              return Optional.ofNullable(
                      QuantityCanonicalKind.canonicalOf(numericValue, system, code))
                  .map(
                      canonical ->
                          buildUcumMatchCondition(element, system, code, canonical, parsedValue));
            });
  }

  /**
   * Builds the actual UCUM match condition with fallback logic.
   *
   * <p>Uses coalesce pattern: try canonical match first, fall back to standard matching if null.
   * Both match the implicit range of the search value under {@code eq} and {@code ne}, so that one
   * search does not match some elements by a range and others exactly.
   */
  @Nonnull
  private Column buildUcumMatchCondition(
      @Nonnull final Column element,
      @Nonnull final String system,
      @Nonnull final String code,
      @Nonnull final CanonicalQuantity canonical,
      @Nonnull final QuantitySearchValue parsedValue) {
    // The canonical form of the element is used only where the element is a UCUM quantity,
    // because the search asks for a UCUM quantity.
    final Column elementCode = resolveStringOrNull(element, CODE);
    final SearchPrefix prefix = parsedValue.getPrefix();
    final CanonicalQuantity exact = QuantityCanonicalKind.toExact(canonical);
    final Column canonicalMatch =
        when(
            resolveStringOrNull(element, SYSTEM).equalTo(lit(UcumUnit.UCUM_SYSTEM_URI)),
            switch (prefix) {
              case EQ, NE -> matchCanonicalRange(element, system, code, exact, parsedValue);
              case GT, GE, LT, LE ->
                  matchCanonicalValue(compareCanonicalWith(element, exact), prefix);
            });

    final Column standardMatch =
        matchValue(QuantityEncoding.numericValue(element), parsedValue.getNumericValue(), prefix)
            .and(resolveStringOrNull(element, SYSTEM).equalTo(lit(system)))
            .and(elementCode.equalTo(lit(code)));

    return coalesce(canonicalMatch, standardMatch);
  }

  /**
   * Matches the element's canonical value against the implicit range of the search value under
   * {@code eq} or {@code ne}.
   *
   * <p>The boundaries of the range ({@link NumericMatchingSupport#implicitRange}) are carried
   * through canonicalisation into the canonical unit, so that {@code
   * 5.4|http://unitsofmeasure.org|mg}, the range [5.35, 5.45) mg, matches a stored {@code 0.00541
   * g}. A unit whose canonical value falls as its value rises, such as {@code [pH]}, reverses the
   * order of the canonical boundaries, and which of them belongs to the range reverses with it.
   *
   * <p>The match is null, and the element is matched by the standard match in its own unit, where
   * the canonical range cannot stand for the range: where the search value or either boundary has
   * no exact canonical form, because its canonical value has too many digits, or where the
   * canonical search value does not lie strictly between the canonical boundaries. The latter
   * happens where the canonicalisation is not monotonic, as for a unit that ucumate squares, such
   * as {@code [m/s2/Hz^(1/2)]}, whose boundaries -0.5 and 0.5 both canonicalise to 0.25, or where
   * it loses the difference between the boundaries, as ucumate's offset arithmetic does for a very
   * large {@code Cel}.
   *
   * @return the match, null where the element's canonical form is not in the canonical unit of the
   *     range or the canonical range cannot stand for the range
   */
  @Nonnull
  private Column matchCanonicalRange(
      @Nonnull final Column element,
      @Nonnull final String system,
      @Nonnull final String code,
      @Nullable final CanonicalQuantity exact,
      @Nonnull final QuantitySearchValue parsedValue) {
    // The search value has a canonical form, so it is within the range the numeric annotation
    // holds.
    final FhirPathNumber range =
        Objects.requireNonNull(
            NumericMatchingSupport.annotationRange(parsedValue.getNumericValue()));
    final CanonicalQuantity lower = exactCanonicalOf(range.getLowerBoundary(), system, code);
    final CanonicalQuantity upper = exactCanonicalOf(range.getUpperBoundary(), system, code);
    if (exact == null || lower == null || upper == null) {
      return lit(null).cast(DataTypes.BooleanType);
    }
    final int toLowerSign = exact.getValue().compareTo(lower.getValue());
    final int toUpperSign = exact.getValue().compareTo(upper.getValue());
    // The canonical search value lies strictly between the boundaries only where the boundaries
    // differ, and above the lower one exactly where the canonicalisation rises.
    if (toLowerSign == 0 || toUpperSign == 0 || toLowerSign == toUpperSign) {
      return lit(null).cast(DataTypes.BooleanType);
    }
    final boolean rising = toLowerSign > 0;
    final Column toLower = compareCanonicalWith(element, lower);
    final Column toUpper = compareCanonicalWith(element, upper);
    final Column within =
        rising ? toLower.geq(0).and(toUpper.lt(0)) : toLower.leq(0).and(toUpper.gt(0));
    return parsedValue.getPrefix() == SearchPrefix.EQ ? within : not(within);
  }

  /**
   * The exact canonical form of a boundary of a search value's range, or null where it has none.
   */
  @Nullable
  private static CanonicalQuantity exactCanonicalOf(
      @Nonnull final BigDecimal boundary,
      @Nonnull final String system,
      @Nonnull final String code) {
    return QuantityCanonicalKind.toExact(QuantityCanonicalKind.canonicalOf(boundary, system, code));
  }

  /**
   * Compares the element's canonical form with an exact canonical form known when the plan is
   * built.
   *
   * @return the sign of the comparison, null where the element has no canonical form, its canonical
   *     code differs, or the exact form is null
   */
  @Nonnull
  private static Column compareCanonicalWith(
      @Nonnull final Column element, @Nullable final CanonicalQuantity exact) {
    return QuantityEncoding.compareCanonical(
        QuantityEncoding.canonicalCode(element),
        QuantityEncoding.canonicalValueExact(element),
        QuantityCanonicalKind.toCodeLiteral(exact),
        QuantityCanonicalKind.toValueExactLiteral(exact));
  }

  /**
   * Matches an optional field constraint.
   *
   * <p>If the constraint is present, the field must equal the value. If the constraint is empty,
   * any value is accepted (no constraint).
   */
  @Nonnull
  private Column matchOptionalField(
      @Nonnull final Column column, @Nonnull final Optional<String> constraint) {
    return constraint.map(value -> column.equalTo(lit(value))).orElse(lit(true));
  }

  /**
   * Matches a code against either the code field OR the unit field.
   *
   * <p>Used when the search specifies code without system (format: {@code [number]||[code]}). Per
   * FHIR spec, this matches "code or unit".
   *
   * <p>Handles NULL values properly using coalesce to ensure the result is always a boolean.
   */
  @Nonnull
  private Column matchCodeOrUnit(@Nonnull final Column element, @Nonnull final String code) {
    return matchFieldOrNull(resolveStringOrNull(element, CODE), code)
        .or(matchFieldOrNull(resolveStringOrNull(element, UNIT), code));
  }

  /**
   * Matches a field value, treating NULL as FALSE.
   *
   * <p>Spark SQL comparisons with NULL return NULL, which breaks boolean logic. This helper
   * converts NULL to FALSE for proper OR/AND chaining.
   */
  @Nonnull
  private Column matchFieldOrNull(@Nonnull final Column field, @Nonnull final String value) {
    return coalesce(field.equalTo(lit(value)), lit(false));
  }

  /**
   * Matches the numeric value using range or exact semantics based on prefix.
   *
   * <p>Delegates to {@link NumericMatchingSupport} for the actual comparison logic.
   */
  @Nonnull
  private Column matchValue(
      @Nonnull final Column valueColumn,
      @Nonnull final String numericValue,
      @Nonnull final SearchPrefix prefix) {
    return switch (prefix) {
      case EQ, NE ->
          NumericMatchingSupport.matchWithRangeSemantics(valueColumn, numericValue, prefix);
      case GT, GE, LT, LE ->
          NumericMatchingSupport.matchWithExactSemantics(valueColumn, numericValue, prefix);
    };
  }

  /**
   * Matches the comparison of the element's canonical form with the search's under a comparison
   * prefix, which compares with the search value itself rather than its range. The comparison is
   * null where the two are not in the same canonical unit.
   */
  @Nonnull
  private Column matchCanonicalValue(
      @Nonnull final Column comparison, @Nonnull final SearchPrefix prefix) {
    return switch (prefix) {
      case GT -> comparison.gt(0);
      case GE -> comparison.geq(0);
      case LT -> comparison.lt(0);
      case LE -> comparison.leq(0);
      case EQ, NE ->
          throw new IllegalArgumentException(
              "Canonical value comparison requires a comparison prefix, got: " + prefix);
    };
  }
}
