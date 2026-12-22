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

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.struct;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.fhirpath.FhirPathQuantity;
import au.csiro.pathling.fhirpath.column.SystemDateTime;
import au.csiro.pathling.fhirpath.encoding.QuantityEncoding;
import au.csiro.pathling.search.InvalidModifierException;
import au.csiro.pathling.search.SearchParameterType;
import au.csiro.pathling.test.SpringBootUnitTest;
import java.math.BigDecimal;
import java.util.List;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Unit tests for {@link ElementMatcher} implementations.
 *
 * <p>Tests matching logic in isolation using simple DataFrames without full FHIR resources.
 *
 * @author John Grimes
 */
@SpringBootUnitTest
class ElementMatcherTest {

  @Autowired SparkSession spark;

  // ========== TokenMatcher tests ==========

  static Stream<Arguments> tokenMatcherCases() {
    return Stream.of(
        // Exact match
        Arguments.of("male", "male", true),
        Arguments.of("female", "female", true),
        // Case-sensitive - no match
        Arguments.of("MALE", "male", false),
        Arguments.of("Male", "male", false),
        // Different values - no match
        Arguments.of("female", "male", false),
        Arguments.of("other", "male", false),
        // Empty string
        Arguments.of("", "", true),
        Arguments.of("male", "", false));
  }

  @ParameterizedTest(name = "TokenMatcher(code): \"{0}\" matches \"{1}\" = {2}")
  @MethodSource("tokenMatcherCases")
  void testTokenMatcher(final String element, final String searchValue, final boolean expected) {
    final Dataset<Row> df = spark.createDataset(List.of(element), Encoders.STRING()).toDF("value");

    final TokenMatcher matcher = new TokenMatcher(FHIRDefinedType.CODE);
    final Column result = matcher.match(col("value"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== StringMatcher tests ==========

  static Stream<Arguments> stringMatcherCases() {
    return Stream.of(
        // Exact match (case-insensitive)
        Arguments.of("Smith", "Smith", true),
        Arguments.of("Smith", "smith", true),
        Arguments.of("smith", "Smith", true),
        Arguments.of("SMITH", "smith", true),
        // Starts with (case-insensitive)
        Arguments.of("Smith", "Smi", true),
        Arguments.of("Smith", "smi", true),
        Arguments.of("SMITH", "smi", true),
        Arguments.of("Smithson", "Smith", true),
        // Full match as starts-with
        Arguments.of("Jones", "Jones", true),
        // No match - different strings
        Arguments.of("Jones", "Smith", false),
        Arguments.of("Brown", "Bro", true),
        Arguments.of("Brown", "Brown", true),
        Arguments.of("Brown", "Browning", false), // search longer than element
        // No match - not a prefix
        Arguments.of("Smith", "mith", false),
        Arguments.of("McSmith", "Smith", false),
        // Empty string
        Arguments.of("Smith", "", true), // empty string matches everything as prefix
        Arguments.of("", "", true));
  }

  @ParameterizedTest(name = "StringMatcher: \"{0}\" matches \"{1}\" = {2}")
  @MethodSource("stringMatcherCases")
  void testStringMatcher(final String element, final String searchValue, final boolean expected) {
    final Dataset<Row> df = spark.createDataset(List.of(element), Encoders.STRING()).toDF("value");

    final StringMatcher matcher = new StringMatcher();
    final Column result = matcher.match(col("value"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== ExactStringMatcher tests ==========

  static Stream<Arguments> exactStringMatcherCases() {
    return Stream.of(
        // Exact match - case-sensitive
        Arguments.of("Smith", "Smith", true),
        Arguments.of("Jones", "Jones", true),
        // Case matters - no match
        Arguments.of("Smith", "smith", false),
        Arguments.of("smith", "Smith", false),
        Arguments.of("SMITH", "Smith", false),
        Arguments.of("SMITH", "smith", false),
        // Must match exactly - not prefix
        Arguments.of("Smithson", "Smith", false),
        Arguments.of("Smith", "Smi", false),
        // Different values - no match
        Arguments.of("Jones", "Smith", false),
        Arguments.of("Brown", "Browning", false),
        // Empty string
        Arguments.of("", "", true),
        Arguments.of("Smith", "", false),
        Arguments.of("", "Smith", false));
  }

  @ParameterizedTest(name = "ExactStringMatcher: \"{0}\" matches \"{1}\" = {2}")
  @MethodSource("exactStringMatcherCases")
  void testExactStringMatcher(
      final String element, final String searchValue, final boolean expected) {
    final Dataset<Row> df = spark.createDataset(List.of(element), Encoders.STRING()).toDF("value");

    final ExactStringMatcher matcher = new ExactStringMatcher();
    final Column result = matcher.match(col("value"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== DateMatcher tests ==========

  // The expected values follow the R4 prefix table (https://hl7.org/fhir/R4/search.html#prefix),
  // where the search value and the stored value are each the range their precision implies. Each
  // prefix is tested with a search value of the same precision as the stored value, a finer one and
  // a coarser one.
  static Stream<Arguments> dateMatcherCases() {
    return Stream.of(
        // ========== eq prefix (default) - the search range contains the stored range ==========
        // Same precision.
        Arguments.of("2013-01-14", "2013-01-14", true),
        Arguments.of("2013-01-14", "eq2013-01-14", true),
        Arguments.of("1990-05-20", "1990-05-20", true),
        Arguments.of("1980", "1980", true),
        Arguments.of("2013-01-14", "2013-01-15", false),
        Arguments.of("2013-01-14", "2013-02-14", false),
        Arguments.of("2013-01-14", "2014-01-14", false),

        // Coarser search precision (month) - contains every day in that month.
        Arguments.of("2013-01-14", "2013-01", true),
        Arguments.of("2013-01-14", "eq2013-01", true),
        Arguments.of("2013-01-01", "2013-01", true),
        Arguments.of("2013-01-31", "2013-01", true),
        Arguments.of("2013-01-14", "2013-02", false),
        Arguments.of("2013-02-01", "2013-01", false),

        // Coarser search precision (year) - contains every day and month in that year.
        Arguments.of("2013-01-14", "2013", true),
        Arguments.of("2013-12-31", "2013", true),
        Arguments.of("2013-06", "2013", true),
        Arguments.of("2013-01-14", "2014", false),
        Arguments.of("2014-01-01", "2013", false),

        // Finer search precision - the search range is within the stored range, but does not
        // contain it.
        Arguments.of("1980", "1980-06-15", false),
        Arguments.of("1980", "eq1980-06", false),
        Arguments.of("1980-06", "1980-06-15", false),
        Arguments.of("2013-01-14", "2013-01-14T00:00", false),
        Arguments.of("2013-01-14", "2013-01-14T10:00", false),
        Arguments.of("2013-01-14", "2013-01-14T23:59:59", false),
        Arguments.of("2013-01-14", "2013-01-15T00:00", false),
        Arguments.of("2013-01-14", "2013-01-13T23:59:59", false),

        // ========== ne prefix - the search range does not contain the stored range ==========
        // Same precision.
        Arguments.of("2023-01-15", "ne2023-01-15", false),
        Arguments.of("2023-01-15", "ne2023-01-14", true),
        Arguments.of("2023-01-15", "ne2023-01-16", true),
        Arguments.of("1980", "ne1980", false),

        // Coarser search precision.
        Arguments.of("2023-01-15", "ne2023-01", false),
        Arguments.of("2023-01-15", "ne2023-02", true),
        Arguments.of("2023-01-15", "ne2024", true),
        Arguments.of("2023-01", "ne2023", false),

        // Finer search precision - a search range within the stored range does not contain it.
        Arguments.of("1980", "ne1980-06-15", true),
        Arguments.of("1980", "ne1980-06", true),
        Arguments.of("1980-06", "ne1980-06-15", true),
        Arguments.of("2023-01-15", "ne2023-01-15T10:00", true),

        // ========== gt prefix - the range above the search value intersects the stored range ==
        Arguments.of("2023-01-15", "gt2023-01-14", true), // 15 ends after 14
        Arguments.of("2023-01-15", "gt2023-01-15", false), // 15 does not end after 15
        Arguments.of("2023-01-15", "gt2023-01-16", false), // 15 does not end after 16
        Arguments.of("2023-01-15", "gt2023-01", false), // day doesn't end after month containing it
        Arguments.of("2023-02-01", "gt2023-01", true), // Feb 1 ends after Jan
        Arguments.of("1980", "gt1980-06", true), // 1980 ends after June
        Arguments.of("1980", "gt1980-12-31", false), // 1980 ends with Dec 31

        // ========== ge prefix - gt, or the search range contains the stored range ==========
        // Same precision.
        Arguments.of("2023-01-15", "ge2023-01-14", true),
        Arguments.of("2023-01-15", "ge2023-01-15", true),
        Arguments.of("2023-01-15", "ge2023-01-16", false),
        Arguments.of("1980", "ge1980", true),
        Arguments.of("1980", "ge1981", false),

        // Coarser search precision.
        Arguments.of("2023-01-15", "ge2023-01", true), // contained in Jan
        Arguments.of("2023-01-01", "ge2023-01", true), // contained in Jan
        Arguments.of("2023-01-31", "ge2023-01", true), // contained in Jan
        Arguments.of("2023-02-01", "ge2023-01", true), // after Jan
        Arguments.of("2022-12-31", "ge2023-01", false), // before Jan
        Arguments.of("2022-06", "ge2023", false), // before 2023

        // Finer search precision - the stored range extends beyond the search value.
        Arguments.of("1980", "ge1980-06", true), // 1980 continues after June
        Arguments.of("1980", "ge1980-06-15", true), // 1980 continues after Jun 15
        Arguments.of("1980-06", "ge1980-06-15", true), // June continues after Jun 15
        Arguments.of("2023-01-15", "ge2023-01-15T10:00", true), // day continues after 10:00
        Arguments.of("1980", "ge1980-12-31", false), // 1980 does not continue after Dec 31
        Arguments.of("1980-06", "ge1980-07-01", false), // June ends before Jul 1

        // ========== lt prefix - the range below the search value intersects the stored range ==
        Arguments.of("2023-01-15", "lt2023-01-16", true), // 15 < 16
        Arguments.of("2023-01-15", "lt2023-01-15", false), // 15 not < 15
        Arguments.of("2023-01-15", "lt2023-01-14", false), // 15 not < 14
        Arguments.of("2023-01-15", "lt2023-02", true), // 15 starts before Feb
        Arguments.of("2023-01-15", "lt2023-01", false), // 15 not before Jan start
        Arguments.of("1980", "lt1980-06", true), // 1980 starts before June
        Arguments.of("1980", "lt1980-01-01", false), // 1980 starts with Jan 1

        // ========== le prefix - lt, or the search range contains the stored range ==========
        // Same precision.
        Arguments.of("2023-01-15", "le2023-01-16", true),
        Arguments.of("2023-01-15", "le2023-01-15", true),
        Arguments.of("2023-01-15", "le2023-01-14", false),
        Arguments.of("1980", "le1980", true),
        Arguments.of("1980", "le1979", false),

        // Coarser search precision.
        Arguments.of("2023-01-15", "le2023-01", true), // contained in Jan
        Arguments.of("2023-01-01", "le2023-01", true), // contained in Jan
        Arguments.of("2023-01-31", "le2023-01", true), // contained in Jan
        Arguments.of("2022-12-31", "le2023-01", true), // before Jan
        Arguments.of("2023-02-01", "le2023-01", false), // after Jan
        Arguments.of("2024-06", "le2023", false), // after 2023

        // Finer search precision - the stored range extends before the search value.
        Arguments.of("1980", "le1980-06", true), // 1980 starts before June
        Arguments.of("1980", "le1980-06-15", true), // 1980 starts before Jun 15
        Arguments.of("1980-06", "le1980-06-15", true), // June starts before Jun 15
        Arguments.of("2023-01-15", "le2023-01-15T10:00", true), // day starts before 10:00
        Arguments.of("1980", "le1980-01-01", false), // 1980 does not start before Jan 1
        Arguments.of("1980-06", "le1980-05-31", false) // June starts after May 31
        );
  }

  @ParameterizedTest(name = "DateMatcher: \"{0}\" matches \"{1}\" = {2}")
  @MethodSource("dateMatcherCases")
  void testDateMatcher(final String element, final String searchValue, final boolean expected) {
    final Dataset<Row> df = spark.createDataset(List.of(element), Encoders.STRING()).toDF("value");

    final DateMatcher matcher = DateMatcher.forScalarDates();
    // The engine holds a date as a System date, with its range.
    final Column result = matcher.match(SystemDateTime.fromText(col("value")), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== NumberMatcher tests ==========
  // Note: eq/ne use range-based semantics based on significant figures
  // Comparison prefixes (gt, ge, lt, le) use exact value semantics

  static Stream<Arguments> numberMatcherCases() {
    return Stream.of(
        // ========== eq prefix (default) - range-based matching ==========
        // "100" (3 sig figs) matches range [99.5, 100.5)
        Arguments.of(new BigDecimal("100"), "100", true), // exact match - within range
        Arguments.of(new BigDecimal("99.7"), "100", true), // within [99.5, 100.5)
        Arguments.of(new BigDecimal("100.4"), "100", true), // within [99.5, 100.5)
        Arguments.of(new BigDecimal("99.4"), "100", false), // below 99.5
        Arguments.of(new BigDecimal("100.5"), "100", false), // at upper boundary (exclusive)
        Arguments.of(new BigDecimal("100.6"), "100", false), // above 100.5

        // "100.00" (5 sig figs) matches range [99.995, 100.005)
        Arguments.of(new BigDecimal("100"), "100.00", true), // within range
        Arguments.of(new BigDecimal("99.999"), "100.00", true), // within range
        Arguments.of(new BigDecimal("100.004"), "100.00", true), // within range
        Arguments.of(new BigDecimal("99.99"), "100.00", false), // outside range
        Arguments.of(new BigDecimal("100.01"), "100.00", false), // outside range

        // "0.75" (2 sig figs) matches range [0.745, 0.755)
        Arguments.of(new BigDecimal("0.75"), "0.75", true),
        Arguments.of(new BigDecimal("0.75"), "eq0.75", true),
        Arguments.of(new BigDecimal("0.749"), "0.75", true), // within [0.745, 0.755)
        Arguments.of(new BigDecimal("0.744"), "0.75", false), // outside range
        Arguments.of(new BigDecimal("0.755"), "0.75", false), // at upper boundary (exclusive)

        // Negative values: "-5.5" (2 sig figs) matches range [-5.55, -5.45)
        Arguments.of(new BigDecimal("-5.5"), "-5.5", true),
        Arguments.of(new BigDecimal("-5.52"), "-5.5", true), // within range
        Arguments.of(new BigDecimal("-5.48"), "-5.5", true), // within range
        Arguments.of(new BigDecimal("-5.56"), "-5.5", false), // outside range
        Arguments.of(new BigDecimal("-5.44"), "-5.5", false), // outside range

        // ========== ne prefix - outside range ==========
        Arguments.of(new BigDecimal("100"), "ne100", false), // within [99.5, 100.5) - no match
        Arguments.of(new BigDecimal("99.4"), "ne100", true), // outside range - matches
        Arguments.of(new BigDecimal("100.5"), "ne100", true), // at upper boundary - matches
        Arguments.of(new BigDecimal("0.75"), "ne0.75", false), // within range
        Arguments.of(new BigDecimal("0.76"), "ne0.75", true), // outside range

        // ========== gt prefix - greater than (exact semantics) ==========
        Arguments.of(new BigDecimal("0.75"), "gt0.5", true),
        Arguments.of(new BigDecimal("0.75"), "gt0.74", true),
        Arguments.of(new BigDecimal("0.75"), "gt0.75", false),
        Arguments.of(new BigDecimal("0.75"), "gt0.76", false),
        Arguments.of(new BigDecimal("0.75"), "gt0.8", false),
        Arguments.of(new BigDecimal("-5"), "gt-10", true),
        Arguments.of(new BigDecimal("-5"), "gt0", false),

        // ========== ge prefix - greater or equal (exact semantics) ==========
        Arguments.of(new BigDecimal("0.75"), "ge0.5", true),
        Arguments.of(new BigDecimal("0.75"), "ge0.75", true),
        Arguments.of(new BigDecimal("0.75"), "ge0.76", false),
        Arguments.of(new BigDecimal("0.75"), "ge0.8", false),
        Arguments.of(new BigDecimal("100"), "ge100", true),
        Arguments.of(new BigDecimal("100"), "ge99", true),
        Arguments.of(new BigDecimal("100"), "ge101", false),

        // ========== lt prefix - less than (exact semantics) ==========
        Arguments.of(new BigDecimal("0.75"), "lt0.8", true),
        Arguments.of(new BigDecimal("0.75"), "lt0.76", true),
        Arguments.of(new BigDecimal("0.75"), "lt0.75", false),
        Arguments.of(new BigDecimal("0.75"), "lt0.5", false),
        Arguments.of(new BigDecimal("-5"), "lt0", true),
        Arguments.of(new BigDecimal("-5"), "lt-10", false),

        // ========== le prefix - less or equal (exact semantics) ==========
        Arguments.of(new BigDecimal("0.75"), "le0.8", true),
        Arguments.of(new BigDecimal("0.75"), "le0.75", true),
        Arguments.of(new BigDecimal("0.75"), "le0.74", false),
        Arguments.of(new BigDecimal("0.75"), "le0.5", false),
        Arguments.of(new BigDecimal("100"), "le100", true),
        Arguments.of(new BigDecimal("100"), "le101", true),
        Arguments.of(new BigDecimal("100"), "le99", false),

        // ========== Scientific notation with range semantics ==========
        // "1e2" (1 sig fig) matches range [50, 150)
        Arguments.of(new BigDecimal("100"), "1e2", true), // exact value
        Arguments.of(new BigDecimal("50"), "1e2", true), // at lower boundary (inclusive)
        Arguments.of(new BigDecimal("149"), "1e2", true), // within range
        Arguments.of(new BigDecimal("49"), "1e2", false), // below lower boundary
        Arguments.of(new BigDecimal("150"), "1e2", false), // at upper boundary (exclusive)

        // "1e-3" (1 sig fig) matches range [0.0005, 0.0015)
        Arguments.of(new BigDecimal("0.001"), "1e-3", true), // exact value
        Arguments.of(new BigDecimal("0.0005"), "1e-3", true), // at lower boundary
        Arguments.of(new BigDecimal("0.0014"), "1e-3", true), // within range

        // Scientific notation with exact semantics
        Arguments.of(new BigDecimal("1000"), "gt1e2", true), // 1000 > 100
        Arguments.of(new BigDecimal("50"), "lt1e2", true) // 50 < 100
        );
  }

  @ParameterizedTest(name = "NumberMatcher(DECIMAL): {0} matches \"{1}\" = {2}")
  @MethodSource("numberMatcherCases")
  void testNumberMatcher(
      final BigDecimal element, final String searchValue, final boolean expected) {
    final Dataset<Row> df = spark.createDataset(List.of(element), Encoders.DECIMAL()).toDF("value");

    // Use DECIMAL type for the existing tests (range-based semantics for eq/ne)
    final NumberMatcher matcher = new NumberMatcher(FHIRDefinedType.DECIMAL);
    final Column result = matcher.match(col("value"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== NumberMatcher tests for INTEGER types ==========
  // Integer types use exact match semantics for eq/ne

  static Stream<Arguments> integerNumberMatcherCases() {
    return Stream.of(
        // ========== eq prefix - exact match for integers ==========
        Arguments.of(100, "100", true), // exact match
        Arguments.of(100, "eq100", true), // explicit eq prefix
        Arguments.of(99, "100", false), // not equal
        Arguments.of(101, "100", false), // not equal
        Arguments.of(100, "100.0", true), // 100.0 has no fractional part -> exact match
        Arguments.of(99, "100.0", false), // not equal

        // Search with fractional value -> no integer can match
        Arguments.of(100, "100.5", false), // fractional search -> no matches
        Arguments.of(100, "99.5", false), // fractional search -> no matches
        Arguments.of(1, "0.5", false), // fractional search -> no matches

        // ========== ne prefix - not equal for integers ==========
        Arguments.of(100, "ne100", false), // equal -> not a match
        Arguments.of(99, "ne100", true), // not equal -> matches
        Arguments.of(101, "ne100", true), // not equal -> matches

        // Search with fractional value -> all integers match ne
        Arguments.of(100, "ne100.5", true), // all integers ne fractional
        Arguments.of(1, "ne0.5", true), // all integers ne fractional

        // ========== Comparison prefixes - same as decimal (exact semantics) ==========
        Arguments.of(100, "gt99", true),
        Arguments.of(100, "gt100", false),
        Arguments.of(100, "ge100", true),
        Arguments.of(100, "ge101", false),
        Arguments.of(100, "lt101", true),
        Arguments.of(100, "lt100", false),
        Arguments.of(100, "le100", true),
        Arguments.of(100, "le99", false));
  }

  @ParameterizedTest(name = "NumberMatcher(INTEGER): {0} matches \"{1}\" = {2}")
  @MethodSource("integerNumberMatcherCases")
  void testIntegerNumberMatcher(
      final Integer element, final String searchValue, final boolean expected) {
    final Dataset<Row> df = spark.createDataset(List.of(element), Encoders.INT()).toDF("value");

    // Use INTEGER type for integer tests (exact match semantics for eq/ne)
    final NumberMatcher matcher = new NumberMatcher(FHIRDefinedType.INTEGER);
    final Column result = matcher.match(col("value"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== DateMatcher Period tests ==========

  // The expected values follow the R4 prefix table, as for scalar dates. The range of a Period runs
  // from the lower bound of its start to the upper bound of its end.
  static Stream<Arguments> periodMatcherCases() {
    return Stream.of(
        // ========== eq prefix (default) - the search range contains the Period ==========
        Arguments.of("2023-01-15", "2023-06-30", "2023", true), // coarser search, contains it
        Arguments.of("2023-01", "2023-06", "2023", true), // month bounds, contained in the year
        Arguments.of("2023-03-15", "2023-03-15", "2023-03-15", true), // same day
        Arguments.of("2023-03-15", "2023-03-15", "2023-03-15T10:00", false), // finer search
        Arguments.of("2023-01-15", "2023-06-30", "2023-03-15", false), // within, not containing
        Arguments.of("2023-01-15", "2023-06-30", "2023-01", false), // overlaps the start
        Arguments.of("2023-01-15", "2023-06-30", "2023-06-15", false), // overlaps the end
        Arguments.of("2023-01-15", "2023-06-30", "2023-01-15", false), // the start day only
        Arguments.of("2023-01", "2023-06", "2023-01", false), // the start month only
        Arguments.of("2023-01-15", "2023-06-30", "2022-12-01", false), // before
        Arguments.of("2023-01-15", "2023-06-30", "2023-07-01", false), // after

        // ========== ne prefix - the search range does not contain the Period ==========
        Arguments.of("2023-01-15", "2023-06-30", "ne2023", false), // contained
        Arguments.of("2023-03-15", "2023-03-15", "ne2023-03-15", false), // same day
        Arguments.of("2023-01-15", "2023-06-30", "ne2023-03-15", true), // within, not containing
        Arguments.of("2023-01-15", "2023-06-30", "ne2023-01", true), // overlaps the start
        Arguments.of("2023-01-15", "2023-06-30", "ne2022-12-01", true), // before
        Arguments.of("2023-01-15", "2023-06-30", "ne2023-07-01", true), // after

        // ========== ge prefix - gt, or the search range contains the Period ==========
        Arguments.of("2023-06-01", "2023-12-31", "ge2023-06-01", true), // continues after
        Arguments.of("2023-06-01", "2023-12-31", "ge2023-05-01", true), // starts after
        Arguments.of("2023-06-01", "2023-12-31", "ge2023-07-01", true), // continues after
        Arguments.of("2023-06-01", "2023-12-31", "ge2023", true), // coarser search, contains it
        Arguments.of("2023-06", "2023-12", "ge2023-12-15", true), // month end continues after
        Arguments.of("2023-06-01", "2023-12-31", "ge2023-12-31", false), // ends with it
        Arguments.of("2023-06-01", "2023-12-31", "ge2023-12", false), // ends with it, not inside
        Arguments.of("2023-06-01", "2023-12-31", "ge2024-01-01", false), // ends before

        // ========== le prefix - lt, or the search range contains the Period ==========
        Arguments.of("2023-01-01", "2023-06-30", "le2023-06-30", true), // starts before
        Arguments.of("2023-01-01", "2023-06-30", "le2023-07-31", true), // ends before
        Arguments.of("2023-01-01", "2023-06-30", "le2023-05-31", true), // starts before
        Arguments.of("2023-01-01", "2023-06-30", "le2023", true), // coarser search, contains it
        Arguments.of("2023-01", "2023-06", "le2023-01-15", true), // month start is before
        Arguments.of("2023-01-01", "2023-06-30", "le2023-01-01", false), // starts with it
        Arguments.of("2023-01-01", "2023-06-30", "le2023-01", false), // starts with it, not inside
        Arguments.of("2023-01-01", "2023-06-30", "le2022-12-31", false), // starts after

        // ========== gt prefix - the range above the search value intersects the Period ==========
        Arguments.of("2023-01-01", "2023-12-31", "gt2023-06-30", true), // ends after Jun 30
        Arguments.of("2023-01-01", "2023-06-30", "gt2023-06-30", false), // ends at Jun 30
        Arguments.of("2023-01-01", "2023-06-30", "gt2023-12-31", false), // ends before Dec 31

        // ========== lt prefix - the range below the search value intersects the Period ==========
        Arguments.of("2023-01-01", "2023-06-30", "lt2023-06-01", true), // starts before Jun 1
        Arguments.of("2023-06-01", "2023-12-31", "lt2023-06-01", false), // starts at Jun 1
        Arguments.of("2023-06-01", "2023-12-31", "lt2023-01-01", false) // starts after Jan 1
        );
  }

  @ParameterizedTest(name = "DateMatcher(Period): [{0}, {1}] matches \"{2}\" = {3}")
  @MethodSource("periodMatcherCases")
  void testPeriodMatcher(
      final String periodStart,
      final String periodEnd,
      final String searchValue,
      final boolean expected) {
    // Create a DataFrame with a Period-like struct (start, end as strings)
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(lit(periodStart).as("start"), lit(periodEnd).as("end")).as("period"));

    final DateMatcher matcher = DateMatcher.forPeriod(); // isPeriodType = true
    final Column result = matcher.match(col("period"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== DateMatcher Period with null boundaries tests ==========

  static Stream<Arguments> periodNullBoundaryMatcherCases() {
    return Stream.of(
        // Open-ended future (null end = positive infinity)
        Arguments.of(
            "2024-01-01", null, "gt2023-12-31", true), // ends after Dec 31 (infinity > anything)
        Arguments.of("2024-01-01", null, "gt2025-12-31", true), // still ends after (infinity)
        Arguments.of("2024-01-01", null, "ge2025-12-31", true), // continues after (infinity)
        Arguments.of("2024-01-01", null, "le2023-12-31", false), // starts after Dec 31
        Arguments.of("2024-01-01", null, "2024", false), // eq: no year contains an open end
        Arguments.of("2024-01-01", null, "ne2024", true), // ne: no year contains an open end

        // Open-ended past (null start = negative infinity)
        Arguments.of(
            null, "2022-12-31", "lt2023-01-01", true), // starts before Jan 1 (-infinity < anything)
        Arguments.of(null, "2022-12-31", "lt2020-01-01", true), // still starts before (-infinity)
        Arguments.of(null, "2022-12-31", "le2020-01-01", true), // starts before (-infinity)
        Arguments.of(null, "2022-12-31", "ge2023-01-01", false), // ends before Jan 1
        Arguments.of(null, "2022-12-31", "2022", false), // eq: no year contains an open start

        // Both null (infinite range - no search range contains it, and it extends beyond any)
        Arguments.of(null, null, "2023-06-15", false), // eq: not contained
        Arguments.of(null, null, "ne2023-06-15", true), // ne: not contained
        Arguments.of(null, null, "ge2023-01-01", true), // ge: continues after 2023-01-01
        Arguments.of(null, null, "le2023-12-31", true) // le: starts before 2023-12-31
        );
  }

  @ParameterizedTest(name = "DateMatcher(Period null): [{0}, {1}] matches \"{2}\" = {3}")
  @MethodSource("periodNullBoundaryMatcherCases")
  void testPeriodMatcherWithNullBoundaries(
      final String periodStart,
      final String periodEnd,
      final String searchValue,
      final boolean expected) {
    // Create a DataFrame with a Period-like struct with potentially null boundaries
    final Column startCol = periodStart != null ? lit(periodStart) : lit(null).cast("string");
    final Column endCol = periodEnd != null ? lit(periodEnd) : lit(null).cast("string");

    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(startCol.as("start"), endCol.as("end")).as("period"));

    final DateMatcher matcher = DateMatcher.forPeriod(); // isPeriodType = true
    final Column result = matcher.match(col("period"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== TokenMatcher Coding tests ==========

  static Stream<Arguments> tokenCodingMatcherCases() {
    return Stream.of(
        // Code only (any system)
        Arguments.of("http://example.org", "male", "male", true),
        Arguments.of("http://example.org", "female", "male", false),
        Arguments.of(null, "male", "male", true), // null system still matches

        // System and code
        Arguments.of("http://example.org", "male", "http://example.org|male", true),
        Arguments.of("http://other.org", "male", "http://example.org|male", false), // wrong system
        Arguments.of(
            "http://example.org", "female", "http://example.org|male", false), // wrong code

        // Explicit no system (|code)
        Arguments.of(null, "male", "|male", true),
        Arguments.of("http://example.org", "male", "|male", false), // has system, should not match

        // System only (system|)
        Arguments.of("http://example.org", "male", "http://example.org|", true),
        Arguments.of("http://example.org", "female", "http://example.org|", true), // any code
        Arguments.of("http://other.org", "male", "http://example.org|", false) // wrong system
        );
  }

  @ParameterizedTest(
      name = "TokenMatcher(Coding): system=\"{0}\", code=\"{1}\" matches \"{2}\" = {3}")
  @MethodSource("tokenCodingMatcherCases")
  void testTokenCodingMatcher(
      final String system, final String code, final String searchValue, final boolean expected) {
    // Create a DataFrame with a Coding-like struct
    final Column systemCol = system != null ? lit(system) : lit(null).cast("string");
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(systemCol.as("system"), lit(code).as("code")).as("coding"));

    final TokenMatcher matcher = new TokenMatcher(FHIRDefinedType.CODING);
    final Column result = matcher.match(col("coding"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== TokenMatcher Identifier tests ==========

  static Stream<Arguments> tokenIdentifierMatcherCases() {
    return Stream.of(
        // Value only (any system)
        Arguments.of("http://hospital.org/mrn", "12345", "12345", true),
        Arguments.of("http://hospital.org/mrn", "67890", "12345", false),
        Arguments.of(null, "12345", "12345", true), // null system still matches

        // System and value
        Arguments.of("http://hospital.org/mrn", "12345", "http://hospital.org/mrn|12345", true),
        Arguments.of("http://other.org", "12345", "http://hospital.org/mrn|12345", false),

        // Explicit no system (|value)
        Arguments.of(null, "12345", "|12345", true),
        Arguments.of("http://hospital.org/mrn", "12345", "|12345", false));
  }

  @ParameterizedTest(
      name = "TokenMatcher(Identifier): system=\"{0}\", value=\"{1}\" matches \"{2}\" = {3}")
  @MethodSource("tokenIdentifierMatcherCases")
  void testTokenIdentifierMatcher(
      final String system, final String value, final String searchValue, final boolean expected) {
    // Create a DataFrame with an Identifier-like struct
    final Column systemCol = system != null ? lit(system) : lit(null).cast("string");
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(systemCol.as("system"), lit(value).as("value")).as("identifier"));

    final TokenMatcher matcher = new TokenMatcher(FHIRDefinedType.IDENTIFIER);
    final Column result = matcher.match(col("identifier"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== TokenMatcher ContactPoint tests ==========

  static Stream<Arguments> tokenContactPointMatcherCases() {
    return Stream.of(
        // Value only matching
        Arguments.of("555-1234", "555-1234", true),
        Arguments.of("555-1234", "555-5678", false),
        Arguments.of("test@example.com", "test@example.com", true),
        Arguments.of("test@example.com", "other@example.com", false));
  }

  @ParameterizedTest(name = "TokenMatcher(ContactPoint): value=\"{0}\" matches \"{1}\" = {2}")
  @MethodSource("tokenContactPointMatcherCases")
  void testTokenContactPointMatcher(
      final String value, final String searchValue, final boolean expected) {
    // Create a DataFrame with a ContactPoint-like struct
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(lit(value).as("value")).as("telecom"));

    final TokenMatcher matcher = new TokenMatcher(FHIRDefinedType.CONTACTPOINT);
    final Column result = matcher.match(col("telecom"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== TokenMatcher Boolean tests ==========

  static Stream<Arguments> tokenBooleanMatcherCases() {
    return Stream.of(
        Arguments.of(true, "true", true),
        Arguments.of(true, "false", false),
        Arguments.of(false, "false", true),
        Arguments.of(false, "true", false),
        Arguments.of(true, "TRUE", true), // case-insensitive
        Arguments.of(false, "FALSE", true) // case-insensitive
        );
  }

  @ParameterizedTest(name = "TokenMatcher(Boolean): {0} matches \"{1}\" = {2}")
  @MethodSource("tokenBooleanMatcherCases")
  void testTokenBooleanMatcher(
      final boolean element, final String searchValue, final boolean expected) {
    final Dataset<Row> df =
        spark.createDataset(List.of(element), Encoders.BOOLEAN()).toDF("active");

    final TokenMatcher matcher = new TokenMatcher(FHIRDefinedType.BOOLEAN);
    final Column result = matcher.match(col("active"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== TokenMatcher CodeableConcept tests ==========

  static Stream<Arguments> tokenCodeableConceptMatcherCases() {
    return Stream.of(
        // Code matches first coding
        Arguments.of("http://loinc.org", "12345-6", null, null, "12345-6", true),
        // Code matches second coding
        Arguments.of(
            "http://loinc.org", "12345-6", "http://snomed.info/sct", "123456", "123456", true),
        // System|code matches first coding
        Arguments.of("http://loinc.org", "12345-6", null, null, "http://loinc.org|12345-6", true),
        // System|code matches second coding
        Arguments.of(
            "http://loinc.org",
            "12345-6",
            "http://snomed.info/sct",
            "123456",
            "http://snomed.info/sct|123456",
            true),
        // No match
        Arguments.of("http://loinc.org", "12345-6", null, null, "99999-9", false),
        // Wrong system
        Arguments.of("http://loinc.org", "12345-6", null, null, "http://other.org|12345-6", false));
  }

  @ParameterizedTest(
      name =
          "TokenMatcher(CodeableConcept): coding1=[{0},{1}], coding2=[{2},{3}] matches \"{4}\" ="
              + " {5}")
  @MethodSource("tokenCodeableConceptMatcherCases")
  void testTokenCodeableConceptMatcher(
      final String system1,
      final String code1,
      final String system2,
      final String code2,
      final String searchValue,
      final boolean expected) {
    // Create a CodeableConcept with one or two codings

    final Column coding1 =
        struct(
            (system1 != null ? lit(system1) : lit(null).cast("string")).as("system"),
            lit(code1).as("code"));

    final Column codingArray;
    if (system2 != null || code2 != null) {
      final Column coding2 =
          struct(
              (system2 != null ? lit(system2) : lit(null).cast("string")).as("system"),
              lit(code2).as("code"));
      codingArray = org.apache.spark.sql.functions.array(coding1, coding2);
    } else {
      codingArray = org.apache.spark.sql.functions.array(coding1);
    }

    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(codingArray.as("coding")).as("codeableConcept"));

    final TokenMatcher matcher = new TokenMatcher(FHIRDefinedType.CODEABLECONCEPT);
    final Column result = matcher.match(col("codeableConcept"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== QuantityMatcher tests (value-only matching) ==========
  // Step 1: Basic value matching with range semantics for eq/ne

  static Stream<Arguments> quantityValueMatcherCases() {
    return Stream.of(
        // ========== eq prefix (default) - range-based matching ==========
        // "5.4" (2 sig figs) matches range [5.35, 5.45)
        Arguments.of(new BigDecimal("5.4"), "5.4", true), // exact match
        Arguments.of(new BigDecimal("5.4"), "eq5.4", true), // explicit eq prefix
        Arguments.of(new BigDecimal("5.38"), "5.4", true), // within [5.35, 5.45)
        Arguments.of(new BigDecimal("5.44"), "5.4", true), // within [5.35, 5.45)
        Arguments.of(new BigDecimal("5.34"), "5.4", false), // below 5.35
        Arguments.of(new BigDecimal("5.45"), "5.4", false), // at upper boundary (exclusive)

        // "100" (3 sig figs) matches range [99.5, 100.5)
        Arguments.of(new BigDecimal("100"), "100", true),
        Arguments.of(new BigDecimal("99.6"), "100", true),
        Arguments.of(new BigDecimal("100.4"), "100", true),
        Arguments.of(new BigDecimal("99.4"), "100", false),
        Arguments.of(new BigDecimal("100.5"), "100", false),

        // ========== ne prefix - outside range ==========
        Arguments.of(new BigDecimal("5.4"), "ne5.4", false), // within range
        Arguments.of(new BigDecimal("5.3"), "ne5.4", true), // outside range
        Arguments.of(new BigDecimal("5.5"), "ne5.4", true), // outside range

        // ========== gt prefix - greater than (exact semantics) ==========
        Arguments.of(new BigDecimal("5.5"), "gt5.4", true),
        Arguments.of(new BigDecimal("5.4"), "gt5.4", false),
        Arguments.of(new BigDecimal("5.3"), "gt5.4", false),

        // ========== ge prefix - greater or equal (exact semantics) ==========
        Arguments.of(new BigDecimal("5.5"), "ge5.4", true),
        Arguments.of(new BigDecimal("5.4"), "ge5.4", true),
        Arguments.of(new BigDecimal("5.3"), "ge5.4", false),

        // ========== lt prefix - less than (exact semantics) ==========
        Arguments.of(new BigDecimal("5.3"), "lt5.4", true),
        Arguments.of(new BigDecimal("5.4"), "lt5.4", false),
        Arguments.of(new BigDecimal("5.5"), "lt5.4", false),

        // ========== le prefix - less or equal (exact semantics) ==========
        Arguments.of(new BigDecimal("5.3"), "le5.4", true),
        Arguments.of(new BigDecimal("5.4"), "le5.4", true),
        Arguments.of(new BigDecimal("5.5"), "le5.4", false));
  }

  @ParameterizedTest(name = "QuantityMatcher: value={0} matches \"{1}\" = {2}")
  @MethodSource("quantityValueMatcherCases")
  void testQuantityValueMatcher(
      final BigDecimal value, final String searchValue, final boolean expected) {
    // Create a DataFrame with a stored Quantity holding just its value, as text.
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(lit(value.toPlainString()).as("value")).as("quantity"));

    final QuantityMatcher matcher = new QuantityMatcher();
    final Column result = matcher.match(col("quantity"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== QuantityMatcher tests (system/code matching) ==========
  // Step 2: System and code matching with value
  // See RUL-1 in docs/rulings.md for format rules

  static Stream<Arguments> quantitySystemCodeMatcherCases() {
    return Stream.of(
        // ========== value|system|code - full match ==========
        // Match: value in range, system equals, code equals
        Arguments.of(
            new BigDecimal("70"),
            "http://unitsofmeasure.org",
            "kg",
            null,
            "70|http://unitsofmeasure.org|kg",
            true),
        // No match: wrong system
        Arguments.of(
            new BigDecimal("70"),
            "http://unitsofmeasure.org",
            "kg",
            null,
            "70|http://other.org|kg",
            false),
        // No match: wrong code
        Arguments.of(
            new BigDecimal("70"),
            "http://unitsofmeasure.org",
            "kg",
            null,
            "70|http://unitsofmeasure.org|g",
            false),
        // No match: wrong value
        Arguments.of(
            new BigDecimal("80"),
            "http://unitsofmeasure.org",
            "kg",
            null,
            "70|http://unitsofmeasure.org|kg",
            false),
        // Match: system and code match even if unit field differs
        Arguments.of(
            new BigDecimal("70"),
            "http://unitsofmeasure.org",
            "kg",
            "Kilogram",
            "70|http://unitsofmeasure.org|kg",
            true),

        // ========== value||code - matches code OR unit, any system ==========
        // Code matches, unit is different
        Arguments.of(
            new BigDecimal("70"),
            "http://unitsofmeasure.org",
            "kg",
            "kilogram",
            "70||kg",
            true), // code matches
        // Unit matches, code is different
        Arguments.of(
            new BigDecimal("70"),
            "http://other.org",
            "lbs",
            "kg",
            "70||kg",
            true), // unit matches, any system
        // Neither code nor unit match
        Arguments.of(
            new BigDecimal("70"),
            "http://unitsofmeasure.org",
            "mg",
            "milligram",
            "70||kg",
            false), // neither code nor unit matches
        // Both code and unit match
        Arguments.of(
            new BigDecimal("70"),
            "http://unitsofmeasure.org",
            "kg",
            "kg",
            "70||kg",
            true), // both code and unit match
        // Null system, code matches
        Arguments.of(
            new BigDecimal("70"),
            null,
            "kg",
            "kilogram",
            "70||kg",
            true), // code matches, null system
        // Null system, unit matches
        Arguments.of(
            new BigDecimal("70"), null, "lbs", "kg", "70||kg", true), // unit matches, null system
        // Null code and unit, search for code
        Arguments.of(
            new BigDecimal("70"),
            "http://unitsofmeasure.org",
            null,
            null,
            "70||kg",
            false), // no code or unit to match

        // ========== value|| - any system, any code (equivalent to value-only) ==========
        Arguments.of(
            new BigDecimal("70"), "http://unitsofmeasure.org", "kg", "kilogram", "70||", true),
        Arguments.of(new BigDecimal("70"), null, null, null, "70||", true),
        Arguments.of(
            new BigDecimal("70"),
            "http://other.org",
            "mg",
            "milligram",
            "70||",
            true), // any system and code

        // ========== value only - no system/code constraints ==========
        Arguments.of(
            new BigDecimal("70"), "http://unitsofmeasure.org", "kg", "kilogram", "70", true),
        Arguments.of(new BigDecimal("70"), null, null, null, "70", true),

        // ========== with prefixes on value|system|code ==========
        Arguments.of(
            new BigDecimal("80"),
            "http://unitsofmeasure.org",
            "kg",
            "kilogram",
            "gt70|http://unitsofmeasure.org|kg",
            true),
        Arguments.of(
            new BigDecimal("60"),
            "http://unitsofmeasure.org",
            "kg",
            "kilogram",
            "gt70|http://unitsofmeasure.org|kg",
            false), // value not > 70
        Arguments.of(
            new BigDecimal("80"),
            "http://other.org",
            "kg",
            "kilogram",
            "gt70|http://unitsofmeasure.org|kg",
            false), // wrong system

        // ========== with prefixes on value||code ==========
        Arguments.of(
            new BigDecimal("80"),
            "http://unitsofmeasure.org",
            "kg",
            "kilogram",
            "gt70||kg",
            true), // any system, code matches
        Arguments.of(
            new BigDecimal("80"), null, "lbs", "kg", "gt70||kg", true), // null system, unit matches
        Arguments.of(
            new BigDecimal("60"),
            "http://unitsofmeasure.org",
            "kg",
            "kilogram",
            "gt70||kg",
            false), // value not > 70
        Arguments.of(
            new BigDecimal("80"),
            "http://other.org",
            "lbs",
            "milligram",
            "gt70||kg",
            false), // neither code nor unit matches
        Arguments.of(
            new BigDecimal("70.25"),
            "http://unitsofmeasure.org",
            "kg",
            "kilogram",
            "ge70||kg",
            true), // value >= 70, code matches
        Arguments.of(
            new BigDecimal("69.75"),
            "http://unitsofmeasure.org",
            "kg",
            "kilogram",
            "ge70||kg",
            false) // value < 70
        );
  }

  @ParameterizedTest(
      name = "QuantityMatcher: value={0}, system={1}, code={2}, unit={3} matches \"{4}\" = {5}")
  @MethodSource("quantitySystemCodeMatcherCases")
  void testQuantitySystemCodeMatcher(
      final BigDecimal value,
      final String system,
      final String code,
      final String unit,
      final String searchValue,
      final boolean expected) {
    // Create a DataFrame with a stored Quantity, in the shape the Parquet on FHIR layout stores it:
    // its value as text and no canonical form, which the matcher computes where it needs it.
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(
                struct(
                        lit(value.toPlainString()).as("value"),
                        lit(unit).cast("string").as("unit"),
                        lit(system).cast("string").as("system"),
                        lit(code).cast("string").as("code"))
                    .as("quantity"));

    final QuantityMatcher matcher = new QuantityMatcher();
    final Column result = matcher.match(col("quantity"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== QuantityMatcher tests (UCUM normalization) ==========
  // Step 3: UCUM-aware matching using canonicalized values
  // Enables matching across equivalent unit representations (e.g., 1000 mg matches 1 g)

  static Stream<Arguments> quantityUcumNormalizationCases() {
    // UCUM canonical base units:
    // - g (gram) is the base mass unit
    // - mg = 10^-3 g, kg = 10^3 g
    // Canonical values are computed from the element's value and code by the canonicalisation
    // functions QuantityMatcher calls.
    return Stream.of(
        // ========== UCUM canonicalization - matching equivalent units ==========
        // Resource has 70 kg, canonical = (70000, "g")
        // Search for 70000 g, canonical = (70000, "g") -> should match
        Arguments.of(new BigDecimal("70"), "kg", "70000|http://unitsofmeasure.org|g", true),

        // Resource has 1 g, canonical = (1, "g")
        // Search for 1000 mg, canonical = (1, "g") -> should match
        Arguments.of(new BigDecimal("1"), "g", "1000|http://unitsofmeasure.org|mg", true),

        // Resource has 1000 mg, canonical = (1, "g")
        // Search for 1 g, canonical = (1, "g") -> should match
        Arguments.of(new BigDecimal("1000"), "mg", "1|http://unitsofmeasure.org|g", true),

        // ========== UCUM - no match when canonical values differ ==========
        // Resource has 70 kg, canonical = (70000, "g")
        // Search for 80000 g, canonical = (80000, "g") -> should NOT match
        Arguments.of(new BigDecimal("70"), "kg", "80000|http://unitsofmeasure.org|g", false),

        // ========== UCUM with prefixes ==========
        // Resource has 100 kg, canonical = (100000, "g")
        // Search for gt50000 g -> 100000 > 50000, should match
        Arguments.of(new BigDecimal("100"), "kg", "gt50000|http://unitsofmeasure.org|g", true),

        // Resource has 100 kg, canonical = (100000, "g")
        // Search for lt50000 g -> 100000 < 50000 is false, should NOT match
        Arguments.of(new BigDecimal("100"), "kg", "lt50000|http://unitsofmeasure.org|g", false),

        // ========== Cross-unit matching with prefixes ==========
        // Resource has 500 mg, canonical = (0.5, "g")
        // Search for gt400 mg -> 500 > 400, should match
        Arguments.of(new BigDecimal("500"), "mg", "gt400|http://unitsofmeasure.org|mg", true),

        // Resource has 500 mg, canonical = (0.5, "g")
        // Search for lt0.4 g -> 0.5 < 0.4 is false, should NOT match
        Arguments.of(new BigDecimal("500"), "mg", "lt0.4|http://unitsofmeasure.org|g", false),

        // Resource has 500 mg, canonical = (0.5, "g")
        // Search for ge0.5 g -> 0.5 >= 0.5, should match
        Arguments.of(new BigDecimal("500"), "mg", "ge0.5|http://unitsofmeasure.org|g", true),

        // ========== UCUM - eq and ne match the implicit range of the search value ==========
        // 5.4 mg is the range [5.35, 5.45) mg, which holds its lower boundary but not its upper.
        Arguments.of(new BigDecimal("5.41"), "mg", "5.4|http://unitsofmeasure.org|mg", true),
        Arguments.of(new BigDecimal("5.35"), "mg", "5.4|http://unitsofmeasure.org|mg", true),
        Arguments.of(new BigDecimal("5.45"), "mg", "5.4|http://unitsofmeasure.org|mg", false),
        Arguments.of(new BigDecimal("5.41"), "mg", "ne5.4|http://unitsofmeasure.org|mg", false),
        Arguments.of(new BigDecimal("5.45"), "mg", "ne5.4|http://unitsofmeasure.org|mg", true),
        Arguments.of(new BigDecimal("5.34"), "mg", "ne5.4|http://unitsofmeasure.org|mg", true),

        // The range is carried into the canonical unit, so 0.0054 g is [5.35, 5.45) mg, and 5.4 mg
        // holds 0.00541 g.
        Arguments.of(new BigDecimal("5.41"), "mg", "0.0054|http://unitsofmeasure.org|g", true),
        Arguments.of(new BigDecimal("5.45"), "mg", "0.0054|http://unitsofmeasure.org|g", false),
        Arguments.of(new BigDecimal("0.00541"), "g", "5.4|http://unitsofmeasure.org|mg", true),
        Arguments.of(new BigDecimal("0.00541"), "g", "ne5.4|http://unitsofmeasure.org|mg", false),
        Arguments.of(new BigDecimal("0.00545"), "g", "ne5.4|http://unitsofmeasure.org|mg", true),

        // Trailing zeros are significant, so 5.40 mg is the narrower range [5.395, 5.405) mg.
        Arguments.of(new BigDecimal("5.404"), "mg", "5.40|http://unitsofmeasure.org|mg", true),
        Arguments.of(new BigDecimal("5.41"), "mg", "5.40|http://unitsofmeasure.org|mg", false),
        Arguments.of(new BigDecimal("5.41"), "mg", "ne5.40|http://unitsofmeasure.org|mg", true),

        // A search value beyond the range of the System.Decimal has no canonical form, and matches
        // nothing, under ne as under eq.
        Arguments.of(new BigDecimal("5.4"), "mg", "1e33|http://unitsofmeasure.org|mg", false),
        Arguments.of(new BigDecimal("5.4"), "mg", "ne1e33|http://unitsofmeasure.org|mg", false),

        // A pH falls as the concentration it is canonicalised to rises, so the range of 7.0 [pH],
        // [6.95, 7.05) [pH], still holds its lower boundary but not its upper.
        Arguments.of(new BigDecimal("6.95"), "[pH]", "7.0|http://unitsofmeasure.org|[pH]", true),
        Arguments.of(new BigDecimal("7.04"), "[pH]", "7.0|http://unitsofmeasure.org|[pH]", true),
        Arguments.of(new BigDecimal("7.05"), "[pH]", "7.0|http://unitsofmeasure.org|[pH]", false),
        Arguments.of(new BigDecimal("6.95"), "[pH]", "ne7.0|http://unitsofmeasure.org|[pH]", false),
        Arguments.of(new BigDecimal("7.05"), "[pH]", "ne7.0|http://unitsofmeasure.org|[pH]", true),

        // Where the canonical boundaries do not enclose the canonical search value, the range is
        // matched in the unit of the search instead. ucumate squares [m/s2/Hz^(1/2)], so the
        // boundaries of 0, -0.5 and 0.5, both canonicalise to 0.25.
        Arguments.of(
            new BigDecimal("0"),
            "[m/s2/Hz^(1/2)]",
            "0|http://unitsofmeasure.org|[m/s2/Hz^(1/2)]",
            true),
        Arguments.of(
            new BigDecimal("0.3"),
            "[m/s2/Hz^(1/2)]",
            "0|http://unitsofmeasure.org|[m/s2/Hz^(1/2)]",
            true),
        Arguments.of(
            new BigDecimal("0"),
            "[m/s2/Hz^(1/2)]",
            "ne0|http://unitsofmeasure.org|[m/s2/Hz^(1/2)]",
            false),
        Arguments.of(
            new BigDecimal("0.6"),
            "[m/s2/Hz^(1/2)]",
            "ne0|http://unitsofmeasure.org|[m/s2/Hz^(1/2)]",
            true),
        // The offset of Cel is added exactly, so the canonical boundaries of a very large
        // temperature stay distinct from its canonical value, and enclose it.
        Arguments.of(
            new BigDecimal("100000000000000000000"),
            "Cel",
            "100000000000000000000|http://unitsofmeasure.org|Cel",
            true),
        Arguments.of(
            new BigDecimal("100000000000000000000"),
            "Cel",
            "ne100000000000000000000|http://unitsofmeasure.org|Cel",
            false));
  }

  @ParameterizedTest(name = "QuantityMatcher UCUM: value={0}, code={1} matches \"{2}\" = {3}")
  @MethodSource("quantityUcumNormalizationCases")
  void testQuantityUcumNormalization(
      final BigDecimal value, final String code, final String searchValue, final boolean expected) {
    // Use QuantityEncoding.encodeLiteral() which properly handles UCUM canonicalization
    final FhirPathQuantity quantity = FhirPathQuantity.ofUcum(value, code);
    final Column quantityColumn = QuantityEncoding.encodeLiteral(quantity);

    final Dataset<Row> df =
        spark.createDataset(List.of(1), Encoders.INT()).select(quantityColumn.as("quantity"));

    final QuantityMatcher matcher = new QuantityMatcher();
    final Column result = matcher.match(col("quantity"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== ReferenceMatcher tests ==========

  static Stream<Arguments> referenceMatcherCases() {
    return Stream.of(
        // Type-qualified ID match against relative reference (exact equality).
        Arguments.of("Patient/123", "Patient/123", true),
        // Type-qualified ID match against absolute reference (suffix with boundary).
        Arguments.of("http://example.org/fhir/Patient/123", "Patient/123", true),
        // Bare ID matches relative reference.
        Arguments.of("Patient/123", "123", true),
        // Bare ID matches absolute reference.
        Arguments.of("http://example.org/fhir/Patient/123", "123", true),
        // Absolute URL exact match.
        Arguments.of(
            "http://example.org/fhir/Patient/123", "http://example.org/fhir/Patient/123", true),
        // URN UUID exact match.
        Arguments.of(
            "urn:uuid:a4f9d12b-3e7c-4f8a-9b2d-1c6e8f0a3d5b",
            "urn:uuid:a4f9d12b-3e7c-4f8a-9b2d-1c6e8f0a3d5b",
            true),
        // Type mismatch.
        Arguments.of("Practitioner/123", "Patient/123", false),
        // ID mismatch.
        Arguments.of("Patient/456", "Patient/123", false),
        // Partial type name non-match (APatient/123 should not match Patient/123).
        Arguments.of("http://example.org/fhir/APatient/123", "Patient/123", false),
        // Partial ID non-match.
        Arguments.of("Patient/1234", "123", false),
        // Different server URL does not match absolute URI search.
        Arguments.of(
            "http://other.org/fhir/Patient/123", "http://example.org/fhir/Patient/123", false));
  }

  @ParameterizedTest(name = "ReferenceMatcher: \"{0}\" matches \"{1}\" = {2}")
  @MethodSource("referenceMatcherCases")
  void testReferenceMatcher(
      final String reference, final String searchValue, final boolean expected) {
    // Create a DataFrame with a Reference-like struct containing a "reference" field.
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(lit(reference).as("reference")).as("ref"));

    final ReferenceMatcher matcher = new ReferenceMatcher();
    final Column result = matcher.match(col("ref"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  @Test
  void testReferenceMatcher_nullReferenceField() {
    // A null reference field should produce a null match result (not true).
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(lit(null).cast("string").as("reference")).as("ref"));

    final ReferenceMatcher matcher = new ReferenceMatcher();
    final Column result = matcher.match(col("ref"), "Patient/123");

    assertTrue(df.select(result).first().isNullAt(0));
  }

  // ========== SearchParameterType.REFERENCE createFilter tests ==========

  @Test
  void referenceCreateFilter_notModifier_returnsNegatedFilter() {
    // The :not modifier should produce a filter that negates the match result.
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(lit("Patient/123").as("reference")).as("ref"));

    final SearchFilter normalFilter =
        SearchParameterType.REFERENCE.createFilter(null, FHIRDefinedType.REFERENCE);
    final SearchFilter negatedFilter =
        SearchParameterType.REFERENCE.createFilter("not", FHIRDefinedType.REFERENCE);

    final Column normalCol =
        normalFilter.buildFilter(
            new au.csiro.pathling.fhirpath.column.DefaultRepresentation(col("ref")),
            List.of("Patient/123"));
    final Column negatedCol =
        negatedFilter.buildFilter(
            new au.csiro.pathling.fhirpath.column.DefaultRepresentation(col("ref")),
            List.of("Patient/123"));

    // Normal filter should match, negated filter should not.
    assertTrue(df.select(normalCol).first().getBoolean(0));
    assertTrue(!df.select(negatedCol).first().getBoolean(0));
  }

  @Test
  void referenceCreateFilter_typeModifier_prependsTypeToBaraId() {
    // The :[type] modifier should prepend the type to bare ID search values.
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(lit("Patient/123").as("reference")).as("ref"));

    final SearchFilter filter =
        SearchParameterType.REFERENCE.createFilter("Patient", FHIRDefinedType.REFERENCE);
    final Column filterCol =
        filter.buildFilter(
            new au.csiro.pathling.fhirpath.column.DefaultRepresentation(col("ref")),
            List.of("123"));

    // "123" should be transformed to "Patient/123" and match.
    assertTrue(df.select(filterCol).first().getBoolean(0));
  }

  @Test
  void referenceCreateFilter_typeModifier_passesQualifiedValuesUnchanged() {
    // Already type-qualified values should not be modified by the :[type] modifier.
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(struct(lit("Patient/123").as("reference")).as("ref"));

    final SearchFilter filter =
        SearchParameterType.REFERENCE.createFilter("Patient", FHIRDefinedType.REFERENCE);
    final Column filterCol =
        filter.buildFilter(
            new au.csiro.pathling.fhirpath.column.DefaultRepresentation(col("ref")),
            List.of("Patient/123"));

    // "Patient/123" is already type-qualified and should match.
    assertTrue(df.select(filterCol).first().getBoolean(0));
  }

  @Test
  void referenceCreateFilter_invalidModifier_throwsException() {
    // An unrecognised modifier should throw InvalidModifierException.
    assertThrows(
        InvalidModifierException.class,
        () -> SearchParameterType.REFERENCE.createFilter("exact", FHIRDefinedType.REFERENCE));
  }

  // ========== UriMatcher tests (exact matching) ==========

  static Stream<Arguments> uriMatcherExactCases() {
    return Stream.of(
        // Exact URL match.
        Arguments.of(
            "http://hl7.org/fhir/StructureDefinition/Patient",
            "http://hl7.org/fhir/StructureDefinition/Patient",
            true),
        // URN UUID exact match.
        Arguments.of(
            "urn:uuid:53fefa32-fcbb-4ff8-8a92-55ee120877b7",
            "urn:uuid:53fefa32-fcbb-4ff8-8a92-55ee120877b7",
            true),
        // Case mismatch does not match.
        Arguments.of("http://example.org/fhir", "http://example.org/FHIR", false),
        // Partial URI does not match (element longer than search value).
        Arguments.of(
            "http://example.org/fhir/StructureDefinition/Patient",
            "http://example.org/fhir",
            false),
        // Different URI does not match.
        Arguments.of("http://example.org/fhir", "http://other.org/fhir", false));
  }

  @ParameterizedTest(name = "UriMatcher(exact): \"{0}\" matches \"{1}\" = {2}")
  @MethodSource("uriMatcherExactCases")
  void testUriMatcherExact(final String element, final String searchValue, final boolean expected) {
    final Dataset<Row> df = spark.createDataset(List.of(element), Encoders.STRING()).toDF("value");

    final UriMatcher matcher = UriMatcher.exact();
    final Column result = matcher.match(col("value"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  @Test
  void testUriMatcherExact_nullElement() {
    // A null element value should produce a null match result (not true).
    final Dataset<Row> df =
        spark
            .createDataset(List.of(1), Encoders.INT())
            .select(lit(null).cast("string").as("value"));

    final UriMatcher matcher = UriMatcher.exact();
    final Column result = matcher.match(col("value"), "http://example.org");

    assertTrue(df.select(result).first().isNullAt(0));
  }

  // ========== UriMatcher :below tests ==========

  static Stream<Arguments> uriMatcherBelowCases() {
    return Stream.of(
        // Element starts with the search value (prefix match).
        Arguments.of(
            "http://example.org/fhir/ValueSet/my-valueset", "http://example.org/fhir/", true),
        // Non-matching prefix.
        Arguments.of(
            "http://other.org/fhir/ValueSet/my-valueset", "http://example.org/fhir/", false),
        // Exact value matches with :below (element starts with search value trivially).
        Arguments.of("http://example.org/fhir", "http://example.org/fhir", true),
        // Trailing slash distinction: element without slash, search with slash.
        Arguments.of("http://example.org/fhir", "http://example.org/fhir/", false));
  }

  @ParameterizedTest(name = "UriMatcher(below): \"{0}\" matches \"{1}\" = {2}")
  @MethodSource("uriMatcherBelowCases")
  void testUriMatcherBelow(final String element, final String searchValue, final boolean expected) {
    final Dataset<Row> df = spark.createDataset(List.of(element), Encoders.STRING()).toDF("value");

    final UriMatcher matcher = UriMatcher.below();
    final Column result = matcher.match(col("value"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== UriMatcher :above tests ==========

  static Stream<Arguments> uriMatcherAboveCases() {
    return Stream.of(
        // Element is a prefix of the search value (matches).
        Arguments.of(
            "http://example.org/fhir", "http://example.org/fhir/ValueSet/my-valueset", true),
        // Element is not a prefix of the search value (does not match).
        Arguments.of(
            "http://other.org/fhir", "http://example.org/fhir/ValueSet/my-valueset", false),
        // Exact value matches with :above (search value starts with element trivially).
        Arguments.of("http://example.org/fhir", "http://example.org/fhir", true));
  }

  @ParameterizedTest(name = "UriMatcher(above): \"{0}\" matches \"{1}\" = {2}")
  @MethodSource("uriMatcherAboveCases")
  void testUriMatcherAbove(final String element, final String searchValue, final boolean expected) {
    final Dataset<Row> df = spark.createDataset(List.of(element), Encoders.STRING()).toDF("value");

    final UriMatcher matcher = UriMatcher.above();
    final Column result = matcher.match(col("value"), searchValue);

    final boolean actual = df.select(result).first().getBoolean(0);
    assertEquals(expected, actual);
  }

  // ========== SearchParameterType.URI createFilter tests ==========

  @Test
  void uriCreateFilter_notModifier_returnsNegatedFilter() {
    // The :not modifier should produce a filter that negates the match result.
    final Dataset<Row> df =
        spark.createDataset(List.of("http://example.org"), Encoders.STRING()).toDF("value");

    final SearchFilter normalFilter =
        SearchParameterType.URI.createFilter(null, FHIRDefinedType.URI);
    final SearchFilter negatedFilter =
        SearchParameterType.URI.createFilter("not", FHIRDefinedType.URI);

    final Column normalCol =
        normalFilter.buildFilter(
            new au.csiro.pathling.fhirpath.column.DefaultRepresentation(col("value")),
            List.of("http://example.org"));
    final Column negatedCol =
        negatedFilter.buildFilter(
            new au.csiro.pathling.fhirpath.column.DefaultRepresentation(col("value")),
            List.of("http://example.org"));

    // Normal filter should match, negated filter should not.
    assertTrue(df.select(normalCol).first().getBoolean(0));
    assertTrue(!df.select(negatedCol).first().getBoolean(0));
  }

  @Test
  void uriCreateFilter_belowModifier_returnsPrefixFilter() {
    // The :below modifier should match when the element starts with the search value.
    final Dataset<Row> df =
        spark
            .createDataset(List.of("http://example.org/fhir/ValueSet/123"), Encoders.STRING())
            .toDF("value");

    final SearchFilter filter = SearchParameterType.URI.createFilter("below", FHIRDefinedType.URI);
    final Column filterCol =
        filter.buildFilter(
            new au.csiro.pathling.fhirpath.column.DefaultRepresentation(col("value")),
            List.of("http://example.org/fhir/"));

    assertTrue(df.select(filterCol).first().getBoolean(0));
  }

  @Test
  void uriCreateFilter_aboveModifier_returnsInversePrefixFilter() {
    // The :above modifier should match when the element is a prefix of the search value.
    final Dataset<Row> df =
        spark.createDataset(List.of("http://example.org/fhir"), Encoders.STRING()).toDF("value");

    final SearchFilter filter = SearchParameterType.URI.createFilter("above", FHIRDefinedType.URI);
    final Column filterCol =
        filter.buildFilter(
            new au.csiro.pathling.fhirpath.column.DefaultRepresentation(col("value")),
            List.of("http://example.org/fhir/ValueSet/123"));

    assertTrue(df.select(filterCol).first().getBoolean(0));
  }

  @Test
  void uriCreateFilter_exactModifier_throwsException() {
    // The :exact modifier is not supported for URI search parameters.
    assertThrows(
        InvalidModifierException.class,
        () -> SearchParameterType.URI.createFilter("exact", FHIRDefinedType.URI));
  }

  @Test
  void uriCreateFilter_containsModifier_throwsException() {
    // The :contains modifier is not supported for URI search parameters.
    assertThrows(
        InvalidModifierException.class,
        () -> SearchParameterType.URI.createFilter("contains", FHIRDefinedType.URI));
  }
}
