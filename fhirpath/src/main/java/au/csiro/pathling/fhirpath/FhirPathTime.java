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

package au.csiro.pathling.fhirpath;

import au.csiro.pathling.schema.date.FhirDateTime;
import jakarta.annotation.Nonnull;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.AllArgsConstructor;
import lombok.Value;

/**
 * Utility class for handling FHIRPath time values with partial precision.
 *
 * <p>This class can parse FHIRPath time strings, determine their precision, and compute lower and
 * upper boundary Instants based on that precision. The time is always based on the Java epoch date
 * (1970-01-01).
 */
@Value
@AllArgsConstructor(access = lombok.AccessLevel.PRIVATE)
public class FhirPathTime {

  /** Regular expression for a FHIR time string. */
  public static final String TIME_FORMAT = FhirDateTime.TIME_FORMAT;

  private static final Pattern TIME_REGEX = Pattern.compile("^" + TIME_FORMAT + "$");

  /** The seconds of a leap second, which FHIR allows. */
  @Nonnull private static final String LEAP_SECOND = "60";

  @Nonnull Instant value;
  @Nonnull TemporalPrecision precision;

  /**
   * Parse a FHIR time string into a FhirPathTime object.
   *
   * @param timeString the FHIR time string to parse (e.g., 12:00)
   * @return a new FhirPathTime object
   * @throws DateTimeParseException if the string cannot be parsed
   */
  @Nonnull
  public static FhirPathTime parse(@Nonnull final String timeString) {
    final Matcher matcher = TIME_REGEX.matcher(timeString);
    if (!matcher.matches()) {
      throw new DateTimeParseException("Invalid FHIR time format", timeString, 0);
    }

    final String hoursGroup = matcher.group("hours");
    final String minutesGroup = matcher.group("minutes");
    final String secondsGroup = matcher.group("seconds");
    final String fracGroup = matcher.group("frac");

    if (hoursGroup != null && (Integer.parseInt(hoursGroup) > 23)) {
      throw new DateTimeParseException("Hours must be in range [0, 23]", timeString, 0);
    }

    // Determine precision
    final TemporalPrecision precision;
    if (fracGroup != null) {
      precision = TemporalPrecision.FRACS;
    } else if (secondsGroup != null) {
      precision = TemporalPrecision.SECOND;
    } else if (minutesGroup != null) {
      precision = TemporalPrecision.MINUTE;
    } else if (hoursGroup != null) {
      precision = TemporalPrecision.HOUR;
    } else {
      throw new DateTimeParseException("Invalid time precision", timeString, 0);
    }
    // Build a parseable time string with defaults for missing components. FHIR allows a leap
    // second, which Java does not, so it is taken as the second before it, as it is in a dateTime.
    final String seconds = LEAP_SECOND.equals(secondsGroup) ? "59" : secondsGroup;
    final String parseableTime =
        (hoursGroup != null ? hoursGroup : "00")
            + (minutesGroup != null ? ":" + minutesGroup : ":00")
            + (seconds != null ? ":" + seconds : ":00")
            + (fracGroup != null ? "." + fracGroup : "");
    return fromLocalTime(LocalTime.parse(parseableTime), precision);
  }

  /**
   * Gets the lower boundary for this time value based on its precision.
   *
   * @return the lower boundary as an Instant
   */
  @Nonnull
  public Instant getLowerBoundary() {
    return value;
  }

  /**
   * Gets the upper boundary for this time value based on its precision.
   *
   * <p>For example:
   *
   * <ul>
   *   <li>{@code 12} (HOUR precision) -> 12:59:59.999999999
   *   <li>{@code 12:30} (MINUTE precision) -> 12:30:59.999999999
   *   <li>{@code 12:30:45} (SECOND precision) -> 12:30:45.000000000
   *   <li>{@code 12:30:45.123} (FRACS precision) -> 12:30:45.123
   * </ul>
   *
   * @return the upper boundary as an Instant
   */
  @Nonnull
  public Instant getUpperBoundary() {
    return switch (precision) {
      case FRACS, SECOND -> value;
      default ->
          // Add one unit, subtract one nanosecond
          value.plus(1, precision.getChronoUnit()).minusNanos(1);
    };
  }

  /**
   * Utility method to create a FhirPathTime from a LocalTime and precision.
   *
   * @param localTime the LocalTime to convert
   * @param precision the desired precision (must be time-based)
   * @return a new FhirPathTime
   */
  @Nonnull
  public static FhirPathTime fromLocalTime(
      @Nonnull final LocalTime localTime, @Nonnull final TemporalPrecision precision) {
    if (!precision.isTimeBased()) {
      throw new IllegalArgumentException("Precision must be time-based for FhirPathTime");
    }
    final Instant instant = localTime.atDate(LocalDate.ofEpochDay(0)).toInstant(ZoneOffset.UTC);
    return new FhirPathTime(instant, precision);
  }

  /**
   * Checks if given string represents a valid FHIRPath time value.
   *
   * @param timeValue the time value
   * @return true is the value is a valid time.
   */
  public static boolean isTimeValue(@Nonnull final String timeValue) {
    try {
      parse(timeValue);
      return true;
    } catch (final DateTimeParseException ignore) {
      return false;
    }
  }
}
