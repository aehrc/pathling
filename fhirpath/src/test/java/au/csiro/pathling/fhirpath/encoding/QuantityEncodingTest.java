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

package au.csiro.pathling.fhirpath.encoding;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import au.csiro.pathling.fhirpath.FhirPathQuantity;
import au.csiro.pathling.fhirpath.unit.CalendarDurationUnit;
import au.csiro.pathling.fhirpath.unit.UcumUnit;
import au.csiro.pathling.schema.annotation.kinds.QuantityCanonicalKind;
import au.csiro.pathling.sql.types.FlexiDecimal;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.math.BigDecimal;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests the Row encoding of a System quantity, and the decoding of the text of its value, which
 * keeps every digit of the text.
 *
 * @author Piotr Szul
 */
class QuantityEncodingTest {

  @ParameterizedTest(name = "{0} decodes to {1}")
  @CsvSource(
      value = {
        // A value keeps its own scale.
        "1.50, 1.50",
        "90, 90",
        "1E+3, 1E+3",
        // Digits beyond the sixth fractional digit, and beyond twenty-six integer digits, are kept.
        "0.1234567891, 0.1234567891",
        "0.0000002, 0.0000002",
        "123456789012345678901234567, 123456789012345678901234567",
        // Text that is not a decimal, and no text, decode to null.
        "abc, NULL",
        "NULL, NULL"
      },
      nullValues = "NULL")
  void decodesTheTextOfAValue(@Nullable final String text, @Nullable final String expected) {
    assertThat(QuantityCanonicalKind.parseValue(text))
        .isEqualTo(expected == null ? null : new BigDecimal(expected));
  }

  @Test
  void encodedQuantityIsItsContentAtSystemDecimal() {
    final Row encoded = QuantityEncoding.encode(FhirPathQuantity.parse("1.50 'mg'"));
    assertThat(encoded.get(0)).isEqualTo(new BigDecimal("1.50000000"));
    assertThat(encoded.toSeq().drop(1).mkString(",")).isEqualTo("mg,mg,http://unitsofmeasure.org");
  }

  /**
   * The value of an encoded quantity is the value the engine's System.Decimal holds for it, as the
   * plan decodes its text: a zero with more integer digits than the type's precision has none.
   */
  @ParameterizedTest(name = "{0} encodes to {1}")
  @CsvSource(
      value = {
        "7.25E+4, 72500.00000000",
        "1.0000005, 1.00000050",
        "0E+33, 0.00000000",
        "0E+37, 0.00000000",
        "0E+38, NULL",
        "0E+40, NULL",
        "1.0E33, NULL"
      },
      nullValues = "NULL")
  void encodedValueIsTheValueTheSystemDecimalHolds(
      @Nonnull final String value, @Nullable final String expected) {
    final Row encoded =
        QuantityEncoding.encode(FhirPathQuantity.ofUcum(new BigDecimal(value), "g"));
    if (expected == null) {
      assertThat(encoded).isNull();
    } else {
      assertThat(encoded.get(0)).isEqualTo(new BigDecimal(expected));
    }
  }

  /**
   * A quantity is formatted and converted from its value as text, so a value beyond eight
   * fractional digits, such as a stored quantity's text, keeps every digit there (decision 150). A
   * quantity a function builds holds its value at System.Decimal, as every System quantity does.
   */
  @Test
  void valueBeyondEightFractionalDigitsIsKeptByTheStringFormAndASameUnitConversion() {
    final FhirPathQuantity decoded =
        QuantityEncoding.decode(
            new GenericRowWithSchema(
                new Object[] {"0.1234567891", "mg", "mg", "http://unitsofmeasure.org"},
                QuantityEncoding.textType()));

    assertThat(decoded).isNotNull();
    assertThat(decoded.toString()).isEqualTo("0.1234567891 'mg'");
    assertThat(decoded.convertToUnit("mg"))
        .hasValueSatisfying(q -> assertThat(q.getValue()).isEqualByComparingTo("0.1234567891"));
    assertThat(QuantityEncoding.encode(decoded).get(0)).isEqualTo(new BigDecimal("0.12345679"));
  }

  @Test
  void encodedRowHasOneFieldPerFieldOfTheFixedShape() {
    assertThat(QuantityEncoding.encode(FhirPathQuantity.parse("4 days")).size())
        .isEqualTo(QuantityEncoding.dataType().size());
  }

  @Test
  void rowWithTheTextShapeAndASchemaDecodes() {
    final FhirPathQuantity quantity = FhirPathQuantity.parse("1.50 'mg'");
    final Row row =
        new GenericRowWithSchema(
            new Object[] {"1.50", "mg", "mg", "http://unitsofmeasure.org"},
            QuantityEncoding.textType());
    assertThat(QuantityEncoding.decode(row)).isEqualTo(quantity);
  }

  @Test
  void rowWithADifferentShapeIsRejected() {
    final StructType schema =
        new StructType().add("code", DataTypes.StringType).add("value", DataTypes.StringType);
    final Row row = new GenericRowWithSchema(new Object[] {"mg", "1.5"}, schema);
    assertThatThrownBy(() -> QuantityEncoding.decode(row))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Expected a System quantity")
        .hasMessageContaining(schema.simpleString());
  }

  @Test
  void nullRowDecodesToNull() {
    assertThat(QuantityEncoding.decode(null)).isNull();
  }

  @Test
  void theExactCanonicalValueIsAFlexibleDecimal() {
    // The comparison reads the value of the exact annotation with the functions of FlexiDecimal,
    // which read it by position, and the annotation is defined in a module that cannot see it.
    assertThat(QuantityCanonicalKind.EXACT_VALUE_TYPE).isEqualTo(FlexiDecimal.DATA_TYPE);
  }

  @Test
  void theKindSharesTheEnginesSystemsAndCalendarDurations() {
    // The engine's units take their systems and which durations are definite from the annotation,
    // but each unit's UCUM equivalent is its own.
    assertThat(QuantityCanonicalKind.UCUM_SYSTEM).isEqualTo(UcumUnit.UCUM_SYSTEM_URI);
    assertThat(QuantityCanonicalKind.CALENDAR_DURATION_SYSTEM)
        .isEqualTo(CalendarDurationUnit.FHIRPATH_CALENDAR_DURATION_SYSTEM_URI);
    assertThat(
            Stream.of(CalendarDurationUnit.values())
                .filter(CalendarDurationUnit::isDefinite)
                .collect(
                    Collectors.toMap(
                        CalendarDurationUnit::code, CalendarDurationUnit::getUcumEquivalent)))
        .isEqualTo(QuantityCanonicalKind.DEFINITE_CALENDAR_DURATIONS);
  }
}
