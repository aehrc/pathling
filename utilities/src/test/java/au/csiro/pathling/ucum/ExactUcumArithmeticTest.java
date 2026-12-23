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

package au.csiro.pathling.ucum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.fhnaumann.funcs.CanonicalizerService;
import io.github.fhnaumann.funcs.ConverterService;
import io.github.fhnaumann.funcs.UCUMService;
import io.github.fhnaumann.util.PreciseDecimal;
import jakarta.annotation.Nonnull;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Tests the arithmetic that UCUM units are converted with. ucumate is used directly before the
 * arithmetic is installed, as an application may, because it keeps the factors it computes.
 */
class ExactUcumArithmeticTest {

  private static UCUMService service;

  /** The canonical value of a quantity that was converted before the arithmetic was installed. */
  private static BigDecimal beforeInstallation;

  @BeforeAll
  static void convertAndThenInstall() {
    service = new UCUMService();
    beforeInstallation = canonicalize("1", "ng/d");
    ExactUcumArithmetic.install();
  }

  @Test
  void aFactorKeptFromTheDefaultArithmeticIsDiscarded() {
    assertEquals(new BigDecimal("1.157407407407407407407407407407407407E-14"), beforeInstallation);
    assertEquals(
        new BigDecimal("1.1574074074074074074074074074074074074E-14"), canonicalize("1", "ng/d"));
  }

  @Test
  void aUnitThatDoesNotConvertByAFactorAloneIsConvertedExactly() {
    assertEquals(0, new BigDecimal("310.15").compareTo(canonicalize("37", "Cel")));
    assertEquals(
        new BigDecimal("255.92777777777777777777777777777777778"), canonicalize("1", "[degF]"));
  }

  @Test
  void installingAgainChangesNothing() {
    ExactUcumArithmetic.install();
    assertEquals(
        new BigDecimal("1.1574074074074074074074074074074074074E-14"), canonicalize("1", "ng/d"));
  }

  @Test
  void aLogarithmicUnitIsConvertedInBothDirections() {
    // A pH of 3 is 10^-3 mol/L, which is 6.02214076e23 particles per cubic metre.
    assertEquals(0, new BigDecimal("6.02214076E+23").compareTo(canonicalize("3", "[pH]")));
    final ConverterService.Success converted =
        assertInstanceOf(
            ConverterService.Success.class,
            service.convert(new PreciseDecimal("0.001"), "mol/L", "[pH]"));
    assertEquals(0, new BigDecimal("3").compareTo(round(converted.conversionFactor().getValue())));
  }

  @Test
  void aLogarithmicUnitIsLimitedToTenThousandInMagnitude() {
    assertEquals(0, new BigDecimal("6.02214076E-9974").compareTo(canonicalize("10000", "[pH]")));
    assertEquals(0, new BigDecimal("6.02214076E+10026").compareTo(canonicalize("-10000", "[pH]")));
    assertThrows(ArithmeticException.class, () -> canonicalize("10000.1", "[pH]"));
    assertThrows(ArithmeticException.class, () -> canonicalize("-10000.1", "[pH]"));
  }

  /** Returns the canonical value of a quantity, to 38 significant digits. */
  @Nonnull
  private static BigDecimal canonicalize(@Nonnull final String value, @Nonnull final String code) {
    final CanonicalizerService.Success success =
        assertInstanceOf(
            CanonicalizerService.Success.class,
            service.canonicalize(new PreciseDecimal(value), code));
    return round(success.magnitude().getValue());
  }

  @Nonnull
  private static BigDecimal round(@Nonnull final BigDecimal value) {
    return value.round(new MathContext(38, RoundingMode.HALF_UP));
  }
}
